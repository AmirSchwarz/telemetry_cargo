use crate::{
    otlp::otlp_requests_with_metric_delivery_ids, DeliveryReport, OtlpRequest, Transport,
    TransportError, MAX_BATCH_BYTES, MAX_REQUEST_TIMEOUT,
};
use flate2::{write::GzEncoder, Compression};
use reqwest::{
    blocking::{Client, Response},
    header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, RETRY_AFTER},
    redirect::Policy,
    Url,
};
use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    io::{Read, Write},
    net::IpAddr,
    sync::OnceLock,
    time::{Duration, Instant},
};
use telemetry_schema::{
    now_unix_ms, validate_id, Event, RemoteSettings, MAX_REMOTE_SETTINGS_BYTES,
    REMOTE_SETTINGS_PATH,
};

const MAX_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_HEADERS: usize = 16;
const MAX_HEADER_BYTES: usize = 8192;

/// OTLP/HTTP exporter for logs, metrics and traces. JSON is the default encoding.
///
/// `endpoint` is a collector base URL. Signal-specific paths are appended to
/// this base. Credentials belong in the bounded header map or bearer token,
/// never in the URL. The plaintext exception requires an explicit opt-in and
/// an exact literal loopback address; production destinations use HTTPS.
pub struct OtlpHttpTransport {
    client: OnceLock<Result<Client, TransportError>>,
    endpoint: Url,
    headers: HeaderMap,
    allow_insecure_loopback: bool,
    gzip_requests: bool,
    metric_delivery_ids: bool,
    encoding: Encoding,
}

#[derive(Clone, Copy)]
enum Encoding {
    Json,
    #[cfg(feature = "protobuf")]
    Protobuf,
}

impl Encoding {
    fn content_type(self) -> &'static str {
        match self {
            Self::Json => "application/json",
            #[cfg(feature = "protobuf")]
            Self::Protobuf => crate::otlp_protobuf::CONTENT_TYPE,
        }
    }

    fn encode(self, request: &OtlpRequest, limit: usize) -> Result<Vec<u8>, TransportError> {
        match self {
            Self::Json => {
                let mut body = BoundedBody {
                    bytes: Vec::new(),
                    limit,
                };
                serde_json::to_writer(&mut body, &request.body)
                    .map_err(|_| TransportError::permanent("OTLP batch exceeds encoding budget"))?;
                Ok(body.bytes)
            }
            #[cfg(feature = "protobuf")]
            Self::Protobuf => crate::otlp_protobuf::encode(request, limit),
        }
    }
}

impl fmt::Debug for OtlpHttpTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OtlpHttpTransport")
            .finish_non_exhaustive()
    }
}

impl OtlpHttpTransport {
    pub fn new(
        endpoint: &str,
        token: Option<String>,
        headers: BTreeMap<String, String>,
        allow_insecure_loopback: bool,
    ) -> Result<Self, TransportError> {
        let endpoint = validate_endpoint(endpoint, allow_insecure_loopback)?;
        let headers = validate_headers(token, headers)?;
        Ok(Self {
            client: OnceLock::new(),
            endpoint,
            headers,
            allow_insecure_loopback,
            gzip_requests: false,
            metric_delivery_ids: false,
            encoding: Encoding::Json,
        })
    }

    /// Enable gzip request bodies for collectors that support gzip.
    /// Bodies that do not shrink are sent without compression.
    pub fn with_gzip(mut self) -> Self {
        self.gzip_requests = true;
        self
    }

    /// Attach stable SDK delivery IDs to metric datapoints for receivers that
    /// consume the extension as ingestion metadata, such as telemetry-server.
    /// Other collectors may interpret the ID as a high-cardinality dimension.
    pub fn with_metric_delivery_ids(mut self) -> Self {
        self.metric_delivery_ids = true;
        self
    }

    /// Use OTLP/HTTP binary Protobuf for requests and success responses.
    /// Enable it only when the configured receiver supports Protobuf.
    /// Each request is limited to 512 KiB before optional gzip compression.
    #[cfg(feature = "protobuf")]
    pub fn with_protobuf(mut self) -> Self {
        self.encoding = Encoding::Protobuf;
        self
    }

    /// Fetch settings from the configured OTLP origin. Telemetry Server
    /// requires an analysis credential for this read. Keep that credential on
    /// a trusted operator system. This blocking call sends no telemetry.
    pub fn fetch_remote_settings(
        &self,
        expected_app_id: &str,
        timeout: Duration,
    ) -> Result<RemoteSettings, TransportError> {
        if validate_id(expected_app_id).is_err() {
            return Err(TransportError::permanent(
                "invalid remote settings app identity",
            ));
        }
        if !self.headers.contains_key(AUTHORIZATION) {
            return Err(TransportError::permanent(
                "remote settings require OTLP authorization",
            ));
        }
        let started = Instant::now();
        let timeout = timeout.min(MAX_REQUEST_TIMEOUT);
        if timeout.is_zero() {
            return Err(transient("remote settings request deadline expired"));
        }
        let client = self.client()?;
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(transient("remote settings request deadline expired"));
        }
        let response = client
            .get(self.url_with_path(REMOTE_SETTINGS_PATH))
            .timeout(remaining)
            .headers(self.headers.clone())
            .header("accept", "application/json")
            .header("cache-control", "no-cache")
            .send()
            .map_err(|_| transient("remote settings request failed"))?;
        let status = response.status();
        if status != reqwest::StatusCode::OK {
            let retryable =
                status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error();
            let retry_after = retryable
                .then(|| {
                    response
                        .headers()
                        .get(RETRY_AFTER)
                        .and_then(|value| value.to_str().ok())
                        .and_then(super::http::parse_retry_after)
                })
                .flatten();
            return Err(TransportError {
                message: format!("remote settings request returned HTTP {}", status.as_u16()),
                retryable,
                retry_after,
            });
        }
        if !is_response_content_type(&response, "application/json") {
            return Err(TransportError::permanent(
                "invalid remote settings response content type",
            ));
        }
        let mut body = Vec::new();
        response
            .take((MAX_REMOTE_SETTINGS_BYTES + 1) as u64)
            .read_to_end(&mut body)
            .map_err(|_| transient("remote settings response could not be read"))?;
        RemoteSettings::decode_json(&body, expected_app_id, now_unix_ms())
            .map_err(|error| TransportError::permanent(error.0))
    }

    fn url_with_path(&self, path: &str) -> Url {
        let mut url = self.endpoint.clone();
        url.set_path(&format!(
            "{}{}",
            self.endpoint.path().trim_end_matches('/'),
            path
        ));
        url
    }

    fn client(&self) -> Result<&Client, TransportError> {
        // Construction is lazy: a blocking Reqwest runtime must be created on
        // the exporter worker, not inside a host application's async runtime.
        self.client
            .get_or_init(|| {
                Client::builder()
                    .https_only(!self.allow_insecure_loopback)
                    .redirect(Policy::none())
                    .no_proxy()
                    .connect_timeout(Duration::from_secs(5))
                    .timeout(MAX_REQUEST_TIMEOUT)
                    .pool_max_idle_per_host(1)
                    .user_agent(concat!("telemetry-cargo/", env!("CARGO_PKG_VERSION")))
                    .build()
                    .map_err(|_| TransportError::permanent("could not initialize OTLP transport"))
            })
            .as_ref()
            .map_err(Clone::clone)
    }

    fn send_request(
        &self,
        request: &OtlpRequest,
        body: Vec<u8>,
        compressed: bool,
        timeout: Duration,
    ) -> Result<usize, TransportError> {
        let client = self.client()?;
        let mut builder = client
            .post(self.url_with_path(&request.path))
            .timeout(timeout)
            .headers(self.headers.clone())
            .header("content-type", self.encoding.content_type())
            .header("accept", self.encoding.content_type());
        if compressed {
            builder = builder.header("content-encoding", "gzip");
        }
        let response = builder
            .body(body)
            .send()
            .map_err(|_| transient("OTLP request failed"))?;
        if response.status().as_u16() != 200 {
            let status = response.status().as_u16();
            let retryable = matches!(status, 429 | 502 | 503 | 504);
            let retry_after = if retryable {
                response
                    .headers()
                    .get(RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(super::http::parse_retry_after)
            } else {
                None
            };
            return Err(TransportError {
                message: format!("OTLP collector returned HTTP {status}"),
                retryable,
                retry_after,
            });
        }
        read_response(response, request, self.encoding)
    }
}

impl Transport for OtlpHttpTransport {
    fn send(&self, events: &[Event], timeout: Duration) -> Result<(), TransportError> {
        self.send_report(events, timeout).error.map_or(Ok(()), Err)
    }

    fn send_report(&self, events: &[Event], timeout: Duration) -> DeliveryReport {
        if events.is_empty() {
            return DeliveryReport::default();
        }
        let started = Instant::now();
        let timeout = timeout.min(MAX_REQUEST_TIMEOUT);
        if timeout.is_zero() {
            return failed_report(transient("OTLP export deadline expired"));
        }
        let requests =
            match otlp_requests_with_metric_delivery_ids(events.iter(), self.metric_delivery_ids) {
                Ok(requests) => requests,
                Err(error) => return reject_all(events, error),
            };
        // Check and serialize the entire mixed-signal attempt before networking,
        // so an oversized later signal cannot cause a partly sent request set.
        let mut remaining_budget = MAX_BATCH_BYTES;
        let mut encoded = Vec::with_capacity(requests.len());
        let mut pending = VecDeque::from(requests);
        #[cfg(feature = "protobuf")]
        let mut event_index = None;
        while let Some(request) = pending.pop_front() {
            let body = match self.encoding.encode(&request, remaining_budget) {
                Ok(body) => body,
                Err(error) => return reject_all(events, error),
            };
            #[cfg(feature = "protobuf")]
            if matches!(self.encoding, Encoding::Protobuf)
                && body.len() > crate::otlp_protobuf::MAX_REQUEST_BYTES
            {
                if request.event_ids.len() < 2 {
                    return reject_all(
                        events,
                        TransportError::permanent("OTLP Protobuf event exceeds request size limit"),
                    );
                }
                let index = event_index.get_or_insert_with(|| {
                    events
                        .iter()
                        .map(|event| (event.event_id.as_str(), event))
                        .collect::<BTreeMap<_, _>>()
                });
                let half_size = request.event_ids.len().div_ceil(2);
                // Replace this signal request in place, preserving the original
                // order of both events and signals. All future requests still
                // have to fit the common precompression budget before any send.
                for part in request.event_ids.chunks(half_size).rev() {
                    let events_in_part = part.iter().map(|id| index[id.as_str()]);
                    let split = match otlp_requests_with_metric_delivery_ids(
                        events_in_part,
                        self.metric_delivery_ids,
                    ) {
                        Ok(split) => split,
                        Err(error) => return reject_all(events, error),
                    };
                    for split_request in split.into_iter().rev() {
                        pending.push_front(split_request);
                    }
                }
                continue;
            }
            remaining_budget -= body.len();
            let compressed = self.gzip_requests.then(|| gzip_if_smaller(&body)).flatten();
            let (body, compressed) = match compressed {
                Some(bytes) => (bytes, true),
                None => (body, false),
            };
            encoded.push((request, body, compressed));
        }
        // Include lazy runtime/client construction in the shared deadline.
        if let Err(error) = self.client() {
            return failed_report(error);
        }
        let mut report = DeliveryReport::default();
        for (request, body, compressed) in encoded {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                record_error(&mut report, transient("OTLP export deadline expired"));
                break;
            }
            match self.send_request(&request, body, compressed, remaining) {
                Ok(rejected) => {
                    report.consumed.extend(request.event_ids);
                    report.rejected += rejected;
                    if rejected > 0 {
                        record_error(
                            &mut report,
                            TransportError::permanent("OTLP collector partially rejected records"),
                        );
                    }
                }
                Err(error) if error.retryable => {
                    record_error(&mut report, error);
                    break;
                }
                Err(error) => {
                    // OTLP forbids replay after definitive rejection or partial
                    // success. The other signals may still be accepted.
                    report.rejected += request.event_ids.len();
                    report.consumed.extend(request.event_ids);
                    record_error(&mut report, error);
                }
            }
        }
        report
    }
}

fn validate_endpoint(endpoint: &str, allow_insecure_loopback: bool) -> Result<Url, TransportError> {
    let invalid = || TransportError::permanent("invalid OTLP collector endpoint");
    if endpoint.is_empty()
        || endpoint.len() > 2048
        || endpoint
            .bytes()
            .any(|byte| byte.is_ascii_control() || matches!(byte, b' ' | b'\\' | b'%'))
    {
        return Err(invalid());
    }
    let (_, rest) = endpoint.split_once("://").ok_or_else(invalid)?;
    let authority = rest.split('/').next().unwrap_or_default();
    if authority.contains('@') {
        return Err(invalid());
    }
    let raw_path = rest
        .split_once('/')
        .map(|(_, path)| path)
        .unwrap_or_default();
    if raw_path.split('/').any(|segment| {
        matches!(segment, "." | "..")
            || !segment
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    }) || raw_path.trim_end_matches('/').starts_with('/')
        || raw_path.trim_end_matches('/').contains("//")
    {
        return Err(invalid());
    }
    let url = Url::parse(endpoint).map_err(|_| invalid())?;
    let loopback = url
        .host_str()
        .and_then(|host| host.trim_matches(['[', ']']).parse::<IpAddr>().ok())
        .is_some_and(|ip| match ip {
            IpAddr::V4(ip) => ip.octets() == [127, 0, 0, 1],
            IpAddr::V6(ip) => ip.is_loopback(),
        })
        && (authority == "127.0.0.1"
            || authority.starts_with("127.0.0.1:")
            || authority == "[::1]"
            || authority.starts_with("[::1]:"));
    let path = url.path().trim_end_matches('/');
    let signal_suffix = [
        "/v1",
        "/v1/logs",
        "/v1/metrics",
        "/v1/traces",
        "/v1/telemetry/batches",
    ]
    .iter()
    .any(|suffix| path.ends_with(suffix));
    if !(url.scheme() == "https" || (allow_insecure_loopback && url.scheme() == "http" && loopback))
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.query().is_some()
        || signal_suffix
    {
        return Err(invalid());
    }
    Ok(url)
}

fn validate_headers(
    token: Option<String>,
    headers: BTreeMap<String, String>,
) -> Result<HeaderMap, TransportError> {
    let invalid = || TransportError::permanent("invalid OTLP ingestion headers");
    if headers.len() > MAX_HEADERS {
        return Err(invalid());
    }
    let mut result = HeaderMap::new();
    let mut total_bytes = 0_usize;
    for (name, value) in headers {
        if name.is_empty()
            || name.len() > 64
            || !name.is_ascii()
            || value.is_empty()
            || value.len() > 2048
            || value.trim() != value
            || !value.bytes().all(|byte| (b' '..=b'~').contains(&byte))
        {
            return Err(invalid());
        }
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
        if forbidden_header(name.as_str()) || result.contains_key(&name) {
            return Err(invalid());
        }
        total_bytes = total_bytes.saturating_add(name.as_str().len() + value.len());
        let mut value = HeaderValue::from_str(&value).map_err(|_| invalid())?;
        value.set_sensitive(true);
        result.insert(name, value);
    }
    if let Some(token) = token {
        if token.is_empty()
            || token.len() > 2048
            || !token.bytes().all(|byte| byte.is_ascii_graphic())
            || result.contains_key(AUTHORIZATION)
        {
            return Err(invalid());
        }
        total_bytes =
            total_bytes.saturating_add("authorization".len() + "Bearer ".len() + token.len());
        let mut value = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| invalid())?;
        value.set_sensitive(true);
        result.insert(AUTHORIZATION, value);
    }
    if result.len() > MAX_HEADERS || total_bytes > MAX_HEADER_BYTES {
        return Err(invalid());
    }
    Ok(result)
}

fn forbidden_header(name: &str) -> bool {
    name.starts_with("proxy-")
        || name.starts_with("sec-")
        || matches!(
            name,
            "host"
                | "content-length"
                | "content-type"
                | "content-encoding"
                | "accept"
                | "accept-encoding"
                | "connection"
                | "keep-alive"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
                | "cookie"
                | "cookie2"
                | "set-cookie"
                | "set-cookie2"
                | "user-agent"
                | "origin"
                | "referer"
        )
}

fn is_response_content_type(response: &Response, expected: &str) -> bool {
    response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case(expected))
}

fn read_response(
    response: Response,
    request: &OtlpRequest,
    encoding: Encoding,
) -> Result<usize, TransportError> {
    #[cfg(feature = "protobuf")]
    if matches!(encoding, Encoding::Protobuf)
        && !is_response_content_type(&response, encoding.content_type())
    {
        return Err(TransportError::permanent(
            "invalid OTLP success response content type",
        ));
    }
    let mut body = Vec::new();
    // Reqwest decompresses before Read, so this also bounds compressed bodies.
    response
        .take((MAX_RESPONSE_BYTES + 1) as u64)
        .read_to_end(&mut body)
        .map_err(|_| transient("OTLP response could not be read"))?;
    if body.len() > MAX_RESPONSE_BYTES {
        return Err(TransportError::permanent(
            "OTLP response exceeds size limit",
        ));
    }
    match encoding {
        Encoding::Json => {
            crate::parse_otlp_response(&body, request.signal, request.event_ids.len())
        }
        #[cfg(feature = "protobuf")]
        Encoding::Protobuf => {
            crate::otlp_protobuf::parse_response(&body, request.signal, request.event_ids.len())
        }
    }
}

fn transient(message: &str) -> TransportError {
    TransportError {
        message: message.to_owned(),
        retryable: true,
        retry_after: None,
    }
}

fn failed_report(error: TransportError) -> DeliveryReport {
    DeliveryReport {
        error: Some(error),
        ..DeliveryReport::default()
    }
}

fn reject_all(events: &[Event], error: TransportError) -> DeliveryReport {
    DeliveryReport {
        consumed: events.iter().map(|event| event.event_id.clone()).collect(),
        rejected: events.len(),
        error: Some(error),
    }
}

fn record_error(report: &mut DeliveryReport, error: TransportError) {
    if report
        .error
        .as_ref()
        .is_none_or(|old| old.retryable && !error.retryable)
    {
        report.error = Some(error);
    }
}

fn gzip_if_smaller(body: &[u8]) -> Option<Vec<u8>> {
    // Limit encoded bytes to less than the original. This also keeps the same
    // total request budget whether the collector accepts gzip or only JSON.
    let output = BoundedBody {
        bytes: Vec::new(),
        limit: body.len().checked_sub(1)?,
    };
    let mut encoder = GzEncoder::new(output, Compression::fast());
    encoder.write_all(body).ok()?;
    Some(encoder.finish().ok()?.bytes)
}

struct BoundedBody {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedBody {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.bytes.len().saturating_add(bytes.len()) > self.limit {
            return Err(std::io::Error::other("OTLP encoding budget exceeded"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::otlp_requests;
    use serde_json::{json, Value};
    use std::{
        net::TcpListener,
        sync::mpsc::{self, Receiver},
        thread::{self, JoinHandle},
    };

    fn event(id: u8, name: &str, properties: Value) -> Event {
        let category = match name {
            "span" => "performance",
            "metric.increment" | "action" => "usage_aggregate",
            _ => "diagnostics",
        };
        serde_json::from_value(json!({
            "schema_version":1,
            "event_id":format!("00000000-0000-4000-8000-{id:012x}"),
            "app_id":"otlp.test", "app_version":"1.0", "platform":"linux",
            "sdk_version":"0.1.0", "category":category,
            "event_name":name, "occurred_at":1000,
            "properties":properties
        }))
        .unwrap()
    }

    fn error_event(id: u8) -> Event {
        event(
            id,
            "error",
            json!({"code":"test.failure","message":"[redacted]"}),
        )
    }

    fn metric_event(id: u8) -> Event {
        event(
            id,
            "metric.increment",
            json!({"name":"files.imported","amount":3}),
        )
    }

    fn span_event(id: u8) -> Event {
        event(id, "span", json!({"name":"document.ocr","duration_ms":10}))
    }

    struct Reply {
        status: u16,
        body: Vec<u8>,
        content_type: &'static str,
        extra: String,
        delay: Duration,
    }

    impl Reply {
        fn ok(body: &str) -> Self {
            Self {
                status: 200,
                body: body.as_bytes().to_vec(),
                content_type: "application/json",
                extra: String::new(),
                delay: Duration::ZERO,
            }
        }
        #[cfg(feature = "protobuf")]
        fn protobuf(body: Vec<u8>) -> Self {
            Self {
                body,
                content_type: crate::otlp_protobuf::CONTENT_TYPE,
                ..Self::ok("")
            }
        }
    }

    fn server(replies: Vec<Reply>) -> (String, Receiver<String>, JoinHandle<()>) {
        capture_server(replies, |request| String::from_utf8(request).unwrap())
    }

    fn capture_server<T: Send + 'static>(
        replies: Vec<Reply>,
        capture: impl Fn(Vec<u8>) -> T + Send + 'static,
    ) -> (String, Receiver<T>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (sender, receiver) = mpsc::channel();
        let handle = thread::spawn(move || {
            for reply in replies {
                let deadline = Instant::now() + Duration::from_secs(3);
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            if Instant::now() >= deadline {
                                return;
                            }
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => panic!("accept failed: {error}"),
                    }
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut request = Vec::new();
                let (header_end, required) = loop {
                    let mut chunk = [0; 2048];
                    let count = stream.read(&mut chunk).unwrap();
                    assert!(count > 0);
                    request.extend_from_slice(&chunk[..count]);
                    assert!(request.len() <= MAX_BATCH_BYTES + 32768);
                    if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                        let header = String::from_utf8_lossy(&request[..end]).to_ascii_lowercase();
                        let length: usize = header
                            .lines()
                            .find_map(|line| line.strip_prefix("content-length:"))
                            .map_or(0, |length| length.trim().parse().unwrap());
                        break (end + 4, end + 4 + length);
                    }
                };
                while request.len() < required {
                    let mut chunk = [0; 2048];
                    let count = stream.read(&mut chunk).unwrap();
                    assert!(count > 0);
                    request.extend_from_slice(&chunk[..count]);
                }
                let headers = String::from_utf8_lossy(&request[..header_end]).to_ascii_lowercase();
                if headers.lines().any(|line| line == "content-encoding: gzip") {
                    let mut decoded = Vec::new();
                    flate2::read::GzDecoder::new(&request[header_end..])
                        .take(MAX_BATCH_BYTES as u64 + 1)
                        .read_to_end(&mut decoded)
                        .unwrap();
                    assert!(decoded.len() <= MAX_BATCH_BYTES);
                    request.truncate(header_end);
                    request.extend_from_slice(&decoded);
                }
                let _ = sender.send(capture(request));
                thread::sleep(reply.delay);
                let response = format!(
                    "HTTP/1.1 {} Test\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n",
                    reply.status, reply.content_type, reply.body.len(), reply.extra
                );
                if stream.write_all(response.as_bytes()).is_ok() {
                    let _ = stream.write_all(&reply.body);
                }
            }
        });
        (base, receiver, handle)
    }

    fn transport(base: &str) -> OtlpHttpTransport {
        OtlpHttpTransport::new(base, None, BTreeMap::new(), true).unwrap()
    }

    #[test]
    fn endpoints_are_bases_and_plaintext_is_explicit_literal_loopback_only() {
        for endpoint in [
            "http://127.0.0.1:4318",
            "http://localhost:4318",
            "http://collector.example.com",
            "https://user:secret@collector.example.com",
            "https://collector.example.com?token=secret",
            "https://collector.example.com#fragment",
            "https://collector.example.com/v1/logs",
            "https://collector.example.com/otlp/v1/traces/",
            "https://collector.example.com/v1/metrics",
            "https://collector.example.com/v1",
            "https://collector.example.com/a/../b",
            "https://collector.example.com/a//b",
            "https://collector.example.com//a",
            "https://collector.example.com/%2e%2e/b",
            "https://collector.example.com\\private",
        ] {
            assert!(OtlpHttpTransport::new(endpoint, None, BTreeMap::new(), false).is_err());
        }
        for endpoint in [
            "http://localhost:4318",
            "http://127.1:4318",
            "http://127.0.0.2:4318",
        ] {
            assert!(OtlpHttpTransport::new(endpoint, None, BTreeMap::new(), true).is_err());
        }
        for endpoint in [
            "https://collector.example.com",
            "https://collector.example.com/otlp/",
            "http://127.0.0.1:4318",
            "http://[::1]:4318",
        ] {
            assert!(OtlpHttpTransport::new(endpoint, None, BTreeMap::new(), true).is_ok());
        }
    }

    #[test]
    fn headers_are_bounded_and_debug_errors_do_not_echo_credentials() {
        let endpoint = "https://private.example.com/private-prefix";
        let transport = OtlpHttpTransport::new(
            endpoint,
            None,
            BTreeMap::from([("authorization".into(), "private-ingestion-key".into())]),
            false,
        )
        .unwrap();
        let debug = format!("{transport:?}");
        assert!(!debug.contains("private"));
        for (name, value) in [
            ("host", "example.com"),
            ("Content-Type", "text/plain"),
            ("Cookie", "private=value"),
            ("Proxy-Authorization", "secret"),
            ("Sec-Fetch-Site", "same-origin"),
            ("x-api-key", "secret\r\nInjected: true"),
            ("x-api-key", " secret"),
            ("x-api-key", ""),
        ] {
            let error = OtlpHttpTransport::new(
                endpoint,
                None,
                BTreeMap::from([(name.into(), value.into())]),
                false,
            )
            .unwrap_err();
            assert_eq!(error.message, "invalid OTLP ingestion headers");
        }
        assert!(OtlpHttpTransport::new(
            endpoint,
            Some("token".into()),
            BTreeMap::from([("AUTHORIZATION".into(), "raw-key".into())]),
            false
        )
        .is_err());
        assert!(OtlpHttpTransport::new(
            endpoint,
            None,
            BTreeMap::from([
                ("Authorization".into(), "a".into()),
                ("authorization".into(), "b".into())
            ]),
            false
        )
        .is_err());
        let many = (0..16)
            .map(|n| (format!("x-test-{n}"), "value".into()))
            .collect();
        assert!(OtlpHttpTransport::new(endpoint, Some("token".into()), many, false).is_err());
        let oversized = (0..5)
            .map(|n| (format!("x-test-{n}"), "x".repeat(2048)))
            .collect();
        assert!(OtlpHttpTransport::new(endpoint, None, oversized, false).is_err());
    }

    #[test]
    fn sends_three_standard_paths_with_raw_clickstack_auth_and_prefix() {
        let (base, requests, handle) =
            server(vec![Reply::ok("{}"), Reply::ok("{}"), Reply::ok("{}")]);
        let exporter = OtlpHttpTransport::new(
            &format!("{base}/otlp/"),
            None,
            BTreeMap::from([("authorization".into(), "public-ingestion-key".into())]),
            true,
        )
        .unwrap();
        let events = [error_event(1), metric_event(2), span_event(3)];
        let report = exporter.send_report(&events, Duration::from_secs(2));
        assert_eq!(report.consumed.len(), 3);
        assert_eq!(report.rejected, 0);
        assert!(report.error.is_none());
        for path in ["/otlp/v1/logs", "/otlp/v1/metrics", "/otlp/v1/traces"] {
            let request = requests.recv().unwrap();
            assert!(request.starts_with(&format!("POST {path} HTTP/1.1\r\n")));
            assert!(request.contains("authorization: public-ingestion-key\r\n"));
            assert!(request.contains("content-type: application/json\r\n"));
            assert!(!request.contains("Bearer public-ingestion-key"));
            assert!(!request.contains("content-encoding: gzip"));
        }
        handle.join().unwrap();
    }

    #[test]
    fn fetches_authenticated_remote_settings_without_telemetry() {
        let settings = RemoteSettings {
            schema_version: telemetry_schema::REMOTE_SETTINGS_SCHEMA_VERSION,
            app_id: "otlp.test".to_owned(),
            revision: 3,
            expires_at_unix_ms: now_unix_ms() + 60_000,
            upload_interval_ms: 120_000,
            batch_size: 64,
        };
        let payload = serde_json::to_string(&settings).unwrap();
        let (base, requests, handle) = server(vec![
            Reply::ok(&payload),
            Reply::ok(&" ".repeat(MAX_REMOTE_SETTINGS_BYTES + 1)),
        ]);
        let exporter = OtlpHttpTransport::new(
            &format!("{base}/otlp/"),
            Some("test-ingestion-token".into()),
            BTreeMap::new(),
            true,
        )
        .unwrap();
        assert_eq!(
            exporter
                .fetch_remote_settings("otlp.test", Duration::from_secs(2))
                .unwrap(),
            settings
        );
        let oversized = exporter
            .fetch_remote_settings("otlp.test", Duration::from_secs(2))
            .unwrap_err();
        assert_eq!(
            oversized.message,
            "remote settings response exceeds size limit"
        );
        assert!(!oversized.retryable);
        for _ in 0..2 {
            let request = requests.recv().unwrap();
            let (headers, body) = request.split_once("\r\n\r\n").unwrap();
            assert!(headers.starts_with("GET /otlp/v1/config HTTP/1.1\r\n"));
            assert!(headers.contains("authorization: Bearer test-ingestion-token\r\n"));
            assert!(headers.contains("accept: application/json\r\n"));
            assert!(body.is_empty());
        }
        handle.join().unwrap();
    }

    #[test]
    fn validates_remote_settings_app_and_classifies_retry_status() {
        let payload = json!({
            "schema_version": 1,
            "app_id": "other.app",
            "revision": 1,
            "expires_at_unix_ms": now_unix_ms() + 60_000,
            "upload_interval_ms": 120_000,
            "batch_size": 64,
        })
        .to_string();
        let mut retry = Reply::ok("{}");
        retry.status = 503;
        retry.extra = "Retry-After: 6\r\n".to_owned();
        let (base, _, handle) = server(vec![Reply::ok(&payload), retry]);
        let exporter = OtlpHttpTransport::new(
            &base,
            Some("test-ingestion-token".into()),
            BTreeMap::new(),
            true,
        )
        .unwrap();
        let wrong_app = exporter
            .fetch_remote_settings("otlp.test", Duration::from_secs(2))
            .unwrap_err();
        assert_eq!(wrong_app.message, "remote settings app identity mismatch");
        assert!(!wrong_app.retryable);
        let retry = exporter
            .fetch_remote_settings("otlp.test", Duration::from_secs(2))
            .unwrap_err();
        assert!(retry.retryable);
        assert_eq!(retry.retry_after, Some(Duration::from_secs(6)));
        let unauthenticated = transport(&base)
            .fetch_remote_settings("otlp.test", Duration::from_secs(2))
            .unwrap_err();
        assert_eq!(
            unauthenticated.message,
            "remote settings require OTLP authorization"
        );
        handle.join().unwrap();
    }

    #[test]
    fn gzip_requests_preserve_json_and_signal_delivery_reports() {
        let mut retry = Reply::ok("{}");
        retry.status = 503;
        retry.extra = "Retry-After: 7\r\n".into();
        let (base, requests, handle) = server(vec![Reply::ok("{}"), retry]);
        let events = [error_event(1), metric_event(2)];
        let exporter = transport(&base).with_gzip();
        let expected = otlp_requests(&events).unwrap();
        let report = exporter.send_report(&events, Duration::from_secs(2));
        assert_eq!(report.consumed, [events[0].event_id.clone()]);
        assert_eq!(report.rejected, 0);
        let error = report.error.unwrap();
        assert!(error.retryable);
        assert_eq!(error.retry_after, Some(Duration::from_secs(7)));
        for expected in expected {
            let actual = requests.recv().unwrap();
            let (headers, body) = actual.split_once("\r\n\r\n").unwrap();
            assert!(headers.starts_with(&format!("POST {} HTTP/1.1\r\n", expected.path)));
            assert!(headers.lines().any(|line| line == "content-encoding: gzip"));
            assert!(headers
                .lines()
                .any(|line| line == "content-type: application/json"));
            assert_eq!(serde_json::from_str::<Value>(body).unwrap(), expected.body);
        }
        assert!(gzip_if_smaller(b"{}").is_none());
        handle.join().unwrap();
    }

    #[test]
    fn opt_in_metric_delivery_id_survives_http_retry() {
        let mut retry = Reply::ok("{}");
        retry.status = 503;
        let (base, requests, handle) = server(vec![retry, Reply::ok("{}")]);
        let exporter = transport(&base).with_metric_delivery_ids();
        let event = metric_event(1);
        let events = std::slice::from_ref(&event);

        let report = exporter.send_report(events, Duration::from_secs(2));
        assert!(report.consumed.is_empty());
        assert_eq!(report.rejected, 0);
        assert!(report.error.unwrap().retryable);

        let report = exporter.send_report(events, Duration::from_secs(2));
        assert_eq!(report.consumed, std::slice::from_ref(&event.event_id));
        assert_eq!(report.rejected, 0);
        assert!(report.error.is_none());

        let first = requests.recv().unwrap();
        let second = requests.recv().unwrap();
        let (headers, body) = first.split_once("\r\n\r\n").unwrap();
        assert!(headers.starts_with("POST /v1/metrics HTTP/1.1\r\n"));
        assert_eq!(body, second.split_once("\r\n\r\n").unwrap().1);
        let body: Value = serde_json::from_str(body).unwrap();
        let attrs = &body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]["sum"]
            ["dataPoints"][0]["attributes"];
        assert_eq!(
            attrs[1],
            json!({"key": "telemetry.delivery_id", "value": {"stringValue": event.event_id}})
        );
        handle.join().unwrap();
    }

    #[cfg(feature = "protobuf")]
    #[test]
    fn protobuf_requests_compose_with_gzip_delivery_ids_and_partial_success() {
        use opentelemetry_proto::tonic::{
            collector::{
                logs::v1::ExportLogsServiceRequest,
                metrics::v1::{
                    ExportMetricsPartialSuccess, ExportMetricsServiceRequest,
                    ExportMetricsServiceResponse,
                },
                trace::v1::ExportTraceServiceRequest,
            },
            common::v1::any_value,
            metrics::v1::metric,
        };
        use prost::Message;

        let mut retry = Reply::protobuf(Vec::new());
        retry.status = 503;
        retry.extra = "Retry-After: 6\r\n".into();
        let partial = ExportMetricsServiceResponse {
            partial_success: Some(ExportMetricsPartialSuccess {
                rejected_data_points: 1,
                error_message: "test rejection".into(),
            }),
        };
        let (base, requests, handle) = capture_server(
            vec![
                retry,
                Reply::protobuf(Vec::new()),
                Reply::protobuf(partial.encode_to_vec()),
                Reply::protobuf(Vec::new()),
            ],
            std::convert::identity,
        );
        let exporter = transport(&base)
            .with_protobuf()
            .with_metric_delivery_ids()
            .with_gzip();
        let metric_event = metric_event(2);
        let report =
            exporter.send_report(std::slice::from_ref(&metric_event), Duration::from_secs(2));
        assert!(report.consumed.is_empty());
        assert_eq!(report.rejected, 0);
        let error = report.error.unwrap();
        assert!(error.retryable);
        assert_eq!(error.retry_after, Some(Duration::from_secs(6)));

        let events = [error_event(1), metric_event, span_event(3)];
        let report = exporter.send_report(&events, Duration::from_secs(2));
        assert_eq!(
            report.consumed,
            events
                .iter()
                .map(|event| event.event_id.clone())
                .collect::<Vec<_>>()
        );
        assert_eq!(report.rejected, 1);
        assert!(!report.error.unwrap().retryable);

        let read = |path| {
            let request = requests.recv().unwrap();
            let end = request
                .windows(4)
                .position(|bytes| bytes == b"\r\n\r\n")
                .unwrap()
                + 4;
            let headers = std::str::from_utf8(&request[..end]).unwrap();
            assert!(headers.starts_with(&format!("POST {path} HTTP/1.1\r\n")));
            assert!(headers.contains("accept: application/x-protobuf\r\n"));
            assert!(headers.contains("content-type: application/x-protobuf\r\n"));
            assert!(headers.contains("content-encoding: gzip\r\n"));
            request[end..].to_vec()
        };

        let first = read("/v1/metrics");
        let logs = ExportLogsServiceRequest::decode(read("/v1/logs").as_slice()).unwrap();
        assert_eq!(logs.resource_logs[0].scope_logs[0].log_records.len(), 1);
        let retried = read("/v1/metrics");
        assert_eq!(first, retried);
        let metrics = ExportMetricsServiceRequest::decode(retried.as_slice()).unwrap();
        let metric = &metrics.resource_metrics[0].scope_metrics[0].metrics[0];
        let Some(metric::Data::Sum(sum)) = &metric.data else {
            panic!("expected signed delta sum");
        };
        let attrs = &sum.data_points[0].attributes;
        assert!(attrs
            .iter()
            .any(|attribute| attribute.key == "telemetry.delivery_id"
                && attribute.value.as_ref().unwrap().value
                    == Some(any_value::Value::StringValue(events[1].event_id.clone()))));
        let traces = ExportTraceServiceRequest::decode(read("/v1/traces").as_slice()).unwrap();
        assert_eq!(traces.resource_spans[0].scope_spans[0].spans.len(), 1);
        handle.join().unwrap();
    }

    #[cfg(feature = "protobuf")]
    #[test]
    fn splits_large_protobuf_batches_within_the_server_limit() {
        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
        use prost::Message;

        let (base, requests, handle) = capture_server(
            vec![Reply::protobuf(Vec::new()), Reply::protobuf(Vec::new())],
            std::convert::identity,
        );
        let identifier = "x".repeat(96);
        let properties = json!({
            "code": identifier,
            "component": identifier,
            "operation": identifier,
            "severity": "critical",
            "recoverability": "unrecoverable",
        });
        let events: Vec<_> = (1..=1024)
            .map(|id| {
                let mut event = event(1, "error", properties.clone());
                event.event_id = format!("00000000-0000-4000-8000-{id:012x}");
                event
            })
            .collect();
        let report = transport(&base)
            .with_protobuf()
            .send_report(&events, Duration::from_secs(2));
        let ids: Vec<_> = events.iter().map(|event| event.event_id.as_str()).collect();
        assert_eq!(report.consumed, ids);
        assert!(report.error.is_none());
        assert_eq!(report.rejected, 0);

        let mut received_ids = Vec::new();
        for _ in 0..2 {
            let request = requests.recv().unwrap();
            let end = request
                .windows(4)
                .position(|bytes| bytes == b"\r\n\r\n")
                .unwrap()
                + 4;
            assert!(request.len() - end <= crate::otlp_protobuf::MAX_REQUEST_BYTES);
            let request = ExportLogsServiceRequest::decode(&request[end..]).unwrap();
            let records = &request.resource_logs[0].scope_logs[0].log_records;
            for record in records {
                use opentelemetry_proto::tonic::common::v1::any_value::Value;
                let id = record
                    .attributes
                    .iter()
                    .find(|a| a.key == "telemetry.event_id")
                    .unwrap();
                let Some(Value::StringValue(id)) = &id.value.as_ref().unwrap().value else {
                    panic!("expected event ID");
                };
                received_ids.push(id.clone());
            }
        }
        assert_eq!(received_ids, ids);
        handle.join().unwrap();
    }

    #[cfg(feature = "protobuf")]
    #[test]
    fn rejects_one_oversized_protobuf_event_before_network() {
        let properties: serde_json::Map<String, Value> = (0..128)
            .map(|index| (format!("value.{index}"), json!("x".repeat(4_096))))
            .collect();
        let event = event(1, "custom.event", Value::Object(properties));
        let report = transport("http://127.0.0.1:1")
            .with_protobuf()
            .send_report(&[event], Duration::from_secs(2));
        assert_eq!(report.rejected, 1);
        let error = report.error.unwrap();
        assert_eq!(
            error.message,
            "OTLP Protobuf event exceeds request size limit"
        );
        assert!(!error.retryable);
    }

    #[cfg(feature = "protobuf")]
    #[test]
    fn refuses_empty_success_with_wrong_protobuf_content_type() {
        let (base, _, handle) = capture_server(vec![Reply::ok("")], std::convert::identity);
        let report = transport(&base)
            .with_protobuf()
            .send_report(&[metric_event(1)], Duration::from_secs(2));
        assert_eq!(report.rejected, 1);
        let error = report.error.unwrap();
        assert_eq!(error.message, "invalid OTLP success response content type");
        assert!(!error.retryable);
        handle.join().unwrap();
    }

    #[test]
    fn consumes_only_successful_signals_before_transient_failure() {
        let mut retry = Reply::ok("{}");
        retry.status = 503;
        retry.extra = "Retry-After: 7\r\n".into();
        let (base, requests, handle) = server(vec![Reply::ok("{}"), retry]);
        let exporter =
            OtlpHttpTransport::new(&base, Some("public-token".into()), BTreeMap::new(), true)
                .unwrap();
        let events = [error_event(1), metric_event(2), span_event(3)];
        let report = exporter.send_report(&events, Duration::from_secs(2));
        assert_eq!(report.consumed, vec![events[0].event_id.clone()]);
        assert_eq!(report.rejected, 0);
        let error = report.error.unwrap();
        assert!(error.retryable);
        assert_eq!(error.retry_after, Some(Duration::from_secs(7)));
        assert!(requests
            .recv()
            .unwrap()
            .contains("authorization: Bearer public-token\r\n"));
        assert!(requests.recv().unwrap().starts_with("POST /v1/metrics"));
        handle.join().unwrap();
    }

    #[test]
    fn partial_success_is_consumed_without_retry_and_other_signals_continue() {
        let (base, _, handle) = server(vec![
            Reply::ok(
                r#"{"partialSuccess":{"rejectedLogRecords":"1","errorMessage":"do not leak this secret"}}"#,
            ),
            Reply::ok("{}"),
        ]);
        let events = [error_event(1), metric_event(2)];
        let report = transport(&base).send_report(&events, Duration::from_secs(2));
        assert_eq!(report.consumed.len(), 2);
        assert_eq!(report.rejected, 1);
        let error = report.error.unwrap();
        assert!(!error.retryable);
        assert!(!error.message.contains("secret"));
        handle.join().unwrap();
    }

    #[test]
    fn retryable_statuses_follow_otlp_and_redirects_are_definitive() {
        for status in [400, 401, 408, 429, 500, 502, 503, 504, 202, 307] {
            let mut reply = Reply::ok("private response body");
            reply.status = status;
            reply.extra = "Location: https://secret.invalid\r\n".into();
            let (base, _, handle) = server(vec![reply]);
            let event = error_event(1);
            let report = transport(&base).send_report(&[event], Duration::from_secs(2));
            let error = report.error.unwrap();
            let retryable = matches!(status, 429 | 502 | 503 | 504);
            assert_eq!(error.retryable, retryable, "status {status}");
            assert_eq!(report.consumed.len(), usize::from(!retryable));
            assert_eq!(report.rejected, usize::from(!retryable));
            assert!(!error.message.contains("private"));
            handle.join().unwrap();
        }
    }

    #[test]
    fn invalid_or_oversized_success_response_is_not_a_silent_ack() {
        for body in [
            "".to_owned(),
            "[]".to_owned(),
            "not-json secret".to_owned(),
            r#"{"partialSuccess":true}"#.to_owned(),
            r#"{"partialSuccess":{"rejectedLogRecords":"2"}}"#.to_owned(),
            r#"{"partialSuccess":{"rejectedLogRecords":-1}}"#.to_owned(),
            format!(r#"{{"padding":"{}"}}"#, "x".repeat(MAX_RESPONSE_BYTES)),
        ] {
            let (base, _, handle) = server(vec![Reply::ok(&body)]);
            let report = transport(&base).send_report(&[error_event(1)], Duration::from_secs(2));
            assert_eq!(report.consumed.len(), 1);
            assert_eq!(report.rejected, 1);
            let error = report.error.unwrap();
            assert!(!error.retryable);
            assert!(!error.message.contains("secret"));
            handle.join().unwrap();
        }
    }

    #[test]
    fn zero_rejection_warnings_and_unknown_response_fields_are_accepted() {
        for body in [
            r#"{"extra":"ignored"}"#,
            r#"{"partialSuccess":{}}"#,
            r#"{"partialSuccess":{"rejectedLogRecords":"0","errorMessage":"warning"}}"#,
            r#"{"partialSuccess":null}"#,
        ] {
            let (base, _, handle) = server(vec![Reply::ok(body)]);
            let report = transport(&base).send_report(&[error_event(1)], Duration::from_secs(2));
            assert_eq!(report.consumed.len(), 1);
            assert_eq!(report.rejected, 0);
            assert!(report.error.is_none());
            handle.join().unwrap();
        }
    }

    #[test]
    fn all_signals_share_one_export_deadline() {
        let mut first = Reply::ok("{}");
        first.delay = Duration::from_millis(100);
        let mut second = Reply::ok("{}");
        second.delay = Duration::from_millis(100);
        let (base, _, handle) = server(vec![first, second]);
        let started = Instant::now();
        let report = transport(&base).send_report(
            &[error_event(1), metric_event(2)],
            Duration::from_millis(150),
        );
        assert!(started.elapsed() < Duration::from_millis(250));
        assert_eq!(report.consumed.len(), 1);
        assert!(report.error.unwrap().retryable);
        handle.join().unwrap();
    }

    #[test]
    fn response_rejection_fields_match_each_signal_and_zero_timeout_keeps_events() {
        for (event, field) in [
            (error_event(1), "rejectedLogRecords"),
            (metric_event(2), "rejectedDataPoints"),
            (span_event(3), "rejectedSpans"),
        ] {
            let body = serde_json::to_string(&json!({"partialSuccess":{field:1}})).unwrap();
            let (base, _, handle) = server(vec![Reply::ok(&body)]);
            let report = transport(&base).send_report(&[event], Duration::from_secs(2));
            assert_eq!(report.consumed.len(), 1);
            assert_eq!(report.rejected, 1);
            assert!(!report.error.unwrap().retryable);
            handle.join().unwrap();
        }
        let report = transport("http://127.0.0.1:9").send_report(&[error_event(1)], Duration::ZERO);
        assert!(report.consumed.is_empty());
        assert_eq!(report.rejected, 0);
        assert!(report.error.unwrap().retryable);
    }

    #[test]
    fn protojson_partial_rejection_reports_the_exact_count_over_http() {
        for encoded in ["1.0", "1e0", r#""1e0""#, "null"] {
            let body = format!(
                r#"{{"partialSuccess":{{"rejectedLogRecords":{encoded},"errorMessage":null}}}}"#
            );
            let (base, _, handle) = server(vec![Reply::ok(&body)]);
            let report = transport(&base)
                .send_report(&[error_event(1), error_event(2)], Duration::from_secs(2));
            assert_eq!(report.consumed.len(), 2);
            assert_eq!(report.rejected, usize::from(encoded != "null"));
            assert_eq!(report.error.is_some(), encoded != "null");
            handle.join().unwrap();
        }
    }
}
