use crate::credentials::{CredentialManager, CredentialRole};
use axum::body::to_bytes;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{routing::post, Json, Router};
use flate2::read::MultiGzDecoder;
use serde_json::json;
use server_otlp::{DecodeError, IdentifierPolicy, Signal, MAX_BODY_BYTES};
use server_storage::{Journal, Record};
use std::io::Read;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;

const BODY_TIMEOUT: Duration = Duration::from_secs(10);
const RATE_INTERVAL: Duration = Duration::from_secs(1);
const MAX_REQUESTS_PER_INTERVAL: u32 = 20;
const MAX_IN_FLIGHT: usize = 4;

pub struct IngestApp {
    app_id: String,
    policy: IdentifierPolicy,
    requests_per_second: u32,
    rate: Mutex<RateWindow>,
}

pub struct Ingest {
    apps: Vec<IngestApp>,
    credentials: CredentialManager,
    remote_settings: std::collections::BTreeMap<String, telemetry_schema::RemoteSettings>,
    failed_requests: Option<Arc<std::sync::atomic::AtomicU64>>,
    journal: Mutex<Journal>,
    processing_ready: Arc<AtomicBool>,
    storage_open: Arc<AtomicBool>,
    slots: Arc<Semaphore>,
}

struct RateWindow {
    start: Instant,
    requests: u32,
}

impl IngestApp {
    pub fn new(app_id: String, policy: IdentifierPolicy) -> Self {
        Self {
            app_id,
            policy,
            requests_per_second: MAX_REQUESTS_PER_INTERVAL,
            rate: Mutex::new(RateWindow {
                start: Instant::now(),
                requests: 0,
            }),
        }
    }

    pub fn with_request_rate(mut self, rate: Option<std::num::NonZeroU32>) -> Self {
        if let Some(rate) = rate {
            self.requests_per_second = rate.get();
        }
        self
    }

    fn allow_request(&self) -> bool {
        let mut rate = self.rate.lock().expect("rate lock");
        if rate.start.elapsed() >= RATE_INTERVAL {
            rate.start = Instant::now();
            rate.requests = 0;
        }
        if rate.requests >= self.requests_per_second {
            return false;
        }
        rate.requests += 1;
        true
    }
}

impl Ingest {
    pub fn new(
        apps: Vec<IngestApp>,
        credentials: CredentialManager,
        journal: Journal,
        processing_ready: Arc<AtomicBool>,
        storage_open: Arc<AtomicBool>,
    ) -> Self {
        Self {
            apps,
            credentials,
            remote_settings: Default::default(),
            failed_requests: None,
            journal: Mutex::new(journal),
            processing_ready,
            storage_open,
            slots: Arc::new(Semaphore::new(MAX_IN_FLIGHT)),
        }
    }
    pub fn with_remote_settings(
        mut self,
        settings: std::collections::BTreeMap<String, telemetry_schema::RemoteSettings>,
    ) -> Self {
        self.remote_settings = settings;
        self
    }
    pub fn with_failed_requests(
        mut self,
        counter: Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> Self {
        self.failed_requests = counter;
        self
    }
}

pub fn routes(ingest: Ingest) -> Router {
    let ingest = Arc::new(ingest);
    Router::new()
        .route("/v1/logs", post(logs))
        .route("/v1/metrics", post(metrics))
        .route("/v1/traces", post(traces))
        .route_layer(axum::middleware::from_fn_with_state(
            ingest.clone(),
            count_failures,
        ))
        .route("/health/ready", axum::routing::get(ready))
        .route("/v1/config", axum::routing::get(remote_settings))
        .with_state(ingest)
}

async fn count_failures(
    State(ingest): State<Arc<Ingest>>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    let response = next.run(request).await;
    if matches!(
        response.status(),
        StatusCode::BAD_REQUEST
            | StatusCode::UNAUTHORIZED
            | StatusCode::FORBIDDEN
            | StatusCode::PAYLOAD_TOO_LARGE
            | StatusCode::UNSUPPORTED_MEDIA_TYPE
    ) {
        if let Some(counter) = &ingest.failed_requests {
            let mut value = counter.load(Ordering::Relaxed);
            while value != u64::MAX {
                match counter.compare_exchange_weak(
                    value,
                    value + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(current) => value = current,
                }
            }
        }
    }
    response
}

async fn ready(State(ingest): State<Arc<Ingest>>) -> StatusCode {
    if !ingest.processing_ready.load(Ordering::Relaxed)
        || !ingest.storage_open.load(Ordering::Relaxed)
    {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    let Ok(slot) = ingest.slots.clone().try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE;
    };
    let ready = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        ingest
            .journal
            .try_lock()
            .is_ok_and(|journal| journal.has_capacity().unwrap_or(false))
    })
    .await;
    if matches!(ready, Ok(true)) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn remote_settings(State(ingest): State<Arc<Ingest>>, headers: HeaderMap) -> Response {
    let app_id = match ingest
        .credentials
        .authorize(CredentialRole::Ingestion, &headers)
    {
        Ok(Some(app_id)) => app_id,
        Ok(None) => return StatusCode::UNAUTHORIZED.into_response(),
        Err(_) => {
            return Format::Json.retry(
                StatusCode::SERVICE_UNAVAILABLE,
                14,
                "credentials unavailable",
            )
        }
    };
    let Some(app) = ingest.apps.iter().find(|app| app.app_id == app_id) else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if !app.allow_request() {
        return Format::Json.retry(StatusCode::TOO_MANY_REQUESTS, 8, "request rate exceeded");
    }
    let Some(settings) = ingest.remote_settings.get(&app_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(now) = crate::worker::unix_millis().and_then(|now| u64::try_from(now).ok()) else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if settings.validate(&app_id, now).is_err() {
        return StatusCode::NOT_FOUND.into_response();
    }
    ([(header::CACHE_CONTROL, "no-store")], Json(settings)).into_response()
}

async fn logs(State(ingest): State<Arc<Ingest>>, request: Request) -> Response {
    ingest_request(ingest, Signal::Logs, request).await
}

async fn metrics(State(ingest): State<Arc<Ingest>>, request: Request) -> Response {
    ingest_request(ingest, Signal::Metrics, request).await
}

async fn traces(State(ingest): State<Arc<Ingest>>, request: Request) -> Response {
    ingest_request(ingest, Signal::Traces, request).await
}

async fn ingest_request(ingest: Arc<Ingest>, signal: Signal, request: Request) -> Response {
    let format = Format::from_headers(request.headers());
    let response_format = format.unwrap_or(Format::Json);
    let app_id = match ingest
        .credentials
        .authorize(CredentialRole::Ingestion, request.headers())
    {
        Ok(Some(app_id)) => app_id,
        Ok(None) => {
            let mut response = response_format.failure(
                StatusCode::UNAUTHORIZED,
                16,
                "invalid ingestion credential",
            );
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
            return response;
        }
        Err(_) => {
            return response_format.retry(
                StatusCode::SERVICE_UNAVAILABLE,
                14,
                "credentials unavailable",
            )
        }
    };
    let Some(app_index) = ingest.apps.iter().position(|app| app.app_id == app_id) else {
        return response_format.retry(
            StatusCode::SERVICE_UNAVAILABLE,
            14,
            "application unavailable",
        );
    };
    if !ingest.storage_open.load(Ordering::Relaxed) {
        return response_format.retry(StatusCode::SERVICE_UNAVAILABLE, 14, "storage pressure");
    }
    if !ingest.apps[app_index].allow_request() {
        return response_format.retry(StatusCode::TOO_MANY_REQUESTS, 8, "request rate exceeded");
    }
    let Ok(slot) = ingest.slots.clone().try_acquire_owned() else {
        return response_format.retry(StatusCode::SERVICE_UNAVAILABLE, 14, "ingestion busy");
    };
    let (parts, body) = request.into_parts();
    let Some(format) = format else {
        return response_format.failure(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            3,
            "unsupported OTLP content type",
        );
    };
    let gzip = match encoding(&parts.headers) {
        Ok(gzip) => gzip,
        Err(reason) => return format.failure(StatusCode::UNSUPPORTED_MEDIA_TYPE, 3, reason),
    };
    let max_bytes = format.max_bytes();
    let received_at_unix_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(elapsed) => elapsed.as_millis().min(i64::MAX as u128) as i64,
        Err(_) => {
            return response_format.retry(
                StatusCode::SERVICE_UNAVAILABLE,
                14,
                "server clock unavailable",
            )
        }
    };
    let body = match tokio::time::timeout(BODY_TIMEOUT, to_bytes(body, max_bytes)).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(error))
            if std::error::Error::source(&error)
                .is_some_and(|source| source.is::<http_body_util::LengthLimitError>()) =>
        {
            return response_format.failure(
                StatusCode::PAYLOAD_TOO_LARGE,
                8,
                "request body too large",
            );
        }
        Ok(Err(_)) | Err(_) => {
            return response_format.retry(
                StatusCode::SERVICE_UNAVAILABLE,
                14,
                "request body interrupted or timed out",
            );
        }
    };
    match tokio::task::spawn_blocking(move || {
        let _slot = slot;
        if gzip {
            let mut decompressed = Vec::new();
            if MultiGzDecoder::new(body.as_ref())
                .take(max_bytes as u64 + 1)
                .read_to_end(&mut decompressed)
                .is_err()
            {
                return response_format.failure(StatusCode::BAD_REQUEST, 3, "invalid gzip request");
            }
            persist(
                &ingest,
                &ingest.apps[app_index],
                format,
                signal,
                received_at_unix_ms,
                &decompressed,
            )
        } else {
            persist(
                &ingest,
                &ingest.apps[app_index],
                format,
                signal,
                received_at_unix_ms,
                &body,
            )
        }
    })
    .await
    {
        Ok(response) => response,
        Err(_) => {
            response_format.retry(StatusCode::SERVICE_UNAVAILABLE, 14, "ingestion unavailable")
        }
    }
}

#[derive(Clone, Copy)]
enum Format {
    Json,
    #[cfg(feature = "protobuf")]
    Protobuf,
}

impl Format {
    fn from_headers(headers: &HeaderMap) -> Option<Self> {
        let mut content_types = headers.get_all(header::CONTENT_TYPE).iter();
        let mime = content_types
            .next()?
            .to_str()
            .ok()?
            .split(';')
            .next()?
            .trim();
        if content_types.next().is_some() {
            return None;
        }
        if mime.eq_ignore_ascii_case("application/json") {
            return Some(Self::Json);
        }
        #[cfg(feature = "protobuf")]
        if mime.eq_ignore_ascii_case("application/x-protobuf") {
            return Some(Self::Protobuf);
        }
        None
    }

    fn max_bytes(self) -> usize {
        match self {
            Self::Json => MAX_BODY_BYTES,
            #[cfg(feature = "protobuf")]
            Self::Protobuf => server_otlp::MAX_PROTOBUF_BODY_BYTES,
        }
    }

    fn failure(self, status: StatusCode, code: u8, message: &'static str) -> Response {
        match self {
            Self::Json => (status, Json(json!({"code": code, "message": message}))).into_response(),
            #[cfg(feature = "protobuf")]
            Self::Protobuf => protobuf_response(
                status,
                server_otlp::encode_protobuf_status(code.into(), message),
            ),
        }
    }

    fn retry(self, status: StatusCode, code: u8, message: &'static str) -> Response {
        let mut response = self.failure(status, code, message);
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        response
    }
}

#[cfg(feature = "protobuf")]
fn protobuf_response(status: StatusCode, body: Vec<u8>) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/x-protobuf")],
        body,
    )
        .into_response()
}

fn encoding(headers: &HeaderMap) -> Result<bool, &'static str> {
    let mut encodings = headers.get_all(header::CONTENT_ENCODING).iter();
    match (encodings.next(), encodings.next()) {
        (None, _) => Ok(false),
        (Some(value), None) if value.as_bytes().eq_ignore_ascii_case(b"identity") => Ok(false),
        (Some(value), None) if value.as_bytes().eq_ignore_ascii_case(b"gzip") => Ok(true),
        _ => Err("expected identity or gzip content encoding"),
    }
}

fn persist(
    ingest: &Ingest,
    app: &IngestApp,
    format: Format,
    signal: Signal,
    received_at_unix_ms: i64,
    data: &[u8],
) -> Response {
    let result = match format {
        Format::Json => server_otlp::decode_registered(signal, &app.app_id, data, &app.policy),
        #[cfg(feature = "protobuf")]
        Format::Protobuf => {
            server_otlp::decode_protobuf_registered(signal, &app.app_id, data, &app.policy)
        }
    };
    let decoded = match result {
        Ok(decoded) => decoded,
        Err(DecodeError::AppMismatch) => {
            return format.failure(
                StatusCode::FORBIDDEN,
                7,
                "resource app does not match ingestion credential",
            )
        }
        Err(DecodeError::TooLarge | DecodeError::TooManyRecords) => {
            return format.failure(
                StatusCode::PAYLOAD_TOO_LARGE,
                8,
                "OTLP request exceeds resource limits",
            )
        }
        Err(_) => {
            return format.failure(
                StatusCode::BAD_REQUEST,
                3,
                "invalid or unsupported OTLP request",
            )
        }
    };
    let (journal_signal, rejected_field) = match signal {
        Signal::Logs => (server_storage::Signal::Logs, "rejectedLogRecords"),
        Signal::Metrics => (server_storage::Signal::Metrics, "rejectedDataPoints"),
        Signal::Traces => (server_storage::Signal::Traces, "rejectedSpans"),
    };
    if !decoded.records.is_empty() {
        let rows: Vec<_> = decoded
            .records
            .iter()
            .map(|record| Record {
                payload: &record.payload,
                delivery_key: record.delivery_key.as_deref(),
            })
            .collect();
        let committed = ingest.journal.lock().is_ok_and(|mut journal| {
            journal
                .append(&app.app_id, journal_signal, received_at_unix_ms, &rows)
                .is_ok()
        });
        if !committed {
            return format.retry(
                StatusCode::SERVICE_UNAVAILABLE,
                14,
                "journal unavailable or full",
            );
        }
    }
    #[cfg(feature = "protobuf")]
    if matches!(format, Format::Protobuf) {
        return protobuf_response(
            StatusCode::OK,
            server_otlp::encode_protobuf_response(signal, decoded.rejected),
        );
    }
    if decoded.rejected == 0 {
        return Json(json!({})).into_response();
    }
    Json(json!({
        "partialSuccess": {
            rejected_field: decoded.rejected.to_string(),
            "errorMessage": "invalid or unsupported records"
        }
    }))
    .into_response()
}
