//! Send a sanitized outbox notification to one operator-configured ntfy topic.

use std::{fmt, time::Duration};

use reqwest::{
    header::{HeaderMap, HeaderValue, AUTHORIZATION, RETRY_AFTER},
    Client, Request, StatusCode, Url,
};
use serde_json::json;

const DELIVERY_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_RETRY: Duration = Duration::from_secs(5);
const MAX_RETRY_SECS: u64 = 300;

pub(crate) struct Ntfy {
    client: Client,
    origin: Url,
    topic: String,
    authorization: Option<HeaderValue>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NotifyConfigError {
    Origin,
    Topic,
    Token,
    Client,
}

impl fmt::Display for NotifyConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Origin => "ntfy requires an HTTPS origin without credentials or URL parameters",
            Self::Topic => "ntfy topic must be 1–64 ASCII letters, numbers, underscores or dashes",
            Self::Token => "invalid ntfy bearer token",
            Self::Client => "could not initialize the ntfy HTTPS client",
        })
    }
}

impl std::error::Error for NotifyConfigError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AlertKind {
    NewError,
    ReturningError,
    SeverityEscalation,
    Fatal,
    CountBurst,
    FailureRate,
    ReleaseRegression,
    PerformanceThreshold,
    MissingHeartbeat,
    StoragePressure,
    IngestionSecurityFailures,
}

impl AlertKind {
    fn message(self) -> &'static str {
        match self {
            Self::NewError => "A new telemetry error was recorded.",
            Self::ReturningError => "A resolved telemetry error returned.",
            Self::SeverityEscalation => "A telemetry error increased in severity.",
            Self::Fatal => "A fatal telemetry error was recorded.",
            Self::CountBurst => "A telemetry error reached its configured occurrence threshold.",
            Self::FailureRate => "A configured action failure-rate threshold was reached.",
            Self::ReleaseRegression => "A configured release failure-rate regression was observed.",
            Self::PerformanceThreshold => "A configured span duration threshold was reached.",
            Self::MissingHeartbeat => "An expected telemetry checkpoint was not received.",
            Self::StoragePressure => "Telemetry storage reached a configured pressure threshold.",
            Self::IngestionSecurityFailures => {
                "Telemetry ingestion rejections reached a configured threshold."
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Delivery {
    Delivered,
    RetryAfter(Duration),
    PermanentFailure,
}

impl Ntfy {
    pub(crate) fn new(
        origin: &str,
        topic: &str,
        bearer_token: Option<&str>,
    ) -> Result<Self, NotifyConfigError> {
        let origin = parse_origin(origin)?;
        if topic.is_empty() || topic.len() > 64 || !topic.bytes().all(is_simple_label) {
            return Err(NotifyConfigError::Topic);
        }
        let authorization = bearer_token.map(bearer_header).transpose()?;
        let client = Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(DELIVERY_TIMEOUT)
            .timeout(DELIVERY_TIMEOUT)
            .build()
            .map_err(|_| NotifyConfigError::Client)?;
        Ok(Self {
            client,
            origin,
            topic: topic.to_owned(),
            authorization,
        })
    }

    /// Expose a stable opaque reference to the provider instead of the
    /// internal rule, fingerprint and journal sequence.
    pub(crate) async fn deliver_outbox(
        &self,
        idempotency_key: &str,
        kind: AlertKind,
        grouped_count: u32,
    ) -> Delivery {
        let reference = public_reference(idempotency_key);
        let Some(request) = self.request(&reference, kind, grouped_count) else {
            return Delivery::PermanentFailure;
        };
        match self.client.execute(request).await {
            Ok(response) => classify_response(response.status(), response.headers()),
            Err(error) if error.is_builder() => Delivery::PermanentFailure,
            Err(_) => Delivery::RetryAfter(DEFAULT_RETRY),
        }
    }

    fn request(
        &self,
        correlation_id: &str,
        kind: AlertKind,
        grouped_count: u32,
    ) -> Option<Request> {
        if correlation_id.is_empty()
            || correlation_id.len() > 96
            || !correlation_id
                .bytes()
                .all(|byte| is_simple_label(byte) || matches!(byte, b'.' | b':'))
        {
            return None;
        }
        let summary = match grouped_count {
            0 => String::new(),
            1 => " This summary includes one additional matching alert.".to_owned(),
            count => format!(" This summary includes {count} additional matching alerts."),
        };
        let message = format!(
            "{} Notification reference {correlation_id}.{summary}",
            kind.message()
        );
        let mut request = self.client.post(self.origin.clone()).json(&json!({
            "topic": self.topic,
            "title": "Telemetry alert",
            "message": message,
        }));
        if let Some(authorization) = &self.authorization {
            request = request.header(AUTHORIZATION, authorization.clone());
        }
        request.build().ok()
    }
}

fn public_reference(idempotency_key: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, idempotency_key.as_bytes());
    crate::auth::encode_hex(digest.as_ref())
}

fn parse_origin(origin: &str) -> Result<Url, NotifyConfigError> {
    let invalid = NotifyConfigError::Origin;
    let authority = origin.strip_prefix("https://").ok_or(invalid)?;
    let authority = authority.strip_suffix('/').unwrap_or(authority);
    if authority.is_empty()
        || authority.len() > 255
        || authority.bytes().any(|byte| {
            !byte.is_ascii_graphic() || matches!(byte, b'/' | b'\\' | b'@' | b'?' | b'#')
        })
    {
        return Err(invalid);
    }
    let url = Url::parse(origin).map_err(|_| invalid)?;
    if url.host_str().is_none()
        || url.path() != "/"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid);
    }
    Ok(url)
}

fn bearer_header(token: &str) -> Result<HeaderValue, NotifyConfigError> {
    let invalid = NotifyConfigError::Token;
    if token.is_empty()
        || token.len() > 256
        || !token
            .bytes()
            .all(|byte| is_simple_label(byte) || matches!(byte, b'.' | b'~'))
    {
        return Err(invalid);
    }
    let mut value = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| invalid)?;
    value.set_sensitive(true);
    Ok(value)
}

fn is_simple_label(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
}

fn classify_response(status: StatusCode, headers: &HeaderMap) -> Delivery {
    if status.is_success() {
        return Delivery::Delivered;
    }
    if status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
        || status.is_server_error()
    {
        let delay = headers
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .map(|seconds| Duration::from_secs(seconds.clamp(1, MAX_RETRY_SECS)))
            .unwrap_or(DEFAULT_RETRY);
        return Delivery::RetryAfter(delay);
    }
    Delivery::PermanentFailure
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::{header::CONTENT_TYPE, Method};
    use serde_json::Value;

    #[test]
    fn config_rejects_unexpected_destinations_topics_and_credentials() {
        for origin in [
            "http://ntfy.example.test",
            "https://alice@ntfy.example.test",
            "https://@ntfy.example.test",
            "https://ntfy.example.test/topic",
            "https://ntfy.example.test/?auth=secret",
            "https://ntfy.example.test/#fragment",
            "https://ntfy.example.test\\path",
        ] {
            assert_eq!(
                Ntfy::new(origin, "alerts", None).err(),
                Some(NotifyConfigError::Origin)
            );
        }
        let origin = "https://ntfy.example.test";
        assert_eq!(
            Ntfy::new(origin, "a/b", None).err(),
            Some(NotifyConfigError::Topic)
        );
        assert_eq!(
            Ntfy::new(origin, "alerts", Some("x\r\ny")).err(),
            Some(NotifyConfigError::Token)
        );
    }

    #[test]
    fn builds_fixed_json_root_request_without_telemetry() {
        let ntfy = Ntfy::new(
            "https://ntfy.example.test:8443",
            "telemetry_alerts",
            Some("test_token"),
        )
        .unwrap();
        let request = ntfy.request("61:fatal", AlertKind::Fatal, 0).unwrap();
        assert_eq!(request.method(), Method::POST);
        assert_eq!(request.url().as_str(), "https://ntfy.example.test:8443/");
        assert_eq!(request.headers()[CONTENT_TYPE], "application/json");
        let auth = &request.headers()[AUTHORIZATION];
        assert_eq!(auth, "Bearer test_token");
        assert!(auth.is_sensitive());
        let payload = request.body().unwrap().as_bytes().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(payload).unwrap(),
            json!({
                "topic": "telemetry_alerts",
                "title": "Telemetry alert",
                "message": "A fatal telemetry error was recorded. Notification reference 61:fatal.",
            })
        );
        assert!(ntfy
            .request("secret value", AlertKind::NewError, 0)
            .is_none());
    }

    #[test]
    fn actual_outbox_key_shapes_have_an_opaque_sendable_reference() {
        let ntfy = Ntfy::new("https://ntfy.example.test", "alerts", None).unwrap();
        let key = format!(
            "error/v1/{}/{}/severity_escalation",
            "a".repeat(64),
            i64::MAX
        );
        let reference = public_reference(&key);
        assert_eq!(reference.len(), 64);
        assert_eq!(public_reference(&key), reference);
        let request = ntfy
            .request(&reference, AlertKind::SeverityEscalation, 0)
            .unwrap();
        let payload = request.body().unwrap().as_bytes().unwrap();
        assert!(std::str::from_utf8(payload).unwrap().contains(&reference));
        assert!(!std::str::from_utf8(payload).unwrap().contains(&key));
    }

    #[test]
    fn grouped_request_includes_fixed_summary_with_only_a_count() {
        let ntfy = Ntfy::new("https://ntfy.example.test", "alerts", None).unwrap();
        let request = ntfy.request("123", AlertKind::CountBurst, 3).unwrap();
        let body = request.body().unwrap().as_bytes().unwrap();
        let message = serde_json::from_slice::<Value>(body).unwrap();
        assert_eq!(
            message["message"],
            "A telemetry error reached its configured occurrence threshold. Notification reference 123. This summary includes 3 additional matching alerts."
        );
    }

    #[test]
    #[ignore = "requires openssl, Python and an available loopback socket"]
    fn delivers_a_fixed_alert_over_verified_loopback_tls() {
        use std::{
            fs,
            io::{BufRead, BufReader},
            path::PathBuf,
            process::{Child, Command, Stdio},
        };

        struct Temp(PathBuf);
        impl Drop for Temp {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        struct Receiver(Child);
        impl Drop for Receiver {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }

        let temp =
            Temp(std::env::temp_dir().join(format!("telemetry-ntfy-{}", uuid::Uuid::new_v4())));
        fs::create_dir(&temp.0).unwrap();
        let openssl = |args: &[&str]| {
            let result = Command::new("openssl")
                .current_dir(&temp.0)
                .args(args)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "temporary test certificate setup failed"
            );
        };
        fs::write(
            temp.0.join("leaf.ext"),
            concat!(
                "basicConstraints=critical,CA:FALSE\n",
                "subjectAltName=IP:127.0.0.1\n",
                "extendedKeyUsage=serverAuth\n",
            ),
        )
        .unwrap();
        openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=Telemetry Test CA",
            "-keyout",
            "ca-key.pem",
            "-out",
            "ca.pem",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
        ]);
        openssl(&[
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=telemetry-loopback",
            "-keyout",
            "key.pem",
            "-out",
            "leaf.csr",
        ]);
        openssl(&[
            "x509",
            "-req",
            "-in",
            "leaf.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca-key.pem",
            "-CAcreateserial",
            "-out",
            "certificate.pem",
            "-days",
            "1",
            "-extfile",
            "leaf.ext",
        ]);
        let key = temp.0.join("key.pem");
        let certificate = temp.0.join("certificate.pem");
        let receiver = r#"
from http.server import BaseHTTPRequestHandler, HTTPServer
import json, ssl, sys

class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert self.path == "/" and self.headers["Authorization"] == "Bearer synthetic_token"
        assert message["topic"] == "synthetic_alerts" and message["title"] == "Telemetry alert"
        assert message["message"].startswith("A fatal telemetry error was recorded. Notification reference ")
        assert "error/v1/" not in message["message"]
        self.send_response(200)
        self.end_headers()

server = HTTPServer(("127.0.0.1", 0), Receiver)
server.timeout = 10
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(sys.argv[1], sys.argv[2])
server.socket = context.wrap_socket(server.socket, server_side=True)
print(server.server_port, flush=True)
server.handle_request()
"#;
        let mut process = Receiver(
            Command::new("python3")
                .args(["-I", "-c", receiver])
                .arg(&certificate)
                .arg(&key)
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let mut port = String::new();
        BufReader::new(process.0.stdout.take().unwrap())
            .read_line(&mut port)
            .unwrap();
        let port: u16 = port.trim().parse().unwrap();
        let root =
            reqwest::Certificate::from_pem(&fs::read(temp.0.join("ca.pem")).unwrap()).unwrap();

        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let mut ntfy = Ntfy::new(
                    &format!("https://127.0.0.1:{port}"),
                    "synthetic_alerts",
                    Some("synthetic_token"),
                )
                .unwrap();
                ntfy.client = Client::builder()
                    .https_only(true)
                    .no_proxy()
                    .timeout(DELIVERY_TIMEOUT)
                    .add_root_certificate(root)
                    .build()
                    .unwrap();
                let delivered = ntfy
                    .deliver_outbox("error/v1/synthetic/1/fatal", AlertKind::Fatal, 0)
                    .await;
                assert_eq!(delivered, Delivery::Delivered);
            });
    }

    #[test]
    fn classifies_http_outcomes_and_bounds_retry_delays() {
        let mut headers = HeaderMap::new();
        assert_eq!(
            classify_response(StatusCode::OK, &headers),
            Delivery::Delivered
        );
        for status in [
            StatusCode::TEMPORARY_REDIRECT,
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::BAD_REQUEST,
            StatusCode::NOT_FOUND,
        ] {
            assert_eq!(
                classify_response(status, &headers),
                Delivery::PermanentFailure
            );
        }
        assert_eq!(
            classify_response(StatusCode::SERVICE_UNAVAILABLE, &headers),
            Delivery::RetryAfter(DEFAULT_RETRY)
        );
        headers.insert(RETRY_AFTER, HeaderValue::from_static("600"));
        assert_eq!(
            classify_response(StatusCode::TOO_MANY_REQUESTS, &headers),
            Delivery::RetryAfter(Duration::from_secs(MAX_RETRY_SECS))
        );
        headers.insert(RETRY_AFTER, HeaderValue::from_static("25"));
        assert_eq!(
            classify_response(StatusCode::TOO_MANY_REQUESTS, &headers),
            Delivery::RetryAfter(Duration::from_secs(25))
        );
    }
}
