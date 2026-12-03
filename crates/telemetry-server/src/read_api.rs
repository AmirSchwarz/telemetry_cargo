use crate::credentials::{CredentialManager, CredentialRole};
use axum::body::Body;
use axum::extract::{Path as RoutePath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{routing::get, Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use server_errors::{sqlite, Fingerprint};
use server_storage::{ArchiveLeaseAcquire, ArchiveLeaseRead, ArchivedFile, Journal};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use telemetry_schema::RemoteSettings;
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, ReadBuf, Take};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::io::ReaderStream;

const PAGE_SIZE: u32 = 128;

pub struct ReadApi {
    credentials: CredentialManager,
    journal: Mutex<Journal>,
    archive_directory: PathBuf,
    database: PathBuf,
    slots: Arc<Semaphore>,
    retention_enabled: bool,
    remote_settings: BTreeMap<String, RemoteSettings>,
}

impl ReadApi {
    pub fn new(
        credentials: CredentialManager,
        journal: Journal,
        archive_directory: PathBuf,
        database: PathBuf,
        retention_enabled: bool,
    ) -> Self {
        Self {
            credentials,
            journal: Mutex::new(journal),
            archive_directory,
            database,
            slots: Arc::new(Semaphore::new(4)),
            retention_enabled,
            remote_settings: BTreeMap::new(),
        }
    }

    pub fn with_remote_settings(mut self, settings: BTreeMap<String, RemoteSettings>) -> Self {
        self.remote_settings = settings;
        self
    }

    fn authenticate(&self, headers: &HeaderMap) -> Result<String, StatusCode> {
        self.credentials
            .authorize(CredentialRole::Analysis, headers)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
            .ok_or(StatusCode::UNAUTHORIZED)
    }

    fn authorize(
        &self,
        headers: &HeaderMap,
        app: &str,
    ) -> Result<OwnedSemaphorePermit, StatusCode> {
        if self.authenticate(headers)? != app {
            return Err(StatusCode::FORBIDDEN);
        }
        self.slot()
    }

    fn slot(&self) -> Result<OwnedSemaphorePermit, StatusCode> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
    }
}

pub fn routes(api: ReadApi) -> Router {
    Router::new()
        .route("/api/v1/apps", get(apps))
        .route("/api/v1/schemas", get(schemas))
        .route("/api/v1/errors", get(errors))
        .route(
            "/api/v1/errors/{fingerprint}/dimensions",
            get(error_dimensions),
        )
        .route("/api/v1/alerts", get(alerts))
        .route("/api/v1/sync/manifest", get(manifest))
        .route(
            "/api/v1/sync/lease",
            axum::routing::post(acquire_lease).delete(release_lease),
        )
        .route("/api/v1/partitions", get(partitions))
        .route("/api/v1/files/{id}", get(download))
        .route("/v1/config", get(remote_settings))
        .with_state(Arc::new(api))
        .layer(axum::middleware::map_response(
            |mut response: Response| async move {
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("private, no-store"),
                );
                response
            },
        ))
}

async fn remote_settings(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
) -> Result<Json<RemoteSettings>, StatusCode> {
    let app = api.authenticate(&headers)?;
    let _slot = api.slot()?;
    let settings = api.remote_settings.get(&app).ok_or(StatusCode::NOT_FOUND)?;
    let now = u64::try_from(archive_now()?).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    settings
        .validate(&app, now)
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(Json(settings.clone()))
}

async fn apps(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
) -> Result<Json<Value>, StatusCode> {
    let app = api.authenticate(&headers)?;
    let _slot = api.slot()?;
    Ok(Json(json!({"apps": [app]})))
}

async fn schemas(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
) -> Result<Json<Value>, StatusCode> {
    api.authenticate(&headers)?;
    let _slot = api.slot()?;
    let registry: Value = serde_json::from_str(include_str!("../../../schemas/registry-v1.json"))
        .expect("repository schema fixture must be valid");
    Ok(Json(json!({"version": 1, "events": registry})))
}

#[derive(Deserialize)]
struct Scope {
    app: String,
}

#[derive(Deserialize)]
struct ErrorPage {
    app: String,
    after: Option<String>,
}

async fn errors(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
    Query(query): Query<ErrorPage>,
) -> Result<Json<Value>, StatusCode> {
    let slot = api.authorize(&headers, &query.app)?;
    let after = query.after.as_deref().map(parse_fingerprint).transpose()?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let connection = open_read_only(&api.database).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let summaries = sqlite::list_summaries(&connection, &query.app, after, PAGE_SIZE as usize + 1)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let rows: Vec<_> = summaries
            .iter()
            .take(PAGE_SIZE as usize)
            .map(|summary| {
                json!({
                    "fingerprint": format_fingerprint(summary.fingerprint),
                    "status": format!("{:?}", summary.status).to_ascii_lowercase(),
                    "highest_severity": format!("{:?}", summary.highest_severity).to_ascii_lowercase(),
                    "count": summary.count,
                    "first_occurred_at_unix_ms": summary.first_occurred_at_unix_ms,
                    "last_occurred_at_unix_ms": summary.last_occurred_at_unix_ms,
                    "last_received_at_unix_ms": summary.last_received_at_unix_ms,
                })
            })
            .collect();
        let next_after = if summaries.len() > PAGE_SIZE as usize {
            Some(format_fingerprint(summaries[PAGE_SIZE as usize - 1].fingerprint))
        } else {
            None
        };
        Ok(Json(json!({"errors": rows, "next_after": next_after})))
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
}

async fn error_dimensions(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
    RoutePath(fingerprint): RoutePath<String>,
    Query(query): Query<Scope>,
) -> Result<Json<Value>, StatusCode> {
    let slot = api.authorize(&headers, &query.app)?;
    let fingerprint = parse_fingerprint(&fingerprint)?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let connection =
            open_read_only(&api.database).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        if sqlite::summary(&connection, &query.app, fingerprint)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
            .is_none()
        {
            return Err(StatusCode::NOT_FOUND);
        }
        let dimensions = sqlite::list_dimensions(&connection, &query.app, fingerprint)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let dimensions: Vec<_> = dimensions
            .into_iter()
            .map(|item| {
                json!({
                    "release": item.release,
                    "platform": item.platform,
                    "occurrences": item.occurrences,
                    "first_received_unix_ms": item.first_received_unix_ms,
                    "last_received_unix_ms": item.last_received_unix_ms,
                })
            })
            .collect();
        Ok(Json(json!({"dimensions": dimensions})))
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
}

#[derive(Deserialize)]
struct AlertPage {
    app: String,
    #[serde(default)]
    after_id: i64,
}

async fn alerts(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
    Query(query): Query<AlertPage>,
) -> Result<Json<Value>, StatusCode> {
    let slot = api.authorize(&headers, &query.app)?;
    if query.after_id < 0 {
        return Err(StatusCode::BAD_REQUEST);
    }
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let connection =
            open_read_only(&api.database).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let mut receipts = sqlite::list_notifications(
            &connection,
            &query.app,
            query.after_id,
            PAGE_SIZE as usize + 1,
        )
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let next_after = if receipts.len() > PAGE_SIZE as usize {
            receipts.truncate(PAGE_SIZE as usize);
            receipts.last().map(|receipt| receipt.id)
        } else {
            None
        };
        let alerts: Vec<_> = receipts
            .into_iter()
            .map(|receipt| {
                json!({
                    "id": receipt.id,
                    "fingerprint": format_fingerprint(receipt.fingerprint),
                    "rule": receipt.rule.as_str(),
                    "status": receipt.status.as_str(),
                    "observed_at_unix_ms": receipt.observed_at_unix_ms,
                    "attempts": receipt.attempts,
                    "terminal_at_unix_ms": receipt.terminal_at_unix_ms,
                    "grouped_into": receipt.grouped_into,
                    "grouped_count": receipt.grouped_count,
                })
            })
            .collect();
        Ok(Json(json!({"alerts": alerts, "next_after": next_after})))
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
}

fn open_read_only(path: &std::path::Path) -> rusqlite::Result<rusqlite::Connection> {
    let connection =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    connection.busy_timeout(std::time::Duration::from_secs(2))?;
    Ok(connection)
}

pub(crate) fn parse_fingerprint(encoded: &str) -> Result<Fingerprint, StatusCode> {
    if encoded.len() != 64 || !encoded.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut bytes = [0; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&encoded[index * 2..index * 2 + 2], 16)
            .map_err(|_| StatusCode::BAD_REQUEST)?;
    }
    Ok(Fingerprint::from_bytes(bytes))
}

pub(crate) fn format_fingerprint(fingerprint: Fingerprint) -> String {
    use std::fmt::Write;
    let mut encoded = String::with_capacity(64);
    for byte in fingerprint.as_bytes() {
        write!(encoded, "{byte:02x}").expect("writing to a String cannot fail");
    }
    encoded
}

const LEASE_HEADER: &str = "x-telemetry-archive-lease";

fn lease_token(headers: &HeaderMap) -> Result<Option<String>, StatusCode> {
    let mut values = headers.get_all(LEASE_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    let value = value.to_str().map_err(|_| StatusCode::BAD_REQUEST)?;
    if values.next().is_some()
        || value.len() != 64
        || !value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(Some(value.to_owned()))
}

async fn acquire_lease(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
    Query(query): Query<Scope>,
) -> Result<Json<Value>, StatusCode> {
    let slot = api.authorize(&headers, &query.app)?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let (token, _) =
            crate::auth::generate_token().map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let now = archive_now()?;
        let mut journal = api
            .journal
            .lock()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        match journal
            .acquire_archive_lease(&query.app, &token, now)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        {
            ArchiveLeaseAcquire::Acquired(lease) => Ok(Json(json!({
                "token": token, "through_id": lease.through_id, "revision": lease.revision,
                "expires_at_unix_ms": lease.expires_at_unix_ms,
            }))),
            ArchiveLeaseAcquire::Capacity => Err(StatusCode::TOO_MANY_REQUESTS),
            ArchiveLeaseAcquire::TokenConflict => Err(StatusCode::SERVICE_UNAVAILABLE),
        }
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
}

async fn release_lease(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
    Query(query): Query<Scope>,
) -> Result<StatusCode, StatusCode> {
    let slot = api.authorize(&headers, &query.app)?;
    let token = lease_token(&headers)?.ok_or(StatusCode::BAD_REQUEST)?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        api.journal
            .lock()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
            .release_archive_lease(&query.app, &token)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        Ok(StatusCode::NO_CONTENT)
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
}

fn archive_now() -> Result<i64, StatusCode> {
    crate::worker::unix_millis().ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

#[derive(Deserialize)]
struct ManifestQuery {
    app: String,
    #[serde(default)]
    after_id: i64,
    through_id: Option<i64>,
    snapshot: Option<u8>,
    revision: Option<i64>,
}

async fn manifest(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
    Query(query): Query<ManifestQuery>,
) -> Result<Json<Value>, StatusCode> {
    let page = archive_page(api, headers, query).await?;
    let files: Vec<_> = page.files.into_iter().map(file_metadata).collect();
    Ok(Json(json!({
        "app_id": page.app_id, "through_id": page.through_id, "revision": page.revision,
        "files": files, "next_after": page.next_after
    })))
}

async fn partitions(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
    Query(mut query): Query<ManifestQuery>,
) -> Result<Json<Value>, StatusCode> {
    query.snapshot.get_or_insert(1);
    let page = archive_page(api, headers, query).await?;
    let partitions: Vec<_> = page
        .files
        .into_iter()
        .map(|file| {
            json!({
                "file_id": file.id, "signal": file.signal, "category": file.category,
                "received_utc_day": file.received_utc_day, "row_count": file.row_count,
                "byte_size": file.byte_size,
            })
        })
        .collect();
    Ok(Json(json!({
        "app_id": page.app_id, "through_id": page.through_id, "revision": page.revision,
        "partitions": partitions, "next_after": page.next_after
    })))
}

struct ArchivePage {
    app_id: String,
    through_id: i64,
    revision: i64,
    files: Vec<ArchivedFile>,
    next_after: Option<i64>,
}

async fn archive_page(
    api: Arc<ReadApi>,
    headers: HeaderMap,
    query: ManifestQuery,
) -> Result<ArchivePage, StatusCode> {
    let slot = api.authorize(&headers, &query.app)?;
    let token = lease_token(&headers)?;
    let output = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let journal = api
            .journal
            .lock()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let (through_id, revision, mut files) = match token {
            Some(token) => leased_page(&journal, &query, &token)?,
            None => optimistic_page(&journal, &query, api.retention_enabled)?,
        };
        let next_after = if files.len() > PAGE_SIZE as usize {
            files.truncate(PAGE_SIZE as usize);
            files.last().map(|file| file.id)
        } else {
            None
        };
        Ok(ArchivePage {
            app_id: query.app,
            through_id,
            revision,
            files,
            next_after,
        })
    })
    .await;
    output.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
}

fn leased_page(
    journal: &Journal,
    query: &ManifestQuery,
    token: &str,
) -> Result<(i64, i64, Vec<ArchivedFile>), StatusCode> {
    if query.after_id < 0 || query.snapshot.is_some_and(|version| version != 1) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let page = journal
        .archive_page_under_lease(
            &query.app,
            token,
            query.after_id,
            PAGE_SIZE + 1,
            archive_now()?,
        )
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let ArchiveLeaseRead::Found { lease, value } = page else {
        return Err(StatusCode::CONFLICT);
    };
    if query.after_id > lease.through_id
        || query
            .through_id
            .is_some_and(|expected| expected != lease.through_id)
        || query
            .revision
            .is_some_and(|expected| expected != lease.revision)
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok((lease.through_id, lease.revision, value))
}

fn optimistic_page(
    journal: &Journal,
    query: &ManifestQuery,
    retention_enabled: bool,
) -> Result<(i64, i64, Vec<ArchivedFile>), StatusCode> {
    let (available, revision) = journal
        .archive_manifest_snapshot(&query.app)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if query.snapshot.is_some_and(|version| version != 1) {
        return Err(StatusCode::BAD_REQUEST);
    }
    if query.snapshot.is_none() && (retention_enabled || revision != 0) {
        return Err(StatusCode::CONFLICT);
    }
    if query.snapshot == Some(1)
        && (query.after_id != 0 || query.through_id.is_some())
        && (query.revision.is_none() || query.through_id.is_none())
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    if query.revision.is_some_and(|expected| expected != revision) {
        return Err(StatusCode::CONFLICT);
    }
    let through_id = query.through_id.unwrap_or(available);
    if query.after_id < 0 || query.after_id > through_id || through_id > available {
        return Err(StatusCode::BAD_REQUEST);
    }
    let files = journal
        .archive_page_at_revision(
            &query.app,
            query.after_id,
            through_id,
            PAGE_SIZE + 1,
            revision,
        )
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .ok_or(StatusCode::CONFLICT)?;
    Ok((through_id, revision, files))
}

fn file_metadata(file: ArchivedFile) -> Value {
    json!({
        "id": file.id, "name": file.name, "app_id": file.app_id, "signal": file.signal,
        "row_count": file.row_count, "min_received_at_unix_ms": file.min_received_at_unix_ms,
        "max_received_at_unix_ms": file.max_received_at_unix_ms,
        "byte_size": file.byte_size, "blake3": file.blake3
    })
}

async fn download(
    State(api): State<Arc<ReadApi>>,
    headers: HeaderMap,
    RoutePath(id): RoutePath<i64>,
    Query(query): Query<Scope>,
) -> Result<Response, StatusCode> {
    let slot = api.authorize(&headers, &query.app)?;
    if id <= 0 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let token = lease_token(&headers)?;
    let catalog = api.clone();
    let metadata = tokio::task::spawn_blocking(move || {
        let journal = catalog
            .journal
            .lock()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let now = archive_now()?;
        let metadata = match token {
            Some(token) => match journal
                .archive_file_under_lease(&query.app, &token, id, now)
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
            {
                ArchiveLeaseRead::MissingLease => return Err(StatusCode::CONFLICT),
                ArchiveLeaseRead::Found { value, .. } => value,
            },
            None => journal
                .archived_file_at(&query.app, id, now)
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?,
        };
        metadata.ok_or(StatusCode::NOT_FOUND)
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)??;
    if metadata.name != format!("archive-{id:020}.parquet") {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        options.custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32);
    }
    let mut file = options
        .open(api.archive_directory.join(&metadata.name))
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let file_metadata = file
        .metadata()
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let length = file_metadata.len();
    if !file_metadata.is_file() || length != metadata.byte_size || length == 0 {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    let etag = format!("\"{}\"", metadata.blake3);
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value.split(',').any(|entry| {
                let entry = entry.trim();
                entry == "*" || entry.strip_prefix("W/").unwrap_or(entry) == etag
            })
        })
    {
        return Ok((StatusCode::NOT_MODIFIED, [(header::ETAG, etag)]).into_response());
    }
    let requested = headers.get(header::RANGE).filter(|_| {
        headers
            .get(header::IF_RANGE)
            .is_none_or(|value| value.as_bytes() == etag.as_bytes())
    });
    let (begin, end, status) = if let Some(value) = requested {
        let Some((begin, end)) = value
            .to_str()
            .ok()
            .and_then(|value| parse_range(value, length))
        else {
            return Ok((
                StatusCode::RANGE_NOT_SATISFIABLE,
                [(header::CONTENT_RANGE, format!("bytes */{length}"))],
            )
                .into_response());
        };
        (begin, end, StatusCode::PARTIAL_CONTENT)
    } else {
        (0, length - 1, StatusCode::OK)
    };
    let count = end - begin + 1;
    file.seek(io::SeekFrom::Start(begin))
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let data = HeldDownload {
        read: file.take(count),
        _permit: slot,
    };
    let mut response = (status, Body::from_stream(ReaderStream::new(data))).into_response();
    let output = response.headers_mut();
    output.insert(header::ETAG, header_value(etag)?);
    output.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    output.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/vnd.apache.parquet"),
    );
    output.insert(header::CONTENT_LENGTH, header_value(count.to_string())?);
    if status == StatusCode::PARTIAL_CONTENT {
        output.insert(
            header::CONTENT_RANGE,
            header_value(format!("bytes {begin}-{end}/{length}"))?,
        );
    }
    Ok(response)
}

fn header_value(value: String) -> Result<HeaderValue, StatusCode> {
    HeaderValue::from_str(&value).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

fn parse_range(value: &str, length: u64) -> Option<(u64, u64)> {
    let (begin, end) = value.strip_prefix("bytes=")?.split_once('-')?;
    if begin.is_empty() {
        let suffix: u64 = end.parse().ok()?;
        return (suffix > 0).then(|| (length.saturating_sub(suffix), length - 1));
    }
    let begin: u64 = begin.parse().ok()?;
    let end = if end.is_empty() {
        length - 1
    } else {
        end.parse::<u64>().ok()?.min(length - 1)
    };
    (begin <= end).then_some((begin, end))
}

struct HeldDownload {
    read: Take<File>,
    _permit: OwnedSemaphorePermit,
}

impl AsyncRead for HeldDownload {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.read).poll_read(context, buffer)
    }
}
