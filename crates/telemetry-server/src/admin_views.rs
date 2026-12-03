use crate::credentials::CredentialManager;
use crate::read_api::format_fingerprint;
use axum::{
    extract::{Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode, Uri},
    response::{Html, IntoResponse, Redirect, Response},
    routing::get,
    Router,
};
use rusqlite::{params, Connection, OpenFlags};
use serde::Deserialize;
use server_admin::Admin;
use server_errors::sqlite;
use std::{fmt::Write, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::Semaphore;

const ARCHIVE_SUMMARY_LIMIT: usize = 10_000;
const DIMENSION_GROUP_LIMIT: usize = 512;
const DIMENSION_ROW_LIMIT: usize = 50;
const ALERT_PAGE_SIZE: usize = 50;
const RECENT_ARCHIVE_LIMIT: usize = 25;
const EVENT_PAGE_SIZE: usize = 50;

const STYLES: &str = "body{margin:0;background:#f4f6fb;color:#172131;font:1rem/1.5 system-ui}main{max-width:76rem;margin:auto;padding:2rem 1rem}nav{display:flex;gap:.8rem;flex-wrap:wrap;border-bottom:1px solid #cdd5e4;padding-bottom:.8rem}nav [aria-current=page]{font-weight:700;color:#172131}a{color:#233f86}h1{margin-bottom:.4rem}form{margin:.5rem 0 1.5rem}select,button{padding:.35rem .65rem;font:inherit}section{margin:1.75rem 0}.scroll{overflow-x:auto;background:white;border:1px solid #cdd5e4;border-radius:.5rem}table{width:100%;border-collapse:collapse;text-align:left}td,th{padding:.65rem .8rem;border-bottom:1px solid #e6eaf2}tr:last-child td{border-bottom:0}th{background:#edf1f8}dl{display:grid;grid-template-columns:repeat(auto-fit,minmax(9rem,1fr));gap:.75rem}dl div{padding:.8rem;background:#fff;border:1px solid #cdd5e4;border-radius:.5rem}dt{font-weight:600}dd{margin:0;font-size:1.15rem;font-variant-numeric:tabular-nums}code{white-space:nowrap}";

struct AdminViews {
    admin: Admin,
    database: PathBuf,
    credentials: CredentialManager,
    work: Arc<Semaphore>,
}

pub fn routes(admin: Admin, database: PathBuf, credentials: CredentialManager) -> Router {
    Router::new()
        .route("/admin/applications", get(show))
        .route("/admin/alerts", get(show))
        .route("/admin/events", get(show))
        .route("/admin/storage", get(show))
        .with_state(Arc::new(AdminViews {
            admin,
            database,
            credentials,
            work: Arc::new(Semaphore::new(4)),
        }))
        .layer(axum::middleware::map_response(security_headers))
}

async fn security_headers(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'; style-src 'unsafe-inline'",
        ),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum View {
    Applications,
    Alerts,
    Events,
    Storage,
}

impl View {
    fn path(self) -> &'static str {
        match self {
            Self::Applications => "/admin/applications",
            Self::Alerts => "/admin/alerts",
            Self::Events => "/admin/events",
            Self::Storage => "/admin/storage",
        }
    }

    fn title(self) -> &'static str {
        match self {
            Self::Applications => "Applications",
            Self::Alerts => "Alert delivery",
            Self::Events => "Recent events",
            Self::Storage => "Storage",
        }
    }
}

#[derive(Deserialize)]
struct Page {
    app: Option<String>,
    #[serde(default)]
    after_id: i64,
    before_id: Option<i64>,
    signal: Option<String>,
}

#[derive(Clone, Copy, PartialEq)]
enum EventSignal {
    Logs,
    Metrics,
    Traces,
}

impl EventSignal {
    fn parse(value: Option<&str>) -> Result<Option<Self>, StatusCode> {
        match value {
            None | Some("") => Ok(None),
            Some("logs") => Ok(Some(Self::Logs)),
            Some("metrics") => Ok(Some(Self::Metrics)),
            Some("traces") => Ok(Some(Self::Traces)),
            _ => Err(StatusCode::BAD_REQUEST),
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Logs => "logs",
            Self::Metrics => "metrics",
            Self::Traces => "traces",
        }
    }
}

async fn show(
    State(context): State<Arc<AdminViews>>,
    headers: HeaderMap,
    uri: Uri,
    Query(page): Query<Page>,
) -> Result<Response, StatusCode> {
    if context
        .admin
        .authenticate(&headers)
        .await
        .map_err(unavailable)?
        .is_none()
    {
        return Ok(Redirect::to("/admin/login").into_response());
    }
    let view = match uri.path() {
        "/admin/applications" => View::Applications,
        "/admin/alerts" => View::Alerts,
        "/admin/events" => View::Events,
        "/admin/storage" => View::Storage,
        _ => return Err(StatusCode::NOT_FOUND),
    };
    let app_ids = context.credentials.app_ids().map_err(unavailable)?;
    let app = scope(&app_ids, page.app.as_deref())?.to_owned();
    if page.after_id < 0 || page.before_id.is_some_and(|id| id <= 0) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let signal = EventSignal::parse(page.signal.as_deref())?;
    let slot = context
        .work
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    let html = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let mut connection =
            Connection::open_with_flags(&context.database, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(unavailable)?;
        connection
            .busy_timeout(Duration::from_secs(2))
            .map_err(unavailable)?;
        let snapshot = connection.transaction().map_err(unavailable)?;
        let mut html = page_start(view, &app, &app_ids);
        match view {
            View::Applications => applications(&snapshot, &app, &mut html)?,
            View::Alerts => alerts(&snapshot, &app, page.after_id, &mut html)?,
            View::Events => recent_events(&snapshot, &app, page.before_id, signal, &mut html)?,
            View::Storage => storage(&snapshot, &app, &mut html)?,
        }
        html.push_str("</main></body></html>");
        Ok::<_, StatusCode>(html)
    })
    .await
    .map_err(unavailable)??;
    Ok(Html(html).into_response())
}

fn scope<'a>(app_ids: &'a [String], requested: Option<&str>) -> Result<&'a str, StatusCode> {
    match requested {
        Some(id) => app_ids.iter().find(|app| app.as_str() == id),
        None => app_ids.first(),
    }
    .map(String::as_str)
    .ok_or(StatusCode::NOT_FOUND)
}

fn page_start(view: View, app: &str, app_ids: &[String]) -> String {
    let title = view.title();
    let app = escape(app);
    let mut html = format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><title>{title}</title><style>{STYLES}</style></head><body><main><nav aria-label=\"Administration\"><a href=\"/admin\">Administration</a>"
    );
    for (path, label) in [
        (View::Applications.path(), "Applications"),
        ("/admin/errors", "Error inbox"),
        (View::Alerts.path(), "Alerts"),
        (View::Events.path(), "Events"),
        (View::Storage.path(), "Storage"),
        ("/admin/tokens", "Tokens"),
    ] {
        let current = if view.path() == path {
            " aria-current=\"page\""
        } else {
            ""
        };
        write!(html, "<a href=\"{path}?app={app}\"{current}>{label}</a>").unwrap();
    }
    write!(html, "</nav><h1>{title}</h1>").unwrap();
    if app_ids.len() > 1 {
        write!(
            html,
            "<form action=\"{}\" method=\"get\"><label for=\"app\">Application </label><select name=\"app\" id=\"app\">",
            view.path()
        ).unwrap();
        for candidate in app_ids {
            let candidate = escape(candidate);
            let selected = if candidate == app { " selected" } else { "" };
            write!(
                html,
                "<option value=\"{candidate}\"{selected}>{candidate}</option>"
            )
            .unwrap();
        }
        html.push_str("</select> <button type=\"submit\">View</button></form>");
    } else {
        write!(html, "<p>Application <strong>{app}</strong></p>").unwrap();
    }
    html
}

struct SignalCount {
    signal: String,
    files: usize,
    rows: u64,
    bytes: u64,
}

fn catalog_summary(connection: &Connection, app: &str) -> rusqlite::Result<Vec<SignalCount>> {
    let mut query = connection.prepare(
        "WITH recent AS (
             SELECT signal, row_count, byte_size FROM ingestion_archive_files
             WHERE app_id = ?1 AND retired_revision IS NULL ORDER BY id DESC LIMIT ?2
         )
         SELECT signal, COUNT(*), SUM(row_count), SUM(byte_size)
         FROM recent GROUP BY signal ORDER BY signal",
    )?;
    let rows = query.query_map(params![app, ARCHIVE_SUMMARY_LIMIT], |row| {
        Ok(SignalCount {
            signal: row.get(0)?,
            files: row.get(1)?,
            rows: row.get(2)?,
            bytes: row.get(3)?,
        })
    })?;
    rows.collect()
}

fn catalog_cards(html: &mut String, groups: &[SignalCount]) {
    let files: usize = groups.iter().map(|group| group.files).sum();
    let records = groups
        .iter()
        .fold(0u64, |total, group| total.saturating_add(group.rows));
    let bytes = groups
        .iter()
        .fold(0u64, |total, group| total.saturating_add(group.bytes));
    write!(
        html,
        "<dl><div><dt>Published files</dt><dd>{files}</dd></div><div><dt>Published records</dt><dd>{records}</dd></div><div><dt>Archive size</dt><dd>{}</dd></div></dl>",
        size(bytes)
    ).unwrap();
    if files == ARCHIVE_SUMMARY_LIMIT {
        write!(
            html,
            "<p>Counts cover up to the latest {ARCHIVE_SUMMARY_LIMIT} published files.</p>"
        )
        .unwrap();
    }
}

fn applications(connection: &Connection, app: &str, html: &mut String) -> Result<(), StatusCode> {
    let groups = catalog_summary(connection, app).map_err(unavailable)?;
    catalog_cards(html, &groups);
    if !groups.is_empty() {
        html.push_str("<section><h2>Records by signal</h2><div class=\"scroll\"><table><thead><tr><th>Signal</th><th>Files</th><th>Records</th><th>Size</th></tr></thead><tbody>");
        for group in groups {
            write!(
                html,
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                escape(&group.signal),
                group.files,
                group.rows,
                size(group.bytes)
            )
            .unwrap();
        }
        html.push_str("</tbody></table></div></section>");
    }

    html.push_str("<section><h2>Error occurrences by release and platform</h2>");
    let mut query = connection
        .prepare(
            "WITH recent AS (
             SELECT fingerprint FROM error_groups WHERE app_id = ?1
             ORDER BY last_received DESC, fingerprint DESC LIMIT ?2
         )
         SELECT release, platform, SUM(occurrences) FROM recent
         CROSS JOIN error_dimensions USING (fingerprint)
         WHERE app_id = ?1 GROUP BY release, platform
         ORDER BY SUM(occurrences) DESC, release, platform LIMIT ?3",
        )
        .map_err(unavailable)?;
    let dimensions = query
        .query_map(
            params![app, DIMENSION_GROUP_LIMIT, DIMENSION_ROW_LIMIT],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, u64>(2)?,
                ))
            },
        )
        .map_err(unavailable)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(unavailable)?;
    if dimensions.is_empty() {
        html.push_str("<p>No release or platform dimensions have been recorded.</p>");
    } else {
        write!(
            html,
            "<p>Up to {DIMENSION_ROW_LIMIT} pairs from the latest {DIMENSION_GROUP_LIMIT} error groups.</p><div class=\"scroll\"><table><thead><tr><th>Release</th><th>Platform</th><th>Occurrences</th></tr></thead><tbody>"
        ).unwrap();
        for (release, platform, occurrences) in dimensions {
            write!(
                html,
                "<tr><td>{}</td><td>{}</td><td>{occurrences}</td></tr>",
                escape(&release),
                escape(&platform)
            )
            .unwrap();
        }
        html.push_str("</tbody></table></div>");
    }
    html.push_str("</section>");
    Ok(())
}

fn alerts(
    connection: &Connection,
    app: &str,
    after: i64,
    html: &mut String,
) -> Result<(), StatusCode> {
    let receipts = sqlite::list_notifications(connection, app, after, ALERT_PAGE_SIZE + 1)
        .map_err(unavailable)?;
    if receipts.is_empty() {
        html.push_str("<p>No alert receipts on this page.</p>");
        return Ok(());
    }

    html.push_str("<div class=\"scroll\"><table><thead><tr><th>Receipt</th><th>Rule</th><th>Status</th><th>Grouped</th><th>Attempts</th><th>Observed</th><th>Completed</th><th>Fingerprint</th></tr></thead><tbody>");
    for receipt in receipts.iter().take(ALERT_PAGE_SIZE) {
        let time = utc(connection, receipt.observed_at_unix_ms).map_err(unavailable)?;
        let terminal = receipt
            .terminal_at_unix_ms
            .map(|ms| utc(connection, ms))
            .transpose()
            .map_err(unavailable)?;
        let grouped = match (receipt.grouped_into, receipt.grouped_count) {
            (Some(parent), _) => format!("In receipt {parent}"),
            (_, 0) => "—".to_owned(),
            (_, count) => format!("{count} additional"),
        };
        write!(
            html,
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{grouped}</td><td>{}</td><td>{time}</td><td>{}</td><td><code>{}</code></td></tr>",
            receipt.id, rule_name(receipt.rule), status_name(receipt.status), receipt.attempts,
            terminal.as_deref().unwrap_or("—"), format_fingerprint(receipt.fingerprint),
        ).unwrap();
    }
    html.push_str("</tbody></table></div>");
    if receipts.len() > ALERT_PAGE_SIZE {
        let cursor = receipts[ALERT_PAGE_SIZE - 1].id;
        write!(
            html,
            "<p><a href=\"/admin/alerts?app={}&amp;after_id={cursor}\">Next page</a></p>",
            escape(app)
        )
        .unwrap();
    }
    Ok(())
}

fn recent_events(
    connection: &Connection,
    app: &str,
    before_id: Option<i64>,
    signal: Option<EventSignal>,
    html: &mut String,
) -> Result<(), StatusCode> {
    let app_html = escape(app);
    write!(html, "<form method=\"get\"><input type=\"hidden\" name=\"app\" value=\"{app_html}\"><label for=\"signal\">Signal </label><select name=\"signal\" id=\"signal\">")
        .unwrap();
    for candidate in [
        None,
        Some(EventSignal::Logs),
        Some(EventSignal::Metrics),
        Some(EventSignal::Traces),
    ] {
        let label = candidate.map_or("", EventSignal::label);
        let selected = if candidate == signal { " selected" } else { "" };
        let name = candidate.map_or("All signals", EventSignal::label);
        write!(html, "<option value=\"{label}\"{selected}>{name}</option>").unwrap();
    }
    html.push_str("</select> <button type=\"submit\">Filter</button></form><p>This page shows metadata from the latest journal records before they move to Parquet.</p>");
    let mut query = connection
        .prepare(
            "WITH recent AS (
                SELECT sequence, signal, received_at_unix_ms FROM ingestion_journal
                WHERE app_id = ?1 AND archive_file_id IS NULL AND sequence < ?2
                AND (?3 IS NULL OR signal = ?3)
                ORDER BY sequence DESC LIMIT ?4
             )
             SELECT recent.sequence, recent.signal, recent.received_at_unix_ms,
                    json_extract(journal.payload, '$.category'),
                    json_extract(journal.payload, '$.event_type'),
                    json_extract(journal.payload, '$.app_version')
             FROM recent JOIN ingestion_journal AS journal USING (sequence)
             ORDER BY recent.sequence DESC",
        )
        .map_err(unavailable)?;
    let records = query
        .query_map(
            params![
                app,
                before_id.unwrap_or(i64::MAX),
                signal.map(EventSignal::label),
                EVENT_PAGE_SIZE + 1,
            ],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, u64>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                ))
            },
        )
        .map_err(unavailable)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(unavailable)?;
    if records.is_empty() {
        html.push_str("<p>No matching recent events.</p>");
        return Ok(());
    }
    html.push_str("<div class=\"scroll\"><table><thead><tr><th>Sequence</th><th>Signal</th><th>Category</th><th>Event</th><th>Release</th><th>Received</th></tr></thead><tbody>");
    for (id, signal, received, category, event, release) in records.iter().take(EVENT_PAGE_SIZE) {
        let received = utc(connection, *received).map_err(unavailable)?;
        write!(
            html,
            "<tr><td>{id}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{received}</td></tr>",
            escape(signal),
            escape(category.as_deref().unwrap_or("—")),
            escape(event.as_deref().unwrap_or("—")),
            escape(release.as_deref().unwrap_or("—")),
        )
        .unwrap();
    }
    html.push_str("</tbody></table></div>");
    if records.len() > EVENT_PAGE_SIZE {
        let next = records[EVENT_PAGE_SIZE - 1].0;
        let signal = signal.map_or("", EventSignal::label);
        write!(html, "<p><a href=\"/admin/events?app={app_html}&amp;signal={signal}&amp;before_id={next}\">Older events</a></p>").unwrap();
    }
    Ok(())
}

fn storage(connection: &Connection, app: &str, html: &mut String) -> Result<(), StatusCode> {
    let groups = catalog_summary(connection, app).map_err(unavailable)?;
    catalog_cards(html, &groups);
    let (queued_rows, queued_bytes): (u64, u64) = connection
        .query_row(
            "SELECT row_count, byte_count FROM ingestion_usage WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(unavailable)?;
    let revision: u64 = connection.query_row(
        "SELECT COALESCE((SELECT revision FROM ingestion_archive_app_revisions WHERE app_id = ?1), 0)",
        [app], |row| row.get(0),
    ).map_err(unavailable)?;
    write!(
        html,
        "<section><h2>Journal and catalog</h2><dl><div><dt>Journal records across all applications</dt><dd>{queued_rows}</dd></div><div><dt>Logical journal size</dt><dd>{}</dd></div><div><dt>Application catalog revision</dt><dd>{revision}</dd></div></dl></section>",
        size(queued_bytes)
    ).unwrap();

    let mut query = connection
        .prepare(
            "SELECT id, signal, category, row_count, byte_size, max_received_at
         FROM ingestion_archive_files
         WHERE app_id = ?1 AND retired_revision IS NULL ORDER BY id DESC LIMIT ?2",
        )
        .map_err(unavailable)?;
    let files = query
        .query_map(params![app, RECENT_ARCHIVE_LIMIT], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, u64>(3)?,
                row.get::<_, u64>(4)?,
                row.get::<_, i64>(5)?,
            ))
        })
        .map_err(unavailable)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(unavailable)?;
    html.push_str("<section><h2>Recent published files</h2>");
    if files.is_empty() {
        html.push_str("<p>No archive files published.</p>");
    } else {
        html.push_str("<div class=\"scroll\"><table><thead><tr><th>File ID</th><th>Signal</th><th>Category</th><th>Records</th><th>Size</th><th>Latest reception</th></tr></thead><tbody>");
        for (id, signal, category, records, bytes, received) in files {
            let received = utc(connection, received.max(0) as u64).map_err(unavailable)?;
            write!(
                html, "<tr><td>{id}</td><td>{}</td><td>{}</td><td>{records}</td><td>{}</td><td>{received}</td></tr>",
                escape(&signal), escape(category.as_deref().unwrap_or("Legacy")), size(bytes)
            ).unwrap();
        }
        html.push_str("</tbody></table></div>");
    }
    html.push_str("</section>");
    Ok(())
}

fn utc(connection: &Connection, unix_ms: u64) -> rusqlite::Result<String> {
    connection
        .prepare_cached(
            "SELECT COALESCE(strftime('%Y-%m-%d %H:%M:%S UTC', ?1 / 1000, 'unixepoch'), '—')",
        )?
        .query_row([unix_ms], |row| row.get(0))
}

fn rule_name(rule: sqlite::NotificationRule) -> &'static str {
    match rule {
        sqlite::NotificationRule::New => "New error",
        sqlite::NotificationRule::Returning => "Returning error",
        sqlite::NotificationRule::SeverityEscalation => "Severity increase",
        sqlite::NotificationRule::Fatal => "Fatal error",
        sqlite::NotificationRule::CountBurst => "Error burst",
        sqlite::NotificationRule::FailureRate => "Action failure rate",
        sqlite::NotificationRule::ReleaseRegression => "Release regression",
        sqlite::NotificationRule::PerformanceThreshold => "Span duration threshold",
        sqlite::NotificationRule::MissingHeartbeat => "Missing heartbeat",
        sqlite::NotificationRule::StoragePressure => "Storage pressure",
        sqlite::NotificationRule::IngestionSecurityFailures => "Ingestion rejections",
    }
}

fn status_name(status: sqlite::NotificationStatus) -> &'static str {
    match status {
        sqlite::NotificationStatus::Pending => "Pending",
        sqlite::NotificationStatus::Retrying => "Awaiting delivery after attempt",
        sqlite::NotificationStatus::Sent => "Sent",
        sqlite::NotificationStatus::Failed => "Failed",
        sqlite::NotificationStatus::Grouped => "Grouped",
    }
}

fn escape(value: &str) -> String {
    let mut escaped = String::new();
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            _ => escaped.push(character),
        }
    }
    escaped
}

fn size(bytes: u64) -> String {
    const KIB: u64 = 1 << 10;
    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    for (unit, label) in [(GIB, "GiB"), (MIB, "MiB"), (KIB, "KiB")] {
        if bytes >= unit {
            return format!("{:.1} {label}", bytes as f64 / unit as f64);
        }
    }
    format!("{bytes} B")
}

fn unavailable<T>(_: T) -> StatusCode {
    StatusCode::SERVICE_UNAVAILABLE
}

#[cfg(test)]
mod tests {
    use super::*;
    use server_errors::{Fingerprint, Observation, Severity};

    #[test]
    fn published_counts_use_live_scoped_catalog_and_escape_dimension_names() {
        let mut connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(
            "CREATE TABLE ingestion_archive_files
                (id INTEGER, app_id TEXT, signal TEXT, row_count INTEGER, byte_size INTEGER,
                 retired_revision INTEGER, category TEXT, max_received_at INTEGER);
             INSERT INTO ingestion_archive_files VALUES
                (1, 'sample', 'logs', 2, 1024, NULL, 'diagnostics', 110),
                (2, 'sample', 'logs', 3, 2048, NULL, '<retained>', 120),
                (3, 'sample', 'logs', 100, 4000, 0, 'retired', 110),
                (4, 'other', 'traces', 100, 4000, NULL, 'outside', 110);
             CREATE TABLE ingestion_archive_app_revisions (app_id TEXT, revision INTEGER);
             INSERT INTO ingestion_archive_app_revisions VALUES ('sample', 2);
             CREATE TABLE ingestion_usage (singleton INTEGER, row_count INTEGER, byte_count INTEGER);
             INSERT INTO ingestion_usage VALUES (1, 7, 42);",
        ).unwrap();
        let tx = connection.transaction().unwrap();
        sqlite::install(&tx).unwrap();
        let group = Fingerprint::v1("sample", "test", "code", None).unwrap();
        let observation = Observation::new(group, 100, 110, Severity::Error).unwrap();
        sqlite::apply_observation_with_details(
            &tx,
            "sample",
            1,
            observation,
            Some(sqlite::ErrorDimensions {
                release: "1.2.3+test",
                platform: "linux",
            }),
            None,
        )
        .unwrap();
        tx.commit().unwrap();

        let mut application_page = String::new();
        applications(&connection, "sample", &mut application_page).unwrap();
        assert!(application_page.contains("<dt>Published records</dt><dd>5</dd>"));
        assert!(application_page.contains("1.2.3+test</td><td>linux</td><td>1"));
        assert!(!application_page.contains("traces"));
        let mut storage_page = String::new();
        storage(&connection, "sample", &mut storage_page).unwrap();
        assert!(storage_page.contains("Application catalog revision</dt><dd>2"));
        assert!(storage_page.contains("Journal records across all applications</dt><dd>7"));
        assert!(storage_page.contains("&lt;retained&gt;"));
        assert!(!storage_page.contains("<retained>"));
        assert!(!storage_page.contains("outside"));
        assert!(!storage_page.contains("retired"));
    }

    #[test]
    fn event_inspection_filters_metadata_without_returning_other_apps_or_raw_fields() {
        let connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(
            r#"CREATE TABLE ingestion_journal (
               sequence INTEGER PRIMARY KEY, app_id TEXT, signal TEXT,
               received_at_unix_ms INTEGER, payload TEXT, archive_file_id INTEGER);
               INSERT INTO ingestion_journal VALUES
               (1, 'sample', 'logs', 100, '{"category":"diagnostics","event_type":"safe<event","app_version":"1.0","message":"private payload"}', NULL),
               (2, 'other', 'logs', 100, '{"event_type":"foreign event"}', NULL),
               (3, 'sample', 'metrics', 100, '{"event_type":"metric.increment"}', NULL),
               (4, 'sample', 'logs', 100, '', 1);
               WITH RECURSIVE recent(sequence) AS (
                   VALUES (5) UNION ALL SELECT sequence + 1 FROM recent WHERE sequence < 2200
               )
               INSERT INTO ingestion_journal
               SELECT sequence, 'other', 'logs', 101, '{"event_type":"foreign event"}', NULL
               FROM recent;"#,
        ).unwrap();
        let mut html = String::new();
        recent_events(
            &connection,
            "sample",
            None,
            Some(EventSignal::Logs),
            &mut html,
        )
        .unwrap();
        assert!(html.contains("safe&lt;event"));
        assert!(html.contains("diagnostics"));
        assert!(!html.contains("private payload"));
        assert!(!html.contains("foreign event"));
        assert!(!html.contains("metric.increment"));
        assert!(EventSignal::parse(Some("")).unwrap().is_none());
    }

    #[test]
    fn alerts_are_paginated_and_scoped_to_the_selected_app() {
        let mut connection = Connection::open_in_memory().unwrap();
        let tx = connection.transaction().unwrap();
        sqlite::install(&tx).unwrap();
        for index in 1..=51 {
            let code = format!("issue-{index}");
            let group = Fingerprint::v1("sample", "test", &code, None).unwrap();
            let observation = Observation::new(group, 0, 1, Severity::Error).unwrap();
            sqlite::apply_observation(&tx, "sample", index, observation).unwrap();
        }
        let other = Fingerprint::v1("other", "test", "foreign", None).unwrap();
        let observation = Observation::new(other, 0, 1, Severity::Error).unwrap();
        sqlite::apply_observation(&tx, "other", 52, observation).unwrap();
        tx.commit().unwrap();

        let mut page = String::new();
        alerts(&connection, "sample", 0, &mut page).unwrap();
        assert_eq!(page.matches("<td>New error</td>").count(), 50);
        assert!(page.contains("after_id=50"));
        assert!(!page.contains(&format_fingerprint(other)));
        page.clear();
        alerts(&connection, "sample", 50, &mut page).unwrap();
        assert_eq!(page.matches("<td>New error</td>").count(), 1);
        assert!(!page.contains("after_id="));
        assert_eq!(
            scope(&["sample".into()], Some("other")),
            Err(StatusCode::NOT_FOUND)
        );
    }
}
