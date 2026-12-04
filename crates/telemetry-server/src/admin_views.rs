use crate::admin_ui::{self, escape, page_start, url_encode, Section, PAGE_END};
use crate::credentials::CredentialManager;
use crate::read_api::format_fingerprint;
use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode, Uri},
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
struct AdminViews {
    admin: Admin,
    database: PathBuf,
    credentials: CredentialManager,
    work: Arc<Semaphore>,
}

pub fn routes(admin: Admin, database: PathBuf, credentials: CredentialManager) -> Router {
    Router::new()
        .route("/admin/alerts", get(show))
        .route("/admin/storage", get(show))
        .with_state(Arc::new(AdminViews {
            admin,
            database,
            credentials,
            work: Arc::new(Semaphore::new(4)),
        }))
        .layer(axum::middleware::map_response(admin_ui::security_headers))
}

#[derive(Deserialize)]
struct Page {
    app: Option<String>,
    #[serde(default)]
    after_id: i64,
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
    let (section, title) = if uri.path() == "/admin/alerts" {
        (Section::Alerts, "Alert delivery")
    } else {
        (Section::Storage, "Storage")
    };
    let app_ids = context
        .credentials
        .portal_app_ids(page.app.as_deref())
        .map_err(unavailable)?;
    let app = scope(&app_ids, page.app.as_deref())?.map(str::to_owned);
    if page.after_id < 0 {
        return Err(StatusCode::BAD_REQUEST);
    }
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
        let mut html = page_start(title, section, app.as_deref(), &app_ids, &[]);
        let result = match (section, app.as_deref()) {
            (Section::Alerts, Some(app)) => alerts(&snapshot, app, page.after_id, &mut html),
            (Section::Storage, Some(app)) => storage(&snapshot, app, &mut html),
            (_, None) => {
                html.push_str("<p class=\"empty\">Create an app to see its telemetry. <a href=\"/admin/applications\">Go to Apps</a></p>");
                Ok(())
            }
            _ => unreachable!(),
        };
        result?;
        html.push_str(PAGE_END);
        Ok::<_, StatusCode>(html)
    })
    .await
    .map_err(unavailable)??;
    Ok(Html(html).into_response())
}

fn scope<'a>(
    app_ids: &'a [String],
    requested: Option<&str>,
) -> Result<Option<&'a str>, StatusCode> {
    if let Some(id) = requested {
        return app_ids
            .iter()
            .find(|app| app.as_str() == id)
            .map(|app| Some(app.as_str()))
            .ok_or(StatusCode::NOT_FOUND);
    }
    Ok(app_ids.first().map(String::as_str))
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

pub(crate) fn application_summary(
    connection: &Connection,
    app: &str,
    html: &mut String,
) -> Result<(), StatusCode> {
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

    html.push_str("<div class=\"scroll\"><table><thead><tr><th class=\"mobile-hide\">Receipt</th><th>Rule</th><th>Status</th><th class=\"mobile-hide\">Grouped</th><th class=\"mobile-hide\">Attempts</th><th>Observed</th><th class=\"mobile-hide\">Completed</th></tr></thead><tbody>");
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
        let fingerprint = format_fingerprint(receipt.fingerprint);
        let has_report = connection
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM error_groups WHERE app_id = ?1 AND fingerprint = ?2)",
            )
            .and_then(|mut query| {
                query.query_row(params![app, receipt.fingerprint.as_bytes()], |row| {
                    row.get::<_, bool>(0)
                })
            })
            .map_err(unavailable)?;
        let rule = rule_name(receipt.rule);
        let rule = if has_report {
            format!(
                "<a href=\"/admin/errors/{fingerprint}?app={}\">{rule}</a>",
                url_encode(app)
            )
        } else {
            rule.to_owned()
        };
        write!(
            html,
            "<tr><td class=\"mobile-hide\">{}</td><td>{rule}</td><td><span class=\"badge {}\">{}</span></td><td class=\"mobile-hide\">{grouped}</td><td class=\"num mobile-hide\">{}</td><td>{time}</td><td class=\"mobile-hide\">{}</td></tr>",
            receipt.id, status_class(receipt.status), status_name(receipt.status), receipt.attempts,
            terminal.as_deref().unwrap_or("—"),
        ).unwrap();
    }
    html.push_str("</tbody></table></div>");
    if receipts.len() > ALERT_PAGE_SIZE {
        let cursor = receipts[ALERT_PAGE_SIZE - 1].id;
        write!(
            html,
            "<p><a href=\"/admin/alerts?app={}&amp;after_id={cursor}\">Next page</a></p>",
            url_encode(app)
        )
        .unwrap();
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

fn status_class(status: sqlite::NotificationStatus) -> &'static str {
    match status {
        sqlite::NotificationStatus::Failed => "critical",
        sqlite::NotificationStatus::Pending | sqlite::NotificationStatus::Retrying => "warning",
        sqlite::NotificationStatus::Sent => "success",
        sqlite::NotificationStatus::Grouped => "",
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
        application_summary(&connection, "sample", &mut application_page).unwrap();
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
        assert_eq!(page.matches(">New error</a>").count(), 50);
        assert!(page.contains("after_id=50"));
        assert!(!page.contains(&format_fingerprint(other)));
        page.clear();
        alerts(&connection, "sample", 50, &mut page).unwrap();
        assert_eq!(page.matches(">New error</a>").count(), 1);
        assert!(!page.contains("after_id="));
        assert_eq!(
            scope(&["sample".into()], Some("other")),
            Err(StatusCode::NOT_FOUND)
        );
    }
}
