use crate::{
    admin_ui::{escape, page_start, security_headers, url_encode, Section, PAGE_END},
    credentials::CredentialManager,
    read_api::{format_fingerprint, parse_fingerprint},
    worker::unix_millis,
};
use axum::{
    extract::{Path as RoutePath, Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Redirect, Response},
    routing::get,
    Router,
};
use rusqlite::{Connection, OpenFlags};
use serde::Deserialize;
use serde_json::Value;
use server_admin::Admin;
use server_errors::Fingerprint;
use server_storage::{browse_retained, EventBrowse, EventPage, RetainedEvent};
use std::{
    fmt::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Semaphore;

const PAGE_SIZE: usize = 40;
const HOUR_MS: i64 = 3_600_000;

struct Events {
    admin: Admin,
    database: PathBuf,
    archive: PathBuf,
    credentials: CredentialManager,
    work: Arc<Semaphore>,
}

pub fn routes(
    admin: Admin,
    database: PathBuf,
    archive: PathBuf,
    credentials: CredentialManager,
) -> Router {
    Router::new()
        .route("/admin/events", get(list))
        .route("/admin/events/{sequence}", get(detail))
        .with_state(Arc::new(Events {
            admin,
            database,
            archive,
            credentials,
            work: Arc::new(Semaphore::new(2)),
        }))
        .layer(axum::middleware::map_response(security_headers))
}

#[derive(Default, Deserialize)]
struct Filters {
    app: Option<String>,
    range: Option<String>,
    signal: Option<String>,
    q: Option<String>,
    fingerprint: Option<String>,
    until: Option<i64>,
    before_ms: Option<i64>,
    before_id: Option<i64>,
}

#[derive(Deserialize)]
struct EventLocation {
    app: Option<String>,
    at: Option<i64>,
}

async fn list(
    State(context): State<Arc<Events>>,
    headers: HeaderMap,
    Query(filters): Query<Filters>,
) -> Result<Response, StatusCode> {
    if !authorized(&context, &headers).await? {
        return Ok(Redirect::to("/admin/login").into_response());
    }
    let ids = context
        .credentials
        .portal_app_ids(filters.app.as_deref())
        .map_err(unavailable)?;
    let Some(app) = select_app(&ids, filters.app.as_deref())? else {
        return Ok(Html(empty_page()).into_response());
    };
    let slot = context
        .work
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    let app = app.to_owned();
    let page = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        render_list(&context.database, &context.archive, &app, &ids, &filters)
    })
    .await
    .map_err(unavailable)??;
    Ok(Html(page).into_response())
}

fn render_list(
    database: &Path,
    archive: &Path,
    app: &str,
    app_ids: &[String],
    filters: &Filters,
) -> Result<String, StatusCode> {
    let range = filters.range.as_deref().unwrap_or("1h");
    let duration = match range {
        "15m" => HOUR_MS / 4,
        "1h" => HOUR_MS,
        "24h" => 24 * HOUR_MS,
        "7d" => 168 * HOUR_MS,
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    let signal = match filters.signal.as_deref().unwrap_or("logs") {
        "" => None,
        value @ ("logs" | "metrics" | "traces") => Some(value),
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    let search = filters.q.as_deref().unwrap_or_default().trim();
    if search.len() > 96
        || filters
            .before_ms
            .is_some_and(|time| time < 0 || filters.before_id.is_none())
        || filters.before_id.is_some_and(|id| id <= 0)
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let fingerprint = filters
        .fingerprint
        .as_deref()
        .map(parse_fingerprint)
        .transpose()?;
    let encoded = fingerprint.map(format_fingerprint);
    let now = unix_millis().ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let through = filters.until.unwrap_or(now);
    if !(0..=now).contains(&through) {
        return Err(StatusCode::BAD_REQUEST);
    }

    let search_key = search.to_ascii_lowercase();
    let from = (through - duration).max(0);
    let connection = open(database).map_err(unavailable)?;
    let page = browse_retained(
        &connection,
        archive,
        &EventBrowse {
            app_id: app,
            signal,
            from_ms: from,
            through_ms: through,
            before: filters.before_ms.zip(filters.before_id),
            before_sequence: filters.before_id.filter(|_| filters.before_ms.is_none()),
            exact_sequence: None,
            limit: PAGE_SIZE,
        },
        |record| matches_filters(app, record, &search_key, fingerprint),
    )
    .map_err(unavailable)?;

    let signal_value = signal.unwrap_or_default();
    let retained = [("range", range), ("signal", signal_value), ("q", search)];
    let mut html = page_start(
        "Logs & Events",
        Section::Events,
        Some(app),
        app_ids,
        &retained,
    );
    let safe_app = escape(app);
    let safe_search = escape(search);
    write!(
        html,
        "<form method=\"get\" action=\"/admin/events\" class=\"filters\" data-auto-filter>\
         <input type=\"hidden\" name=\"app\" value=\"{safe_app}\">",
    )
    .unwrap();
    if filters.until.is_some() {
        write!(
            html,
            "<input type=\"hidden\" name=\"until\" value=\"{through}\">"
        )
        .unwrap();
    }
    html.push_str("<label>Time range<select name=\"range\">");
    options(
        &mut html,
        range,
        [
            ("15m", "Last 15 minutes"),
            ("1h", "Last hour"),
            ("24h", "Last 24 hours"),
            ("7d", "Last 7 days"),
        ],
    );
    html.push_str("</select></label><label>Signal<select name=\"signal\">");
    options(
        &mut html,
        signal_value,
        [
            ("logs", "Logs"),
            ("metrics", "Metrics"),
            ("traces", "Traces"),
            ("", "All signals"),
        ],
    );
    write!(
        html,
        "</select></label><label>Event<input type=\"search\" name=\"q\" value=\"{safe_search}\" maxlength=\"96\" data-debounce placeholder=\"Code or event name\"></label>",
    )
    .unwrap();
    if let Some(fingerprint) = encoded.as_deref() {
        write!(
            html,
            "<input type=\"hidden\" name=\"fingerprint\" value=\"{fingerprint}\">"
        )
        .unwrap();
        let clear = list_url(app, range, signal_value, search, None);
        write!(html, "<a href=\"{clear}\">Clear error group</a>").unwrap();
    }
    html.push_str("<button class=\"fallback\" type=\"submit\">Apply filters</button></form>");
    if filters.until.is_some() {
        let through_text = utc(&connection, through)?;
        let latest = list_url(app, range, signal_value, search, encoded.as_deref());
        write!(
            html,
            "<p>Window ending {through_text}. <a href=\"{latest}\">Show latest</a></p>"
        )
        .unwrap();
    }
    if page.partial {
        html.push_str(
            "<p class=\"notice\" role=\"status\"><strong>Partial coverage</strong> \
             Some retained records could not be checked within this request. Narrow the time range or signal.</p>",
        );
    }
    if page.records.is_empty() {
        html.push_str(if page.partial {
            "<p>No matches in the records checked.</p>"
        } else {
            "<p>No events match these filters.</p>"
        });
    } else {
        render_table(&connection, &mut html, app, &page.records)?;
        if page.more && !page.partial {
            let last = &page.records[page.records.len() - 1];
            let older = list_url(app, range, signal_value, search, encoded.as_deref());
            write!(
                html,
                "<p><a href=\"{older}&amp;until={through}&amp;before_ms={}&amp;before_id={}\">Older events</a></p>",
                last.received_ms, last.sequence,
            ).unwrap();
        }
    }
    if page.partial && from > 0 {
        let older = list_url(app, range, signal_value, search, encoded.as_deref());
        let until = from - 1;
        write!(
            html,
            "<p><a href=\"{older}&amp;until={until}\">Browse the previous time window</a></p>",
        )
        .unwrap();
    }
    html.push_str(PAGE_END);
    Ok(html)
}

fn list_url(
    app: &str,
    range: &str,
    signal: &str,
    search: &str,
    fingerprint: Option<&str>,
) -> String {
    let mut url = format!(
        "/admin/events?app={}&amp;range={range}&amp;signal={signal}&amp;q={}",
        url_encode(app),
        url_encode(search),
    );
    if let Some(fingerprint) = fingerprint {
        write!(url, "&amp;fingerprint={fingerprint}").unwrap();
    }
    url
}

fn render_table(
    connection: &Connection,
    html: &mut String,
    app: &str,
    rows: &[RetainedEvent],
) -> Result<(), StatusCode> {
    html.push_str(
        "<div class=\"table-wrap\"><table><thead><tr><th>Event</th><th>Received</th>\
         <th>Severity</th><th class=\"mobile-hide\">Release</th><th class=\"mobile-hide\">Platform</th>\
         </tr></thead><tbody>",
    );
    let app = url_encode(app);
    for row in rows {
        let payload = serde_json::from_str::<Value>(&row.payload).map_err(unavailable)?;
        let label = escape(event_label(&payload).unwrap_or(&row.signal));
        let signal = escape(&row.signal);
        let received = utc(connection, row.received_ms)?;
        let (severity, color) = severity(&payload);
        let release = escape(payload["app_version"].as_str().unwrap_or("—"));
        let platform = escape(payload["platform"].as_str().unwrap_or("—"));
        write!(
            html,
            "<tr><td><a href=\"/admin/events/{}?app={app}&amp;at={}\">{label}</a> \
             <small>{signal}</small></td><td>{received}</td><td><span class=\"badge {color}\">{severity}</span></td>\
             <td class=\"mobile-hide\">{release}</td><td class=\"mobile-hide\">{platform}</td></tr>",
            row.sequence, row.received_ms,
        )
        .unwrap();
    }
    html.push_str("</tbody></table></div>");
    Ok(())
}

async fn detail(
    State(context): State<Arc<Events>>,
    headers: HeaderMap,
    RoutePath(sequence): RoutePath<i64>,
    Query(location): Query<EventLocation>,
) -> Result<Response, StatusCode> {
    if !authorized(&context, &headers).await? {
        return Ok(Redirect::to("/admin/login").into_response());
    }
    if sequence <= 0 || location.at.is_some_and(|time| time < 0) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let ids = context
        .credentials
        .portal_app_ids(location.app.as_deref())
        .map_err(unavailable)?;
    let app = select_app(&ids, location.app.as_deref())?
        .ok_or(StatusCode::NOT_FOUND)?
        .to_owned();
    let slot = context
        .work
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let connection = open(&context.database).map_err(unavailable)?;
        let result = browse_retained(
            &connection,
            &context.archive,
            &EventBrowse {
                app_id: &app,
                signal: None,
                from_ms: location.at.unwrap_or(0),
                through_ms: location.at.unwrap_or(i64::MAX),
                before: None,
                before_sequence: None,
                exact_sequence: Some(sequence),
                limit: 1,
            },
            |_| true,
        )
        .map_err(unavailable)?;
        let Some(record) = result.records.into_iter().next() else {
            let (status, message) = if result.partial {
                (StatusCode::SERVICE_UNAVAILABLE, "Some retained records could not be checked within this request.")
            } else {
                (StatusCode::NOT_FOUND, "This event is no longer available for the selected app.")
            };
            let mut html = page_start("Event unavailable", Section::Events, Some(&app), &ids, &[]);
            write!(html, "<p>{message}</p>{PAGE_END}").unwrap();
            return Ok((status, Html(html)).into_response());
        };
        let payload: Value = serde_json::from_str(&record.payload).map_err(unavailable)?;
        let title = event_label(&payload).unwrap_or("Event details");
        let (severity, color) = severity(&payload);
        let received = utc(&connection, record.received_ms)?;
        let signal = escape(&record.signal);
        let pretty = serde_json::to_string_pretty(&payload).map_err(unavailable)?;
        let mut html = page_start(title, Section::Events, Some(&app), &ids, &[]);
        write!(
            html,
            "<section><dl><div><dt>Received</dt><dd>{received}</dd></div>\
             <div><dt>Signal</dt><dd>{signal}</dd></div>\
             <div><dt>Severity</dt><dd><span class=\"badge {color}\">{severity}</span></dd></div></dl>\
             <h2>Normalized event</h2><pre>{}</pre></section>{PAGE_END}",
            escape(&pretty),
        )
        .unwrap();
        Ok(Html(html).into_response())
    })
    .await
    .map_err(unavailable)?
}

pub(crate) fn representative_event(
    database: &Path,
    archive: &Path,
    app: &str,
    fingerprint: Fingerprint,
    sequence: Option<i64>,
    through_ms: i64,
    require_stack: bool,
) -> Result<EventPage, StatusCode> {
    let connection = open(database).map_err(unavailable)?;
    browse_retained(
        &connection,
        archive,
        &EventBrowse {
            app_id: app,
            signal: Some("logs"),
            from_ms: sequence.map_or((through_ms - 168 * HOUR_MS).max(0), |_| through_ms),
            through_ms,
            before: None,
            before_sequence: None,
            exact_sequence: sequence,
            limit: 1,
        },
        |record| {
            matches_filters(app, record, "", Some(fingerprint))
                && (!require_stack || has_stack(record))
        },
    )
    .map_err(unavailable)
}

pub(crate) fn has_stack(event: &RetainedEvent) -> bool {
    serde_json::from_str::<Value>(&event.payload)
        .ok()
        .and_then(|payload| {
            payload["properties"]["stacktrace"]
                .as_str()
                .map(|stack| !stack.is_empty())
        })
        .unwrap_or(false)
}

fn matches_filters(
    app: &str,
    record: &RetainedEvent,
    search: &str,
    fingerprint: Option<Fingerprint>,
) -> bool {
    if search.is_empty() && fingerprint.is_none() {
        return true;
    }
    let Ok(payload) = serde_json::from_str::<Value>(&record.payload) else {
        return false;
    };
    if let Some(expected) = fingerprint {
        if record.signal != "logs" || event_fingerprint(app, &payload) != Some(expected) {
            return false;
        }
    }
    search.is_empty()
        || [
            event_label(&payload),
            payload["event_type"].as_str(),
            payload["properties"]["component"].as_str(),
        ]
        .into_iter()
        .flatten()
        .any(|value| value.to_ascii_lowercase().contains(search))
}

fn event_fingerprint(app: &str, payload: &Value) -> Option<Fingerprint> {
    if payload["event_type"].as_str()? != "error" {
        return None;
    }
    let properties = &payload["properties"];
    Fingerprint::v1(
        app,
        properties["component"]
            .as_str()
            .unwrap_or("telemetry.legacy"),
        properties["code"].as_str()?,
        properties["grouping_key"].as_str(),
    )
    .ok()
}

fn event_label(payload: &Value) -> Option<&str> {
    payload["properties"]["code"]
        .as_str()
        .or_else(|| payload["metric"]["name"].as_str())
        .or_else(|| payload["span"]["name"].as_str())
        .or_else(|| payload["event_type"].as_str())
}

fn severity(payload: &Value) -> (&'static str, &'static str) {
    match payload["severity_number"].as_u64() {
        Some(1..=4) => ("Trace", ""),
        Some(5..=8) => ("Debug", ""),
        Some(9..=12) => ("Info", ""),
        Some(13..=16) => ("Warning", "warning"),
        Some(17..=20) => ("Error", "critical"),
        Some(21..=23) => ("Critical", "critical"),
        Some(24) => ("Fatal", "critical"),
        _ => ("—", ""),
    }
}

fn options<const N: usize>(html: &mut String, selected: &str, options: [(&str, &str); N]) {
    for (value, label) in options {
        let marker = if selected == value { " selected" } else { "" };
        write!(html, "<option value=\"{value}\"{marker}>{label}</option>").unwrap();
    }
}

fn select_app<'a>(
    ids: &'a [String],
    requested: Option<&str>,
) -> Result<Option<&'a str>, StatusCode> {
    match requested {
        Some(id) => ids
            .iter()
            .find(|candidate| candidate.as_str() == id)
            .map(|candidate| Some(candidate.as_str()))
            .ok_or(StatusCode::NOT_FOUND),
        None => Ok(ids.first().map(String::as_str)),
    }
}

fn empty_page() -> String {
    let mut html = page_start("Logs & Events", Section::Events, None, &[], &[]);
    html.push_str("<p>Add an app to start receiving telemetry.</p>");
    html.push_str(PAGE_END);
    html
}

async fn authorized(context: &Events, headers: &HeaderMap) -> Result<bool, StatusCode> {
    context
        .admin
        .authenticate(headers)
        .await
        .map(|session| session.is_some())
        .map_err(unavailable)
}

fn open(path: &Path) -> rusqlite::Result<Connection> {
    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    connection.busy_timeout(Duration::from_secs(2))?;
    Ok(connection)
}

fn utc(connection: &Connection, unix_ms: i64) -> Result<String, StatusCode> {
    connection
        .prepare_cached(
            "SELECT COALESCE(strftime('%Y-%m-%d %H:%M:%f UTC', ?1 / 1000.0, 'unixepoch'), '—')",
        )
        .and_then(|mut statement| statement.query_row([unix_ms], |row| row.get(0)))
        .map_err(unavailable)
}

fn unavailable<T>(_: T) -> StatusCode {
    StatusCode::SERVICE_UNAVAILABLE
}

#[cfg(test)]
mod tests {
    use super::*;
    use server_storage::{Journal, JournalLimits, Record, Signal};
    use std::fs;

    #[test]
    fn list_filters_by_app_signal_and_event_and_escapes_the_row() {
        let root = std::env::temp_dir().join(format!("telemetry-events-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(root.clone());
        let database = root.join("journal.sqlite");
        let mut journal = Journal::open(
            &database,
            JournalLimits {
                max_rows: 10,
                max_bytes: 4096,
            },
        )
        .unwrap();
        for (app, signal, payload) in [
            (
                "a",
                Signal::Logs,
                r#"{"event_type":"error","severity_number":17,"properties":{"code":"import.<bad>","message":"hidden detail"}}"#,
            ),
            ("b", Signal::Logs, r#"{"event_type":"import.other-app"}"#),
            (
                "a",
                Signal::Metrics,
                r#"{"event_type":"import.other-signal"}"#,
            ),
            ("a", Signal::Logs, r#"{"event_type":"other-event"}"#),
        ] {
            journal
                .append(
                    app,
                    signal,
                    10,
                    &[Record {
                        payload,
                        delivery_key: None,
                    }],
                )
                .unwrap();
        }
        let rendered = render_list(
            &database,
            &root,
            "a",
            &["a".into(), "b".into()],
            &Filters {
                q: Some("IMPORT".into()),
                until: Some(20),
                ..Filters::default()
            },
        )
        .unwrap();
        assert!(rendered.contains("import.&lt;bad&gt;"));
        assert!(rendered.contains("/admin/events/1?app=a&amp;at=10"));
        assert!(rendered.contains("data-auto-filter"));
        assert!(!rendered.contains("hidden detail"));
        assert!(!rendered.contains("import.other-app"));
        assert!(!rendered.contains("import.other-signal"));
        assert!(!rendered.contains("other-event"));
    }

    #[test]
    fn fingerprint_filter_distinguishes_groups_sharing_an_error_code() {
        let expected =
            Fingerprint::v1("sample.app", "importer", "import.failed", Some("timeout")).unwrap();
        let event = |group| {
            RetainedEvent {
            sequence: 1,
            signal: "logs".into(),
            received_ms: 10,
            payload: serde_json::json!({
                "event_type": "error",
                "properties": { "code": "import.failed", "component": "importer", "grouping_key": group }
            }).to_string(),
        }
        };
        assert!(matches_filters(
            "sample.app",
            &event("timeout"),
            "import",
            Some(expected)
        ));
        assert!(!matches_filters(
            "sample.app",
            &event("other"),
            "import",
            Some(expected)
        ));
        assert!(!matches_filters(
            "wrong.app",
            &event("timeout"),
            "import",
            Some(expected)
        ));
    }
}
