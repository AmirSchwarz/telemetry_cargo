use crate::{
    admin_events::{has_stack, representative_event},
    admin_ui::{self, escape, page_start, url_encode, Section, PAGE_END},
    credentials::CredentialManager,
    read_api::{format_fingerprint, parse_fingerprint},
    worker::{open_operational, unix_millis},
};
use axum::{
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
    Form, Router,
};
use rusqlite::{Connection, TransactionBehavior};
use serde::Deserialize;
use server_admin::Admin;
use server_errors::{
    sqlite::{
        self, ErrorDimensionCount, ErrorReport, ReportCursor, ReportFilter, ReportStatus, HOUR_MS,
        REPORT_WINDOW_MS,
    },
    Action, Severity, Status,
};
use std::fmt::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;

const PAGE_SIZE: usize = 50;
const STATUSES: [(&str, &str, Status); 6] = [
    ("new", "New", Status::New),
    ("acknowledged", "Acknowledged", Status::Acknowledged),
    ("investigating", "Investigating", Status::Investigating),
    ("returning", "Returning", Status::Returning),
    ("resolved", "Resolved", Status::Resolved),
    ("ignored", "Ignored", Status::Ignored),
];
const SEVERITIES: [(&str, &str, Severity); 3] = [
    ("error", "Error", Severity::Error),
    ("critical", "Critical", Severity::Critical),
    ("fatal", "Fatal", Severity::Fatal),
];

struct AdminErrors {
    admin: Admin,
    database: PathBuf,
    archive_directory: PathBuf,
    credentials: CredentialManager,
    work: Arc<Semaphore>,
}

pub fn routes(
    admin: Admin,
    database: PathBuf,
    archive_directory: PathBuf,
    credentials: CredentialManager,
) -> Router {
    Router::new()
        .route("/admin/errors", get(list))
        .route("/admin/errors/{fingerprint}", get(report))
        .route("/admin/errors/{fingerprint}/state", post(change))
        .with_state(Arc::new(AdminErrors {
            admin,
            database,
            archive_directory,
            credentials,
            work: Arc::new(Semaphore::new(4)),
        }))
        .layer(DefaultBodyLimit::max(2048))
        .layer(axum::middleware::map_response(admin_ui::security_headers))
}

#[derive(Deserialize)]
struct Page {
    app: Option<String>,
    after: Option<String>,
    status: Option<String>,
    severity: Option<String>,
    q: Option<String>,
    sort: Option<String>,
}

impl Page {
    fn filters(&self) -> [(&str, &str); 4] {
        [
            ("status", self.status.as_deref().unwrap_or("active")),
            ("severity", self.severity.as_deref().unwrap_or("")),
            ("q", self.q.as_deref().unwrap_or("").trim()),
            ("sort", self.sort.as_deref().unwrap_or("seen")),
        ]
    }

    fn filter(&self, window_end: u64) -> Result<ReportFilter<'_>, StatusCode> {
        let [(_, status), (_, severity), (_, search), (_, sort)] = self.filters();
        let status = match status {
            "active" => ReportStatus::Active,
            "all" => ReportStatus::All,
            other => STATUSES
                .iter()
                .find(|(value, _, _)| *value == other)
                .map(|(_, _, status)| ReportStatus::Exact(*status))
                .ok_or(StatusCode::BAD_REQUEST)?,
        };
        let severity = if severity.is_empty() {
            None
        } else {
            Some(
                SEVERITIES
                    .iter()
                    .find(|(value, _, _)| *value == severity)
                    .map(|(_, _, severity)| *severity)
                    .ok_or(StatusCode::BAD_REQUEST)?,
            )
        };
        if search.chars().count() > 96 {
            return Err(StatusCode::BAD_REQUEST);
        }
        let sort_by_recent = match sort {
            "seen" => false,
            "recent" => true,
            _ => return Err(StatusCode::BAD_REQUEST),
        };
        Ok(ReportFilter {
            status,
            severity,
            search,
            sort_by_recent,
            window_end,
            after: self.after.as_deref().map(parse_cursor).transpose()?,
        })
    }

    fn query(&self, app: &str) -> String {
        let mut query = format!("?app={}", url_encode(app));
        for (key, value) in self.filters() {
            write!(query, "&amp;{key}={}", url_encode(value)).unwrap();
        }
        query
    }
}

fn parse_cursor(cursor: &str) -> Result<ReportCursor, StatusCode> {
    let bad = StatusCode::BAD_REQUEST;
    let (received, rest) = cursor.split_once('.').ok_or(bad)?;
    let (count, fingerprint) = rest.split_once('.').ok_or(bad)?;
    let bounded = |value: &str| {
        value
            .parse::<i64>()
            .ok()
            .and_then(|value| u64::try_from(value).ok())
            .ok_or(bad)
    };
    Ok(ReportCursor {
        last_received: bounded(received)?,
        recent_count: if count == "-" {
            None
        } else {
            Some(bounded(count)?)
        },
        fingerprint: parse_fingerprint(fingerprint)?,
    })
}

fn receiving_now() -> Result<u64, StatusCode> {
    unix_millis()
        .map(|milliseconds| milliseconds as u64)
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

fn window_end(now: u64) -> u64 {
    (now / HOUR_MS + 1) * HOUR_MS
}

async fn list(
    State(context): State<Arc<AdminErrors>>,
    headers: HeaderMap,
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
    let app_ids = context
        .credentials
        .portal_app_ids(page.app.as_deref())
        .map_err(unavailable)?;
    if app_ids.is_empty() && page.app.is_none() {
        let mut html = page_start("Errors", Section::Errors, None, &[], &[]);
        html.push_str(
            "<p>No applications are registered. <a href=\"/admin/applications\">Open Apps</a></p>",
        );
        html.push_str(PAGE_END);
        return Ok(Html(html).into_response());
    }
    let app = scoped_app(&app_ids, page.app.as_deref())?.to_owned();
    let slot = context
        .work
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let now = receiving_now()?;
        let filter = page.filter(window_end(now))?;
        let connection = open_operational(&context.database).map_err(unavailable)?;
        let records = sqlite::list_error_reports(&connection, &app, &filter, PAGE_SIZE + 1)
            .map_err(unavailable)?;
        let mut html = page_start(
            "Errors",
            Section::Errors,
            Some(&app),
            &app_ids,
            &page.filters(),
        );
        inbox_filters(&mut html, &app, &page);
        render_window(&mut html, &connection, now)?;
        render_inbox(&mut html, &connection, &page, &app, &records, now)?;
        html.push_str(PAGE_END);
        Ok(Html(html).into_response())
    })
    .await
    .map_err(unavailable)?
}

fn inbox_filters(html: &mut String, app: &str, page: &Page) {
    let [(_, status), (_, severity), (_, search), (_, sort)] = page.filters();
    write!(
        html,
        "<form method=\"get\" action=\"/admin/errors\" class=\"filters\" data-auto-filter>\
         <input type=\"hidden\" name=\"app\" value=\"{}\">\
         <label>Search <input type=\"search\" name=\"q\" value=\"{}\" maxlength=\"96\" placeholder=\"Error code or component\" data-debounce></label>\
         <label>Status <select name=\"status\">",
        escape(app),
        escape(search)
    )
    .unwrap();
    option(html, status, "active", "Active issues");
    option(html, status, "all", "All statuses");
    for (value, label, _) in STATUSES {
        option(html, status, value, label);
    }
    html.push_str("</select></label><label>Severity <select name=\"severity\">");
    option(html, severity, "", "All severities");
    for (value, label, _) in SEVERITIES {
        option(html, severity, value, label);
    }
    html.push_str("</select></label><label>Sort <select name=\"sort\">");
    option(html, sort, "seen", "Recently seen");
    option(html, sort, "recent", "Most recent occurrences");
    html.push_str(
        "</select></label><button class=\"fallback\" type=\"submit\">Apply filters</button></form>",
    );
}

fn option(html: &mut String, current: &str, value: &str, label: &str) {
    let selected = if current == value { " selected" } else { "" };
    write!(html, "<option value=\"{value}\"{selected}>{label}</option>").unwrap();
}

fn render_window(html: &mut String, connection: &Connection, now: u64) -> Result<(), StatusCode> {
    let start = utc(connection, window_end(now).saturating_sub(REPORT_WINDOW_MS))?;
    let through = utc(connection, now)?;
    write!(
        html,
        "<p class=\"muted\">Recent counts cover this UTC hour and the previous 23 &middot; {start} to {through}.</p>"
    )
    .unwrap();
    Ok(())
}

fn render_inbox(
    html: &mut String,
    connection: &Connection,
    page: &Page,
    app: &str,
    records: &[ErrorReport],
    now: u64,
) -> Result<(), StatusCode> {
    if records.is_empty() {
        html.push_str("<p>No errors match the selected filters.</p>");
        return Ok(());
    }
    html.push_str("<div class=\"table-wrap\"><table><thead><tr><th>Error</th><th>Severity</th><th>Status</th><th class=\"number\">Recent received</th><th class=\"number mobile-hide\">Recorded total</th><th>Last seen</th></tr></thead><tbody>");
    let query = page.query(app);
    for record in records.iter().take(PAGE_SIZE) {
        let summary = &record.summary;
        let fingerprint = format_fingerprint(summary.fingerprint);
        let severity = severity_label(summary.highest_severity);
        let (status, status_class) = status_display(summary.status);
        let seen = utc(connection, summary.last_received_at_unix_ms)?;
        let age = relative_age(now.saturating_sub(summary.last_received_at_unix_ms));
        write!(
            html,
            "<tr><td><a href=\"/admin/errors/{fingerprint}{query}\"><strong>{}</strong></a>{}</td>\
             <td><span class=\"badge {}\">{severity}</span></td><td><span class=\"badge {status_class}\">{status}</span></td>\
             <td class=\"number\">{}</td><td class=\"number mobile-hide\">{}</td><td><time title=\"{seen}\">{age}</time></td></tr>",
            escape(&error_title(record.code.as_deref())),
            error_byline(record.code.as_deref(), record.component.as_deref()),
            severity_class(summary.highest_severity),
            count_display(record.recent_count),
            summary.count
        )
        .unwrap();
    }
    html.push_str("</tbody></table></div>");
    if records.len() > PAGE_SIZE {
        let record = &records[PAGE_SIZE - 1];
        let fingerprint = format_fingerprint(record.summary.fingerprint);
        let count = record
            .recent_count
            .map_or_else(|| "-".to_owned(), |value| value.to_string());
        write!(
            html,
            "<p><a href=\"/admin/errors{query}&amp;after={}.{count}.{fingerprint}\">Next page</a></p>",
            record.summary.last_received_at_unix_ms,
        )
        .unwrap();
    }
    Ok(())
}

async fn report(
    State(context): State<Arc<AdminErrors>>,
    headers: HeaderMap,
    Path(fingerprint): Path<String>,
    Query(page): Query<Page>,
) -> Result<Response, StatusCode> {
    let Some(session) = context
        .admin
        .authenticate(&headers)
        .await
        .map_err(unavailable)?
    else {
        return Ok(Redirect::to("/admin/login").into_response());
    };
    let fingerprint = parse_fingerprint(&fingerprint)?;
    let app_ids = context
        .credentials
        .portal_app_ids(page.app.as_deref())
        .map_err(unavailable)?;
    let app = scoped_app(&app_ids, page.app.as_deref())?.to_owned();
    let slot = context
        .work
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let now = receiving_now()?;
        let connection = open_operational(&context.database).map_err(unavailable)?;
        let snapshot = connection.unchecked_transaction().map_err(unavailable)?;
        let record = sqlite::error_report(&snapshot, &app, fingerprint, window_end(now))
            .map_err(unavailable)?
            .ok_or(StatusCode::NOT_FOUND)?;
        let dimensions = sqlite::list_dimensions(&snapshot, &app, fingerprint).map_err(unavailable)?;
        snapshot.commit().map_err(unavailable)?;
        let last_received = record.summary.last_received_at_unix_ms as i64;
        let sample = representative_event(
            &context.database,
            &context.archive_directory,
            &app,
            fingerprint,
            record.sample_sequence,
            record.sample_received.unwrap_or(last_received),
            false,
        );
        let sample = if sample
            .as_ref()
            .ok()
            .and_then(|page| page.records.first())
            .is_some_and(has_stack)
        {
            sample
        } else {
            representative_event(
                &context.database,
                &context.archive_directory,
                &app,
                fingerprint,
                None,
                last_received,
                true,
            )
            .ok()
            .filter(|page| !page.records.is_empty())
            .map_or(sample, Ok)
        };
        let event = sample.as_ref().ok().and_then(|page| page.records.first());
        let sample_json = event
            .and_then(|event| serde_json::from_str::<serde_json::Value>(&event.payload).ok());
        let properties = sample_json.as_ref().and_then(|payload| payload.get("properties"));
        let field = |key| properties.and_then(|properties| properties.get(key)).and_then(|value| value.as_str());
        let code = record.code.as_deref().or_else(|| field("code"));
        let component = record.component.as_deref().or_else(|| field("component"));
        let title = error_title(code);
        let mut html = page_start(&title, Section::Errors, Some(&app), &app_ids, &page.filters());
        write!(html, "<p><a href=\"/admin/errors{}\">Back to errors</a></p>", page.query(&app)).unwrap();
        html.push_str(&error_byline(code, component));
        report_overview(&mut html, &connection, &record, &app, &session.csrf_token())?;
        render_window(&mut html, &connection, now)?;
        render_dimensions(&mut html, dimensions, record.summary.count);
        let encoded = format_fingerprint(fingerprint);
        let app_url = url_encode(&app);
        write!(
            html,
            "<section><h2>Representative event</h2><p><a href=\"/admin/events?app={app_url}&amp;signal=logs&amp;range=7d&amp;until={last_received}&amp;fingerprint={encoded}\">Browse matching events</a></p>",
        )
        .unwrap();
        match (event, sample_json) {
            (Some(event), Some(mut payload)) => {
                let stack = payload["properties"]
                    .as_object_mut()
                    .and_then(|properties| properties.remove("stacktrace"));
                write!(
                    html,
                    "<p><a href=\"/admin/events/{}?app={app_url}&amp;at={}\">Open event</a></p>",
                    event.sequence,
                    event.received_ms,
                )
                .unwrap();
                if let Some(stack) = stack.as_ref().and_then(serde_json::Value::as_str) {
                    let received = utc(&connection, event.received_ms as u64)?;
                    let release = payload["app_version"].as_str().unwrap_or("Unknown release");
                    let platform = payload["platform"].as_str().unwrap_or("Unknown platform");
                    write!(
                        html,
                        "<h3>Stack trace</h3><p class=\"muted\">{} · {} · Received {received}</p>\
                         <pre id=\"error-stack\">{}</pre>\
                         <button type=\"button\" data-copy=\"error-stack\" hidden>Copy stack trace</button>",
                        escape(release),
                        escape(platform),
                        escape(stack),
                    )
                    .unwrap();
                }
                let payload = serde_json::to_string_pretty(&payload).map_err(unavailable)?;
                write!(
                    html,
                    "<details><summary>Normalized event fields</summary><pre>{}</pre></details>",
                    escape(&payload)
                )
                .unwrap();
            }
            _ if sample.is_err() => html.push_str("<p>The representative event could not be loaded.</p>"),
            _ if sample.as_ref().is_ok_and(|page| page.partial) => html.push_str(
                "<p>Search coverage was partial. No representative event was found in the records checked.</p>",
            ),
            _ => html.push_str("<p>No representative event was found within the retained search range.</p>"),
        }
        write!(
            html,
            "</section><details><summary>Technical details</summary><p>Fingerprint <code id=\"error-fingerprint\">{encoded}</code> \
             <button type=\"button\" data-copy=\"error-fingerprint\" hidden>Copy fingerprint</button></p></details>"
        )
        .unwrap();
        html.push_str(PAGE_END);
        Ok(Html(html).into_response())
    })
    .await
    .map_err(unavailable)?
}

fn report_overview(
    html: &mut String,
    connection: &Connection,
    record: &ErrorReport,
    app: &str,
    csrf: &str,
) -> Result<(), StatusCode> {
    let summary = &record.summary;
    let (status, status_class) = status_display(summary.status);
    let severity = severity_label(summary.highest_severity);
    let severity_class = severity_class(summary.highest_severity);
    let fingerprint = format_fingerprint(summary.fingerprint);
    let received = utc(connection, summary.last_received_at_unix_ms)?;
    let first = utc(connection, summary.first_occurred_at_unix_ms)?;
    let last = utc(connection, summary.last_occurred_at_unix_ms)?;
    write!(
        html,
        "<section><h2>Overview</h2><p><span class=\"badge {severity_class}\">{severity}</span> <span class=\"badge {status_class}\">{status}</span></p>\
         <form method=\"post\" action=\"/admin/errors/{fingerprint}/state\" class=\"filters\">\
         <input type=\"hidden\" name=\"csrf\" value=\"{}\"><input type=\"hidden\" name=\"app\" value=\"{}\">\
         <label>Triage action <select name=\"action\"><option value=\"acknowledge\">Acknowledge</option>\
         <option value=\"investigate\">Investigate</option><option value=\"resolve\">Resolve</option>\
         <option value=\"ignore\">Ignore</option></select></label><button type=\"submit\">Update status</button></form>\
         <dl><div><dt>Recent received</dt><dd>{}</dd></div><div><dt>Recorded total</dt><dd>{}</dd></div>\
         <div><dt>First occurred</dt><dd>{first}</dd></div><div><dt>Last occurred</dt><dd>{last}</dd></div>\
         <div><dt>Last received</dt><dd>{received}</dd></div></dl></section>",
        escape(csrf),
        escape(app),
        count_display(record.recent_count),
        summary.count
    )
    .unwrap();
    Ok(())
}

fn render_dimensions(html: &mut String, dimensions: Vec<ErrorDimensionCount>, total: u64) {
    html.push_str("<section><h2>Releases and platforms</h2>");
    if dimensions.is_empty() {
        html.push_str("<p>No release and platform counts are available.</p></section>");
        return;
    }
    let recorded: u64 = dimensions
        .iter()
        .map(|dimension| dimension.occurrences)
        .sum();
    if recorded < total {
        write!(html, "<p class=\"muted\">Release and platform are available for {recorded} of {total} recorded occurrences.</p>").unwrap();
    }
    html.push_str("<div class=\"table-wrap\"><table><thead><tr><th>Release</th><th>Platform</th><th class=\"number\">Occurrences</th></tr></thead><tbody>");
    for dimension in dimensions {
        write!(
            html,
            "<tr><td>{}</td><td>{}</td><td class=\"number\">{}</td></tr>",
            escape(&dimension.release),
            escape(&dimension.platform),
            dimension.occurrences
        )
        .unwrap();
    }
    html.push_str("</tbody></table></div></section>");
}

fn relative_age(age_ms: u64) -> String {
    let minutes = age_ms / 60_000;
    match minutes {
        0 => "Just now".to_owned(),
        1..=59 => format!("{minutes}m ago"),
        60..=1439 => format!("{}h ago", minutes / 60),
        _ => format!("{}d ago", minutes / 1440),
    }
}

fn count_display(value: Option<u64>) -> String {
    value.map_or_else(|| "Unavailable".to_owned(), |value| value.to_string())
}

fn error_title(code: Option<&str>) -> String {
    let Some(code) = code else {
        return "Error details unavailable".to_owned();
    };
    let mut title = code
        .split(['.', '_', '-'])
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if let Some(first) = title.get_mut(..1) {
        first.make_ascii_uppercase();
    }
    if title.is_empty() {
        return code.to_owned();
    }
    title
}

fn error_byline(code: Option<&str>, component: Option<&str>) -> String {
    let Some(code) = code else {
        return String::new();
    };
    let mut byline = format!("<div class=\"muted\"><code>{}</code>", escape(code));
    if let Some(component) = component.filter(|component| *component != "telemetry.legacy") {
        write!(byline, " &middot; {}", escape(component)).unwrap();
    }
    byline.push_str("</div>");
    byline
}

fn severity_label(severity: Severity) -> &'static str {
    match severity {
        Severity::Trace => "Trace",
        Severity::Debug => "Debug",
        Severity::Info => "Info",
        Severity::Warn => "Warning",
        Severity::Error => "Error",
        Severity::Critical => "Critical",
        Severity::Fatal => "Fatal",
    }
}

fn severity_class(severity: Severity) -> &'static str {
    match severity {
        Severity::Critical | Severity::Fatal => "critical",
        Severity::Warn | Severity::Error => "warning",
        _ => "",
    }
}

fn status_display(status: Status) -> (&'static str, &'static str) {
    let label = STATUSES
        .iter()
        .find(|(_, _, candidate)| *candidate == status)
        .map_or("", |(_, label, _)| label);
    let class = match status {
        Status::Resolved => "success",
        Status::Returning => "warning",
        _ => "",
    };
    (label, class)
}

fn utc(connection: &Connection, unix_ms: u64) -> Result<String, StatusCode> {
    connection
        .query_row(
            "SELECT strftime('%Y-%m-%d %H:%M:%S UTC', ?1 / 1000, 'unixepoch')",
            [unix_ms],
            |row| row.get::<_, Option<String>>(0),
        )
        .map(|value| value.unwrap_or_else(|| "Unavailable".to_owned()))
        .map_err(unavailable)
}

#[derive(Deserialize)]
struct ChangeForm {
    app: Option<String>,
    csrf: String,
    action: String,
}

async fn change(
    State(context): State<Arc<AdminErrors>>,
    headers: HeaderMap,
    Path(fingerprint): Path<String>,
    Form(form): Form<ChangeForm>,
) -> Result<Redirect, StatusCode> {
    let Some(session) = context
        .admin
        .authenticate(&headers)
        .await
        .map_err(unavailable)?
    else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    if !session.verify_csrf(&form.csrf) {
        return Err(StatusCode::FORBIDDEN);
    }
    let fingerprint = parse_fingerprint(&fingerprint)?;
    let app_ids = context
        .credentials
        .portal_app_ids(form.app.as_deref())
        .map_err(unavailable)?;
    let app_id = scoped_app(&app_ids, form.app.as_deref())?.to_owned();
    let action = match form.action.as_str() {
        "acknowledge" => Action::Acknowledge,
        "investigate" => Action::Investigate,
        "resolve" => Action::Resolve,
        "ignore" => Action::Ignore,
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    let slot = context
        .work
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let mut connection = open_operational(&context.database).map_err(unavailable)?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(unavailable)?;
        if !session
            .valid_in(&transaction, now.as_secs())
            .map_err(unavailable)?
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
        let updated = sqlite::apply_action(
            &transaction,
            &app_id,
            fingerprint,
            action,
            now.as_millis() as u64,
        )
        .map_err(unavailable)?;
        if updated.is_none() {
            return Err(StatusCode::NOT_FOUND);
        }
        transaction.commit().map_err(unavailable)?;
        Ok(Redirect::to(&format!(
            "/admin/errors/{}?app={}",
            format_fingerprint(fingerprint),
            url_encode(&app_id)
        )))
    })
    .await
    .map_err(unavailable)?
}

fn scoped_app<'a>(app_ids: &'a [String], requested: Option<&str>) -> Result<&'a str, StatusCode> {
    match requested {
        Some(id) => app_ids.iter().find(|app| app.as_str() == id),
        None => app_ids.first(),
    }
    .map(String::as_str)
    .ok_or(StatusCode::NOT_FOUND)
}

fn unavailable<T>(_: T) -> StatusCode {
    StatusCode::SERVICE_UNAVAILABLE
}
