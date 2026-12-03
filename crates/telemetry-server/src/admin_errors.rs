use crate::{
    credentials::CredentialManager,
    read_api::{format_fingerprint, parse_fingerprint},
    worker::open_operational,
};
use axum::{
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
    Form, Router,
};
use rusqlite::TransactionBehavior;
use serde::Deserialize;
use server_admin::Admin;
use server_errors::{sqlite, Action};
use std::fmt::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Semaphore;

const PAGE_SIZE: usize = 50;

struct AdminErrors {
    admin: Admin,
    database: PathBuf,
    credentials: CredentialManager,
    work: Arc<Semaphore>,
}

pub fn routes(admin: Admin, database: PathBuf, credentials: CredentialManager) -> Router {
    Router::new()
        .route("/admin/errors", get(list))
        .route("/admin/errors/{fingerprint}/state", post(change))
        .with_state(Arc::new(AdminErrors {
            admin,
            database,
            credentials,
            work: Arc::new(Semaphore::new(4)),
        }))
        .layer(DefaultBodyLimit::max(2048))
        .layer(axum::middleware::map_response(|mut response: Response| async move {
            response.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            response.headers_mut().insert(
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static("default-src 'none'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'"),
            );
            response.headers_mut().insert(
                header::REFERRER_POLICY,
                HeaderValue::from_static("no-referrer"),
            );
            response
        }))
}

#[derive(Deserialize)]
struct Page {
    app: Option<String>,
    after: Option<String>,
}

async fn list(
    State(context): State<Arc<AdminErrors>>,
    headers: HeaderMap,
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
    let slot = context
        .work
        .clone()
        .try_acquire_owned()
        .map_err(unavailable)?;
    let after = page.after.as_deref().map(parse_fingerprint).transpose()?;
    let app_ids = context.credentials.app_ids().map_err(unavailable)?;
    let app_id = scoped_app(&app_ids, page.app.as_deref())?.to_owned();
    let scope = app_id.clone();
    let records = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let connection = open_operational(&context.database).map_err(unavailable)?;
        sqlite::list_summaries(&connection, &scope, after, PAGE_SIZE + 1).map_err(unavailable)
    })
    .await
    .map_err(unavailable)??;

    let mut html = String::from(
        "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><title>Error inbox</title>\
         <main><nav><a href=\"/admin\">Administration</a></nav><h1>Error inbox</h1>",
    );
    if app_ids.len() > 1 {
        html.push_str("<form method=\"get\"><label>Application <select name=\"app\">");
        for candidate in &app_ids {
            let selected = if candidate == &app_id {
                " selected"
            } else {
                ""
            };
            write!(
                html,
                "<option value=\"{candidate}\"{selected}>{candidate}</option>"
            )
            .expect("writing to a String cannot fail");
        }
        html.push_str("</select></label><button type=\"submit\">View</button></form>");
    }
    if records.is_empty() {
        html.push_str("<p>No error groups.</p>");
    } else {
        html.push_str("<table><thead><tr><th>Fingerprint</th><th>Status</th><th>Occurrences</th><th>Severity</th><th>Action</th></tr></thead><tbody>");
        let csrf = session.csrf_token();
        for record in records.iter().take(PAGE_SIZE) {
            let fingerprint = format_fingerprint(record.fingerprint);
            write!(
                html,
                "<tr><td><code>{fingerprint}</code></td><td>{:?}</td><td>{}</td><td>{:?}</td>\
                <td><form method=\"post\" action=\"/admin/errors/{fingerprint}/state\">\
                <input type=\"hidden\" name=\"csrf\" value=\"{csrf}\">\
                <input type=\"hidden\" name=\"app\" value=\"{app_id}\">\
                <select name=\"action\" aria-label=\"Change error state\">\
                <option value=\"acknowledge\">Acknowledge</option>\
                <option value=\"investigate\">Investigate</option>\
                <option value=\"resolve\">Resolve</option>\
                <option value=\"ignore\">Ignore</option></select>\
                <button type=\"submit\">Update</button></form></td></tr>",
                record.status, record.count, record.highest_severity
            )
            .expect("writing to a String cannot fail");
        }
        html.push_str("</tbody></table>");
        if records.len() > PAGE_SIZE {
            let next = format_fingerprint(records[PAGE_SIZE - 1].fingerprint);
            write!(
                html,
                "<p><a href=\"/admin/errors?app={app_id}&amp;after={next}\">Next page</a></p>"
            )
            .expect("writing to a String cannot fail");
        }
    }
    html.push_str("</main></html>");
    Ok(Html(html).into_response())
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
    let app_ids = context.credentials.app_ids().map_err(unavailable)?;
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
        Ok(Redirect::to(&format!("/admin/errors?app={app_id}")))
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
