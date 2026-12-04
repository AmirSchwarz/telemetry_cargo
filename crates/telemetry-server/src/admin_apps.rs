use crate::{
    admin_ui::{escape, page_start, security_headers, url_encode, Section, PAGE_END},
    admin_views::application_summary,
    apps::ManagedAppConfig,
    credentials::{AppInfo, CredentialError, CredentialManager, CredentialRole},
    token_admin::{status_for, token_receipt},
    worker::open_operational,
};
use axum::{
    extract::{DefaultBodyLimit, Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
    Form, Router,
};
use rusqlite::Connection;
use serde::Deserialize;
use server_admin::{Admin, Session};
use std::fmt::Write;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const PAGE_SIZE: usize = 25;
const APP_DIRECTORY: &str = "/admin/applications";

struct Apps {
    admin: Admin,
    database: PathBuf,
    credentials: CredentialManager,
    slots: Arc<Semaphore>,
}

impl Apps {
    fn slot(&self) -> Result<OwnedSemaphorePermit, StatusCode> {
        self.slots.clone().try_acquire_owned().map_err(unavailable)
    }

    async fn session(&self, headers: &HeaderMap) -> Result<Option<Session>, StatusCode> {
        self.admin.authenticate(headers).await.map_err(unavailable)
    }
}

pub fn routes(admin: Admin, database: PathBuf, credentials: CredentialManager) -> Router {
    Router::new()
        .route(APP_DIRECTORY, get(directory))
        .route("/admin/applications/new", get(new).post(create))
        .route("/admin/applications/archive", post(archive))
        .with_state(Arc::new(Apps {
            admin,
            database,
            credentials,
            slots: Arc::new(Semaphore::new(4)),
        }))
        .layer(DefaultBodyLimit::max(512 * 1024))
        .layer(axum::middleware::map_response(security_headers))
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum AppTab {
    #[default]
    Active,
    Archived,
}

#[derive(Deserialize)]
struct DirectoryQuery {
    app: Option<String>,
    after: Option<String>,
    #[serde(default)]
    status: AppTab,
    #[serde(default)]
    confirm_archive: bool,
}

async fn directory(
    State(context): State<Arc<Apps>>,
    headers: HeaderMap,
    Query(query): Query<DirectoryQuery>,
) -> Result<Response, StatusCode> {
    let Some(session) = context.session(&headers).await? else {
        return Ok(Redirect::to("/admin/login").into_response());
    };
    let slot = context.slot()?;
    let html = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        render_directory(&context, &query, &session)
    })
    .await
    .map_err(unavailable)??;
    Ok(Html(html).into_response())
}

fn render_directory(
    context: &Apps,
    query: &DirectoryQuery,
    session: &Session,
) -> Result<String, StatusCode> {
    if query
        .after
        .as_ref()
        .is_some_and(|id| telemetry_schema::validate_id(id).is_err())
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let ids = context
        .credentials
        .portal_app_ids(query.app.as_deref())
        .map_err(status_for)?;
    let apps = context.credentials.app_directory().map_err(status_for)?;
    let connection = open_operational(&context.database).map_err(unavailable)?;
    let mut html = if let Some(app) = &query.app {
        let info = apps
            .iter()
            .find(|candidate| candidate.id == *app)
            .ok_or(StatusCode::NOT_FOUND)?;
        render_app(&connection, info, &ids, query.confirm_archive, session)?
    } else {
        render_list(&connection, &apps, &ids, query)?
    };
    html.push_str(PAGE_END);
    Ok(html)
}

fn render_list(
    connection: &Connection,
    apps: &[AppInfo],
    ids: &[String],
    query: &DirectoryQuery,
) -> Result<String, StatusCode> {
    let archived = matches!(query.status, AppTab::Archived);
    let status = if archived { "archived" } else { "active" };
    let mut html = page_start("Apps", Section::Apps, None, ids, &[]);
    html.push_str("<div class=\"toolbar\"><a class=\"button primary\" href=\"/admin/applications/new\">Add app</a></div>");
    write!(
        html,
        "<nav class=\"tabs\" aria-label=\"App status\">\
         <a href=\"{APP_DIRECTORY}\"{}>Active apps</a>\
         <a href=\"{APP_DIRECTORY}?status=archived\"{}>Archived apps</a></nav>",
        if archived {
            ""
        } else {
            " aria-current=\"page\""
        },
        if archived {
            " aria-current=\"page\""
        } else {
            ""
        },
    )
    .unwrap();
    let mut rows = apps
        .iter()
        .filter(|app| {
            app.archived == archived && query.after.as_ref().is_none_or(|cursor| app.id > *cursor)
        })
        .peekable();
    if rows.peek().is_none() {
        write!(html, "<p class=\"empty\">No {status} apps.</p>").unwrap();
        return Ok(html);
    }

    html.push_str(
        "<div class=\"table-wrap\"><table><thead><tr><th>App</th><th>Status</th>\
         <th class=\"mobile-hide\">Configuration</th><th>Last retained telemetry</th></tr></thead><tbody>",
    );
    let mut last_id = None;
    for app in rows.by_ref().take(PAGE_SIZE) {
        let id = escape(&app.id);
        let app_url = url_encode(&app.id);
        let source = source_name(app);
        let last = last_telemetry(connection, &app.id).map_err(unavailable)?;
        write!(
            html,
            "<tr><td><a href=\"{APP_DIRECTORY}?app={app_url}\">{id}</a></td>\
             <td>{}</td><td class=\"mobile-hide\">{source}</td><td>{}</td></tr>",
            status_badge(app),
            last.as_deref().unwrap_or("No retained events"),
        )
        .unwrap();
        last_id = Some(&app.id);
    }
    html.push_str("</tbody></table></div>");
    if let Some(last_id) = last_id.filter(|_| rows.peek().is_some()) {
        write!(
            html,
            "<p><a href=\"{APP_DIRECTORY}?status={status}&amp;after={}\">Next page</a></p>",
            url_encode(last_id),
        )
        .unwrap();
    }
    Ok(html)
}

fn render_app(
    connection: &Connection,
    app: &AppInfo,
    ids: &[String],
    confirm_archive: bool,
    session: &Session,
) -> Result<String, StatusCode> {
    let mut html = page_start(&app.id, Section::Apps, Some(&app.id), ids, &[]);
    let app_url = url_encode(&app.id);
    let app_html = escape(&app.id);
    let directory = if app.archived {
        "/admin/applications?status=archived"
    } else {
        APP_DIRECTORY
    };
    if confirm_archive && app.managed && !app.archived {
        let csrf = escape(&session.csrf_token());
        write!(
            html,
            "<section class=\"panel\"><h2>Archive app</h2>\
             <p>Archiving <strong>{app_html}</strong> revokes its upload tokens and stops new uploads.\
             Retained telemetry stays available under Archived apps until its configured retention expires.</p>\
             <form class=\"actions\" method=\"post\" action=\"/admin/applications/archive\">\
             <input type=\"hidden\" name=\"app_id\" value=\"{app_html}\">\
             <input type=\"hidden\" name=\"csrf\" value=\"{csrf}\">\
             <button class=\"danger\" type=\"submit\">Archive app</button>\
             <a href=\"{APP_DIRECTORY}?app={app_url}\">Cancel</a></form></section>",
        )
        .unwrap();
        return Ok(html);
    }

    let last = last_telemetry(connection, &app.id).map_err(unavailable)?;
    write!(
        html,
        "<p><a href=\"{directory}\">Back to apps</a></p>\
         <div class=\"actions\"><a class=\"button\" href=\"/admin/errors?app={app_url}\">Errors</a>\
         <a class=\"button\" href=\"/admin/events?app={app_url}\">Logs &amp; Events</a>\
         <a class=\"button\" href=\"/admin/tokens?app={app_url}\">Tokens</a></div>\
         <dl><div><dt>Status</dt><dd>{}</dd></div><div><dt>Configuration</dt><dd>{}</dd></div>\
         <div><dt>Last retained telemetry</dt><dd>{}</dd></div></dl>",
        status_badge(app),
        source_name(app),
        last.as_deref().unwrap_or("No retained events"),
    )
    .unwrap();
    application_summary(connection, &app.id, &mut html)?;
    if app.managed && !app.archived {
        write!(
            html,
            "<p><a href=\"{APP_DIRECTORY}?app={app_url}&amp;confirm_archive=true\">Archive app</a></p>",
        )
        .unwrap();
    }
    Ok(html)
}

fn status_badge(app: &AppInfo) -> &'static str {
    if app.archived {
        "<span class=\"badge\">Archived</span>"
    } else {
        "<span class=\"badge success\">Active</span>"
    }
}

fn source_name(app: &AppInfo) -> &'static str {
    if app.managed {
        "Portal / API"
    } else {
        "Configuration file"
    }
}

fn last_telemetry(connection: &Connection, app: &str) -> rusqlite::Result<Option<String>> {
    connection.query_row(
        "SELECT strftime('%Y-%m-%d %H:%M:%S UTC', max(received_at) / 1000, 'unixepoch') FROM (
            SELECT MAX(received_at_unix_ms) AS received_at FROM ingestion_journal
             WHERE app_id = ?1 AND archive_file_id IS NULL
            UNION ALL
            SELECT MAX(max_received_at) AS received_at FROM ingestion_archive_files
             WHERE app_id = ?1 AND retired_revision IS NULL
         )",
        [app],
        |row| row.get(0),
    )
}

async fn new(State(context): State<Arc<Apps>>, headers: HeaderMap) -> Result<Response, StatusCode> {
    let Some(session) = context.session(&headers).await? else {
        return Ok(Redirect::to("/admin/login").into_response());
    };
    let ids = context
        .credentials
        .portal_app_ids(None)
        .map_err(status_for)?;
    Ok(create_form(&ids, &session.csrf_token(), "", "", "", None).into_response())
}

fn create_form(
    ids: &[String],
    csrf: &str,
    app: &str,
    requests_per_second: &str,
    vocabulary: &str,
    problem: Option<&str>,
) -> Html<String> {
    let mut html = page_start("Add app", Section::Apps, None, ids, &[]);
    write!(html, "<p><a href=\"{APP_DIRECTORY}\">Back to apps</a></p>").unwrap();
    if let Some(problem) = problem {
        write!(
            html,
            "<p class=\"notice\" role=\"alert\">{}</p>",
            escape(problem)
        )
        .unwrap();
    }
    let app = escape(app);
    let requests_per_second = escape(requests_per_second);
    let vocabulary = escape(vocabulary);
    let csrf = escape(csrf);
    write!(
        html,
        "<section class=\"panel\"><form class=\"stack\" method=\"post\" action=\"/admin/applications/new\">\
         <input type=\"hidden\" name=\"csrf\" value=\"{csrf}\">\
         <label>App ID<input name=\"app_id\" value=\"{app}\" placeholder=\"example.app\" maxlength=\"96\" required></label>\
         <label>Requests per second (optional)<input type=\"number\" name=\"requests_per_second\" value=\"{requests_per_second}\" min=\"1\" max=\"200\"></label>\
         <label>Telemetry vocabulary (JSON)<textarea name=\"vocabulary\" rows=\"10\" required\
         aria-describedby=\"vocabulary-help\">{vocabulary}</textarea></label>\
         <p id=\"vocabulary-help\">Register the releases, platforms, SDK versions, and event labels your app can send.</p>\
         <details><summary>Example vocabulary</summary><pre>{{\n  &quot;releases&quot;: [&quot;1.0.0&quot;],\n  &quot;platforms&quot;: [&quot;linux&quot;],\n  &quot;sdk_versions&quot;: [&quot;0.1.0&quot;],\n  &quot;properties&quot;: {{&quot;error&quot;: {{&quot;code&quot;: [&quot;import.failed&quot;]}}}}\n}}</pre></details>\
         <div class=\"actions\"><button class=\"primary\" type=\"submit\">Create app and upload token</button>\
         <a href=\"{APP_DIRECTORY}\">Cancel</a></div></form></section>{PAGE_END}",
    )
    .unwrap();
    Html(html)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateForm {
    app_id: String,
    requests_per_second: String,
    vocabulary: String,
    csrf: String,
}

async fn create(
    State(context): State<Arc<Apps>>,
    headers: HeaderMap,
    Form(form): Form<CreateForm>,
) -> Result<Response, StatusCode> {
    let session = context
        .session(&headers)
        .await?
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if !session.verify_csrf(&form.csrf) {
        return Err(StatusCode::FORBIDDEN);
    }
    let slot = context.slot()?;
    let mut ids = context
        .credentials
        .portal_app_ids(None)
        .map_err(status_for)?;
    let parsed = || -> Result<ManagedAppConfig, CredentialError> {
        let requests_per_second = if form.requests_per_second.is_empty() {
            None
        } else {
            Some(
                form.requests_per_second
                    .parse()
                    .map_err(|_| CredentialError::InvalidConfiguration)?,
            )
        };
        Ok(ManagedAppConfig {
            id: form.app_id.trim().to_owned(),
            requests_per_second,
            vocabulary: serde_json::from_str(&form.vocabulary)
                .map_err(|_| CredentialError::InvalidConfiguration)?,
        })
    };
    let app = form.app_id.trim().to_owned();
    let issued = match parsed() {
        Ok(config) => {
            let csrf = form.csrf.clone();
            tokio::task::spawn_blocking(move || {
                let _slot = slot;
                context
                    .credentials
                    .register_browser_app(&session, &csrf, config)
            })
            .await
            .map_err(unavailable)?
        }
        Err(error) => Err(error),
    };
    match issued {
        Ok(issued) => {
            ids.push(app.clone());
            ids.sort_unstable();
            Ok(
                token_receipt("App created", &app, &ids, CredentialRole::Ingestion, issued)
                    .into_response(),
            )
        }
        Err(error) => {
            let message = match error {
                CredentialError::InvalidConfiguration => {
                    "Check the app ID, rate limit, and vocabulary."
                }
                CredentialError::AppExists => {
                    "This app ID is already registered. Use a different ID."
                }
                CredentialError::Capacity => {
                    "The server has reached its app or vocabulary capacity."
                }
                _ => return Err(status_for(error)),
            };
            let status = status_for(error);
            let html = create_form(
                &ids,
                &form.csrf,
                &form.app_id,
                &form.requests_per_second,
                &form.vocabulary,
                Some(message),
            );
            Ok((status, html).into_response())
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveForm {
    app_id: String,
    csrf: String,
}

async fn archive(
    State(context): State<Arc<Apps>>,
    headers: HeaderMap,
    Form(form): Form<ArchiveForm>,
) -> Result<Redirect, StatusCode> {
    let session = context
        .session(&headers)
        .await?
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let slot = context.slot()?;
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        context
            .credentials
            .archive_browser_app(&session, &form.csrf, &form.app_id)
    })
    .await
    .map_err(unavailable)?
    .map_err(status_for)?;
    Ok(Redirect::to("/admin/applications?status=archived"))
}

fn unavailable(_: impl std::fmt::Display) -> StatusCode {
    StatusCode::SERVICE_UNAVAILABLE
}
