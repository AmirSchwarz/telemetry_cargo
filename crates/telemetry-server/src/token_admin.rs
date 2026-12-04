use crate::{
    admin_ui::{escape, page_start, security_headers, url_encode, Section, PAGE_END},
    credentials::{
        CredentialError, CredentialManager, CredentialRole, CredentialState, IssuedCredential,
    },
};
use axum::{
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
    Form, Router,
};
use serde::Deserialize;
use server_admin::{Admin, Session};
use std::fmt::Write;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

struct TokenAdmin {
    admin: Admin,
    credentials: CredentialManager,
    slots: Arc<Semaphore>,
}

impl TokenAdmin {
    fn slot(&self) -> Result<OwnedSemaphorePermit, StatusCode> {
        self.slots.clone().try_acquire_owned().map_err(unavailable)
    }

    async fn authorized(&self, headers: &HeaderMap) -> Result<Session, StatusCode> {
        self.admin
            .authenticate(headers)
            .await
            .map_err(unavailable)?
            .ok_or(StatusCode::UNAUTHORIZED)
    }
}

pub fn routes(admin: Admin, credentials: CredentialManager) -> Router {
    Router::new()
        .route("/admin/tokens", get(list))
        .route("/admin/tokens/issue", post(issue))
        .route(
            "/admin/tokens/{id}/revoke",
            get(confirm_revoke).post(revoke),
        )
        .with_state(Arc::new(TokenAdmin {
            admin,
            credentials,
            slots: Arc::new(Semaphore::new(4)),
        }))
        .layer(DefaultBodyLimit::max(2048))
        .layer(axum::middleware::map_response(security_headers))
}

#[derive(Deserialize)]
struct TokenPage {
    app: Option<String>,
    #[serde(default)]
    after: i64,
}

async fn list(
    State(context): State<Arc<TokenAdmin>>,
    headers: HeaderMap,
    Query(page): Query<TokenPage>,
) -> Result<Response, StatusCode> {
    let permit = context.slot()?;
    let session = match context.authorized(&headers).await {
        Ok(session) => session,
        Err(StatusCode::UNAUTHORIZED) => return Ok(Redirect::to("/admin/login").into_response()),
        Err(status) => return Err(status),
    };
    if page.after < 0 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let ids = context
        .credentials
        .portal_app_ids(page.app.as_deref())
        .map_err(status_for)?;
    let Some(app) = page.app.or_else(|| ids.first().cloned()) else {
        return Ok(Redirect::to("/admin/applications").into_response());
    };
    if !ids.contains(&app) {
        return Err(StatusCode::NOT_FOUND);
    }

    let credentials = context.credentials.clone();
    let scope = app.clone();
    let (page, archived) = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let archived = credentials
            .app_directory()?
            .iter()
            .any(|candidate| candidate.id == scope && candidate.archived);
        Ok::<_, CredentialError>((credentials.list_for_app(page.after, &scope)?, archived))
    })
    .await
    .map_err(unavailable)?
    .map_err(status_for)?;

    let csrf = escape(&session.csrf_token());
    let app_html = escape(&app);
    let app_url = url_encode(&app);
    let upload_option = if archived {
        ""
    } else {
        "<option value=\"ingestion\">Upload</option>"
    };
    let mut html = page_start("App tokens", Section::Tokens, Some(&app), &ids, &[]);
    write!(
        html,
        "<p><a href=\"/admin/applications?app={app_url}\">Back to app</a></p>\
         <section class=\"panel\"><h2>Issue a token</h2>\
         <p>To rotate a token, issue and verify its replacement before revoking the old one.</p>\
         <form class=\"filters\" method=\"post\" action=\"/admin/tokens/issue\">\
         <input type=\"hidden\" name=\"app_id\" value=\"{app_html}\">\
         <label>Role <select name=\"role\">{upload_option}<option value=\"analysis\">Analysis</option>\
         </select></label><input type=\"hidden\" name=\"csrf\" value=\"{csrf}\">\
         <button class=\"primary\" type=\"submit\">Issue token</button></form></section>",
    )
    .unwrap();

    if page.records.is_empty() {
        html.push_str("<p class=\"empty\">No tokens have been issued for this app.</p>");
    } else {
        html.push_str(
            "<div class=\"table-wrap\"><table><thead><tr><th>ID</th><th>Role</th>\
             <th>Status</th><th>Action</th></tr></thead><tbody>",
        );
        for record in page.records {
            let id = record.id;
            let role = role_name(record.role);
            let state = record.state.label();
            let class = match record.state {
                CredentialState::Active => " success",
                _ => "",
            };
            write!(
                html,
                "<tr><td><code>#{id}</code></td><td>{role}</td>\
                 <td><span class=\"badge{class}\">{state}</span></td><td>",
            )
            .unwrap();
            if record.state != CredentialState::Revoked {
                write!(
                    html,
                    "<a href=\"/admin/tokens/{id}/revoke?app={app_url}\">Revoke</a>",
                )
                .unwrap();
            }
            html.push_str("</td></tr>");
        }
        html.push_str("</tbody></table></div>");
    }
    if let Some(after) = page.next_after {
        write!(
            html,
            "<p><a href=\"/admin/tokens?app={app_url}&amp;after={after}\">Next page</a></p>"
        )
        .unwrap();
    }
    html.push_str(PAGE_END);
    Ok(Html(html).into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IssueForm {
    app_id: String,
    role: String,
    csrf: String,
}

async fn issue(
    State(context): State<Arc<TokenAdmin>>,
    headers: HeaderMap,
    Form(form): Form<IssueForm>,
) -> Result<Html<String>, StatusCode> {
    let slot = context.slot()?;
    let session = context.authorized(&headers).await?;
    let role = CredentialRole::from_label(&form.role).ok_or(StatusCode::BAD_REQUEST)?;
    let app = form.app_id.clone();
    let ids = context
        .credentials
        .portal_app_ids(Some(&app))
        .map_err(status_for)?;
    let issued = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        context
            .credentials
            .issue(&session, &form.csrf, &form.app_id, role)
    })
    .await
    .map_err(unavailable)?
    .map_err(status_for)?;
    Ok(token_receipt("Token issued", &app, &ids, role, issued))
}

pub fn token_receipt(
    title: &str,
    app: &str,
    ids: &[String],
    role: CredentialRole,
    issued: IssuedCredential,
) -> Html<String> {
    let mut html = page_start(title, Section::Tokens, Some(app), ids, &[]);
    let app_url = url_encode(app);
    let role = role_name(role);
    write!(
        html,
        "<section class=\"panel\"><h2>{role} token #{}</h2>\
         <p>Copy this token into your secret store now. It is shown only once.</p>\
         <p><code id=\"token-secret\">{}</code> <button type=\"button\" data-copy=\"token-secret\" hidden>Copy token</button></p>\
         <p><a href=\"/admin/tokens?app={app_url}\">View app tokens</a></p></section>{PAGE_END}",
        issued.id,
        escape(&issued.plaintext),
    )
    .unwrap();
    Html(html)
}

fn role_name(role: CredentialRole) -> &'static str {
    match role {
        CredentialRole::Ingestion => "Upload",
        CredentialRole::Analysis => "Analysis",
    }
}

#[derive(Deserialize)]
struct AppScope {
    app: String,
}

async fn confirm_revoke(
    State(context): State<Arc<TokenAdmin>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Query(query): Query<AppScope>,
) -> Result<Response, StatusCode> {
    let session = match context.authorized(&headers).await {
        Ok(session) => session,
        Err(StatusCode::UNAUTHORIZED) => return Ok(Redirect::to("/admin/login").into_response()),
        Err(status) => return Err(status),
    };
    let ids = context
        .credentials
        .portal_app_ids(Some(&query.app))
        .map_err(status_for)?;
    if id <= 0 || !ids.contains(&query.app) {
        return Err(StatusCode::NOT_FOUND);
    }
    let app = escape(&query.app);
    let app_url = url_encode(&query.app);
    let csrf = escape(&session.csrf_token());
    let mut html = page_start("Revoke token", Section::Tokens, Some(&query.app), &ids, &[]);
    write!(
        html,
        "<section class=\"panel\"><p>Revoking token #{id} for <strong>{app}</strong> immediately blocks clients using it.</p>\
         <form class=\"actions\" method=\"post\" action=\"/admin/tokens/{id}/revoke\">\
         <input type=\"hidden\" name=\"app_id\" value=\"{app}\">\
         <input type=\"hidden\" name=\"csrf\" value=\"{csrf}\">\
         <button class=\"danger\" type=\"submit\">Revoke token</button>\
         <a href=\"/admin/tokens?app={app_url}\">Cancel</a></form></section>{PAGE_END}"
    )
    .unwrap();
    Ok(Html(html).into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeForm {
    csrf: String,
    app_id: Option<String>,
}

async fn revoke(
    State(context): State<Arc<TokenAdmin>>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Form(form): Form<RevokeForm>,
) -> Result<Redirect, StatusCode> {
    let slot = context.slot()?;
    let session = context.authorized(&headers).await?;
    if id <= 0 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let destination = form
        .app_id
        .as_ref()
        .map(|app| format!("/admin/tokens?app={}", url_encode(app)));
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        context
            .credentials
            .revoke(&session, &form.csrf, id, form.app_id.as_deref())
    })
    .await
    .map_err(unavailable)?
    .map_err(status_for)?;
    Ok(Redirect::to(
        destination.as_deref().unwrap_or("/admin/tokens"),
    ))
}

fn unavailable(_: impl std::fmt::Display) -> StatusCode {
    StatusCode::SERVICE_UNAVAILABLE
}

pub fn status_for(error: CredentialError) -> StatusCode {
    match error {
        CredentialError::Busy | CredentialError::Store => StatusCode::SERVICE_UNAVAILABLE,
        CredentialError::InvalidConfiguration => StatusCode::BAD_REQUEST,
        CredentialError::Capacity
        | CredentialError::DigestConflict
        | CredentialError::AppExists => StatusCode::CONFLICT,
        CredentialError::UnknownApp | CredentialError::UnknownToken => StatusCode::NOT_FOUND,
        CredentialError::Unauthenticated => StatusCode::UNAUTHORIZED,
        CredentialError::InvalidCsrf => StatusCode::FORBIDDEN,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{admin_apps, credentials::CredentialRole, worker::open_operational};
    use axum::http::{header, HeaderValue};
    use reqwest::Client;
    use server_storage::{Journal, JournalLimits, Record, Signal};
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn escapes_the_token_receipt_and_admin_html() {
        assert_eq!(escape("<>\"'&"), "&lt;&gt;&quot;&#39;&amp;");
    }

    #[test]
    fn issues_only_to_live_csrf_checked_sessions_and_revokes_without_restarting() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(check_token_routes());
    }

    async fn check_token_routes() {
        let directory =
            std::env::temp_dir().join(format!("telemetry-token-admin-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let database = directory.join("journal.sqlite");
        let mut journal = Journal::open(
            &database,
            JournalLimits {
                max_rows: 10,
                max_bytes: 4096,
            },
        )
        .unwrap();
        let admin = Admin::open(&database).unwrap();
        let credentials =
            CredentialManager::open(&database, vec!["example.app".into()], vec![]).unwrap();
        let fixture_cookie = [7u8; 32];
        let cookie = format!(
            "__Host-telemetry_admin={}",
            crate::auth::encode_hex(&fixture_cookie)
        );
        let hash = ring::digest::digest(&ring::digest::SHA256, &fixture_cookie);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let mut connection = open_operational(&database).unwrap();
        let transaction = connection.transaction().unwrap();
        server_errors::sqlite::install(&transaction).unwrap();
        transaction.commit().unwrap();
        connection.execute(
            "INSERT INTO admin_sessions (token_hash, created_at, expires_at) VALUES (?1, ?2, ?3)",
            rusqlite::params![hash.as_ref(), now, now + 60],
        ).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::COOKIE, HeaderValue::from_str(&cookie).unwrap());
        let session = admin.authenticate(&headers).await.unwrap().unwrap();
        let csrf = session.csrf_token();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = routes(admin.clone(), credentials.clone()).merge(admin_apps::routes(
            admin,
            database.clone(),
            credentials.clone(),
        ));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap();
        let issue = format!("{base}/admin/tokens/issue");
        let form = |csrf: &str| format!("app_id=example.app&role=analysis&csrf={csrf}");
        let denied = client
            .post(&issue)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(form(&csrf))
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);

        let bad_csrf = client
            .post(&issue)
            .header(header::COOKIE, &cookie)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(form("incorrect"))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_csrf.status(), StatusCode::FORBIDDEN);
        assert!(credentials.list(0).unwrap().records.is_empty());

        let issued = client
            .post(&issue)
            .header(header::COOKIE, &cookie)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(form(&csrf))
            .send()
            .await
            .unwrap();
        assert_eq!(issued.status(), StatusCode::OK);
        assert_eq!(issued.headers()[header::CACHE_CONTROL], "no-store");
        let body = issued.text().await.unwrap();
        let plaintext = body
            .split_once("<code id=\"token-secret\">")
            .unwrap()
            .1
            .split_once("</code>")
            .unwrap()
            .0;
        assert_eq!(plaintext.len(), 64);
        let mut bearer = HeaderMap::new();
        bearer.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {plaintext}")).unwrap(),
        );
        assert_eq!(
            credentials
                .authorize(CredentialRole::Analysis, &bearer)
                .unwrap()
                .as_deref(),
            Some("example.app"),
        );
        assert!(credentials
            .authorize(CredentialRole::Ingestion, &bearer)
            .unwrap()
            .is_none());

        let list = client
            .get(format!("{base}/admin/tokens"))
            .header(header::COOKIE, &cookie)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!list.contains(plaintext));
        let (kind, len): (String, i64) = connection
            .query_row(
                "SELECT typeof(digest), length(digest) FROM service_credentials",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((kind.as_str(), len), ("blob", 32));

        // This session was valid at authentication but disappeared before mutation.
        connection
            .execute("DELETE FROM admin_sessions", [])
            .unwrap();
        let id = credentials.list(0).unwrap().records[0].id;
        assert!(matches!(
            credentials.revoke(&session, &csrf, id, Some("example.app")),
            Err(CredentialError::Unauthenticated),
        ));
        assert!(credentials
            .authorize(CredentialRole::Analysis, &bearer)
            .unwrap()
            .is_some());
        connection.execute(
            "INSERT INTO admin_sessions (token_hash, created_at, expires_at) VALUES (?1, ?2, ?3)",
            rusqlite::params![hash.as_ref(), now, now + 60],
        ).unwrap();
        let revoked = client
            .post(format!("{base}/admin/tokens/{id}/revoke"))
            .header(header::COOKIE, &cookie)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(format!("csrf={csrf}"))
            .send()
            .await
            .unwrap();
        assert_eq!(revoked.status(), StatusCode::SEE_OTHER);
        assert!(credentials
            .authorize(CredentialRole::Analysis, &bearer)
            .unwrap()
            .is_none());
        let uploads =
            check_app_lifecycle(&client, &base, &cookie, &csrf, &credentials, &mut journal).await;
        server.abort();
        let _ = server.await;
        drop(connection);
        drop(credentials);
        let reopened = CredentialManager::open(
            &database,
            vec!["example.app".into(), "managed.app".into()],
            vec![],
        )
        .unwrap();
        assert_eq!(reopened.app_ids().unwrap(), vec!["example.app"]);
        assert!(reopened
            .app_directory()
            .unwrap()
            .iter()
            .any(|app| app.id == "managed.app" && app.archived));
        for token in &uploads {
            assert!(reopened
                .authorize(CredentialRole::Ingestion, token)
                .unwrap()
                .is_none());
        }
        let retained: String = open_operational(&database)
            .unwrap()
            .query_row(
                "SELECT payload FROM ingestion_journal WHERE app_id = 'managed.app'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(retained.contains("lifecycle.checkpoint"));
        drop(reopened);
        drop(journal);
        std::fs::remove_dir_all(directory).unwrap();
    }

    async fn check_app_lifecycle(
        client: &Client,
        base: &str,
        cookie: &str,
        csrf: &str,
        credentials: &CredentialManager,
        journal: &mut Journal,
    ) -> [HeaderMap; 2] {
        let post = |path: &str, body: String| {
            client
                .post(format!("{base}{path}"))
                .header(header::COOKIE, cookie)
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(body)
        };
        let enrollment = |csrf| {
            format!("app_id=managed.app&requests_per_second=10&vocabulary=%7B%7D&csrf={csrf}")
        };
        let new_app = "/admin/applications/new";
        assert_eq!(
            post(new_app, enrollment("invalid"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN,
        );
        assert_eq!(credentials.app_ids().unwrap(), vec!["example.app"]);
        let response = post(new_app, enrollment(csrf)).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let initial = receipt_bearer(&response.text().await.unwrap());
        assert!(credentials.managed_ingest("managed.app").unwrap().is_some());
        journal
            .append(
                "managed.app",
                Signal::Logs,
                1_767_225_600_000,
                &[Record {
                    payload: r#"{"event_type":"lifecycle.checkpoint"}"#,
                    delivery_key: None,
                }],
            )
            .unwrap();

        let issue = || {
            post(
                "/admin/tokens/issue",
                format!("app_id=managed.app&role=ingestion&csrf={csrf}"),
            )
        };
        let response = issue().send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let replacement = receipt_bearer(&response.text().await.unwrap());
        for token in [&initial, &replacement] {
            assert_eq!(
                credentials
                    .authorize(CredentialRole::Ingestion, token)
                    .unwrap()
                    .as_deref(),
                Some("managed.app"),
            );
        }
        let first = credentials.list_for_app(0, "managed.app").unwrap().records[0].id;
        let revoke = format!("/admin/tokens/{first}/revoke");
        assert_eq!(
            post(&revoke, format!("csrf={csrf}&app_id=example.app"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND,
        );
        assert_eq!(
            post(&revoke, format!("csrf={csrf}&app_id=managed.app"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::SEE_OTHER,
        );
        assert!(credentials
            .authorize(CredentialRole::Ingestion, &initial)
            .unwrap()
            .is_none());

        let archive = "/admin/applications/archive";
        assert_eq!(
            post(archive, format!("app_id=example.app&csrf={csrf}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND,
        );
        assert_eq!(
            post(archive, format!("app_id=managed.app&csrf={csrf}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::SEE_OTHER,
        );
        assert!(credentials
            .authorize(CredentialRole::Ingestion, &replacement)
            .unwrap()
            .is_none());
        assert_eq!(
            issue().send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(credentials.app_ids().unwrap(), vec!["example.app"]);
        assert_eq!(
            credentials.portal_app_ids(Some("managed.app")).unwrap(),
            vec!["example.app", "managed.app"]
        );
        let directory = |query| {
            client
                .get(format!("{base}/admin/applications{query}"))
                .header(header::COOKIE, cookie)
        };
        let active = directory("").send().await.unwrap().text().await.unwrap();
        assert!(active.contains("example.app") && !active.contains("managed.app"));
        let archived = directory("?status=archived")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(archived.contains("app=managed.app"));
        let detail = directory("?app=managed.app").send().await.unwrap();
        assert_eq!(detail.status(), StatusCode::OK);
        let detail = detail.text().await.unwrap();
        assert!(detail.contains("2026-01-01 00:00:00 UTC"));
        assert!(detail.contains("/admin/events?app=managed.app"));
        [initial, replacement]
    }

    fn receipt_bearer(body: &str) -> HeaderMap {
        let plaintext = body
            .split_once("<code id=\"token-secret\">")
            .unwrap()
            .1
            .split_once("</code>")
            .unwrap()
            .0;
        let mut bearer = HeaderMap::new();
        bearer.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {plaintext}")).unwrap(),
        );
        bearer
    }
}
