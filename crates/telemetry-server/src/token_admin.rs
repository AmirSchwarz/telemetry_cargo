use crate::credentials::{CredentialError, CredentialManager, CredentialRole, CredentialState};
use axum::{
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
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
        .route("/admin/tokens/{id}/revoke", post(revoke))
        .with_state(Arc::new(TokenAdmin {
            admin,
            credentials,
            slots: Arc::new(Semaphore::new(4)),
        }))
        .layer(DefaultBodyLimit::max(2048))
        .layer(axum::middleware::map_response(|mut response: Response| async move {
            let headers = response.headers_mut();
            headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            headers.insert(
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static("default-src 'none'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'"),
            );
            headers.insert(header::REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
            response
        }))
}

#[derive(Deserialize)]
struct TokenPage {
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
    let credentials = context.credentials.clone();
    let page = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        credentials.list(page.after)
    })
    .await
    .map_err(unavailable)?
    .map_err(status_for)?;
    let csrf = escape(&session.csrf_token());
    let mut html = page_start("Ingestion and analysis tokens");
    html.push_str(
        "<form method=\"post\" action=\"/admin/tokens/issue\">\
         <label>Application <select name=\"app_id\">",
    );
    for app_id in context.credentials.app_ids().map_err(status_for)? {
        let app_id = escape(&app_id);
        write!(html, "<option value=\"{app_id}\">{app_id}</option>")
            .expect("writing to a String cannot fail");
    }
    write!(
        html,
        "</select></label><label>Role <select name=\"role\">\
         <option value=\"ingestion\">Ingestion</option><option value=\"analysis\">Analysis</option>\
         </select></label><input type=\"hidden\" name=\"csrf\" value=\"{csrf}\">\
         <button type=\"submit\">Issue token</button></form>",
    )
    .expect("writing to a String cannot fail");

    if page.records.is_empty() {
        html.push_str("<p>No tokens.</p>");
    } else {
        html.push_str(
            "<table><thead><tr><th>ID</th><th>Application</th><th>Role</th><th>State</th><th>Action</th></tr></thead><tbody>",
        );
        for record in page.records {
            let app_id = escape(&record.app_id);
            let id = record.id;
            write!(
                html,
                "<tr><td>{id}</td><td>{app_id}</td><td>{}</td><td>{}</td><td>",
                record.role.label(),
                record.state.label(),
            )
            .expect("writing to a String cannot fail");
            if record.state != CredentialState::Revoked {
                write!(
                    html,
                    "<form method=\"post\" action=\"/admin/tokens/{id}/revoke\">\
                     <input type=\"hidden\" name=\"csrf\" value=\"{csrf}\">\
                     <button type=\"submit\">Revoke</button></form>",
                )
                .expect("writing to a String cannot fail");
            }
            html.push_str("</td></tr>");
        }
        html.push_str("</tbody></table>");
    }
    if let Some(after) = page.next_after {
        write!(
            html,
            "<p><a href=\"/admin/tokens?after={after}\">Next page</a></p>"
        )
        .expect("writing to a String cannot fail");
    }
    html.push_str("</main></html>");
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
    let issued = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        context
            .credentials
            .issue(&session, &form.csrf, &form.app_id, role)
    })
    .await
    .map_err(unavailable)?
    .map_err(status_for)?;
    let mut html = page_start("Token issued");
    write!(
        html,
        "<p>Copy token {} now. This value is shown once.</p>\
         <p><code>{}</code></p><p><a href=\"/admin/tokens\">Back to tokens</a></p></main></html>",
        issued.id,
        escape(&issued.plaintext),
    )
    .expect("writing to a String cannot fail");
    Ok(Html(html))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeForm {
    csrf: String,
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
    tokio::task::spawn_blocking(move || {
        let _slot = slot;
        context.credentials.revoke(&session, &form.csrf, id)
    })
    .await
    .map_err(unavailable)?
    .map_err(status_for)?;
    Ok(Redirect::to("/admin/tokens"))
}

fn page_start(title: &str) -> String {
    format!(
        "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><title>{title}</title>\
         <main><nav><a href=\"/admin\">Administration</a></nav><h1>{title}</h1>",
    )
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn unavailable(_: impl std::fmt::Display) -> StatusCode {
    StatusCode::SERVICE_UNAVAILABLE
}

fn status_for(error: CredentialError) -> StatusCode {
    match error {
        CredentialError::Busy | CredentialError::Store | CredentialError::InvalidConfiguration => {
            StatusCode::SERVICE_UNAVAILABLE
        }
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
    use crate::{credentials::CredentialRole, worker::open_operational};
    use reqwest::Client;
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
        let connection = open_operational(&database).unwrap();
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
        let app = routes(admin, credentials.clone());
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
            .split_once("<code>")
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
            credentials.revoke(&session, &csrf, id),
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
        server.abort();
        let _ = server.await;
        drop(connection);
        drop(credentials);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
