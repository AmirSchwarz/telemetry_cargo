use super::*;
use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::Response;
use axum::Router;
use tower::ServiceExt;

const PASSWORD: &str = "local synthetic password";

fn app() -> (Admin, Router) {
    let mut connection = Connection::open_in_memory().unwrap();
    let tx = connection.transaction().unwrap();
    install(&tx).unwrap();
    bootstrap_password(&tx, PASSWORD).unwrap();
    tx.commit().unwrap();
    let admin = Admin::from_connection(connection, None).unwrap();
    (admin.clone(), routes(admin))
}

fn run(test: impl std::future::Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(test);
}

async fn get(router: &Router, path: &str, cookie: Option<&str>) -> Response {
    send(router, "GET", path, cookie, String::new()).await
}

async fn post(router: &Router, path: &str, cookie: Option<&str>, fields: String) -> Response {
    send(router, "POST", path, cookie, fields).await
}

async fn send(
    router: &Router,
    method: &str,
    path: &str,
    cookie: Option<&str>,
    body: String,
) -> Response {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(cookie) = cookie {
        request = request.header(header::COOKIE, cookie);
    }
    if method == "POST" {
        request = request.header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
    }
    router
        .clone()
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap()
}

fn cookie(response: &Response, prefix: &str) -> String {
    let cookie = response
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|value| {
            assert!(value.is_sensitive());
            value.to_str().unwrap()
        })
        .find(|cookie| cookie.starts_with(prefix))
        .unwrap();
    for attribute in ["; Path=/", "; Secure", "; HttpOnly", "; SameSite=Strict"] {
        assert!(cookie.contains(attribute));
    }
    assert!(!cookie.contains("Domain="));
    cookie.split_once(';').unwrap().0.to_owned()
}

async fn form_csrf(response: Response) -> String {
    let body = to_bytes(response.into_body(), 8_192).await.unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    let (_, containing_csrf) = text.split_once("name=\"csrf\" value=\"").unwrap();
    let (csrf, _) = containing_csrf.split_once('"').unwrap();
    assert!(credentials::decode_hex(csrf).is_some());
    csrf.into()
}

#[test]
fn password_bootstrap_is_one_time_and_keeps_only_the_phc_hash() {
    let mut connection = Connection::open_in_memory().unwrap();
    let tx = connection.transaction().unwrap();
    install(&tx).unwrap();
    assert!(matches!(
        bootstrap_password(&tx, "short"),
        Err(AdminError::InvalidPassword)
    ));
    let generated = bootstrap_generated(&tx).unwrap();
    assert_eq!(generated.len(), 64);
    assert!(matches!(
        bootstrap_generated(&tx),
        Err(AdminError::AlreadyBootstrapped)
    ));
    tx.commit().unwrap();
    let hash: String = connection
        .query_row(
            "SELECT password_hash FROM admin_account WHERE id = 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(hash.starts_with("$argon2id$v=19$"));
    assert!(!hash.contains(&generated));
    assert!(verify_password(&generated, &hash).unwrap());
    assert!(!verify_password(PASSWORD, &hash).unwrap());
}

#[test]
fn browser_requires_csrf_issues_a_hashed_session_and_revokes_it_on_logout() {
    run(async {
        let (admin, router) = app();
        assert_eq!(
            get(&router, "/admin", None).await.status(),
            StatusCode::SEE_OTHER
        );
        assert_eq!(
            get(&router, "/admin/logout", None).await.status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
        let page = get(&router, "/admin/login", None).await;
        assert_eq!(page.status(), StatusCode::OK);
        assert_eq!(page.headers()[header::CACHE_CONTROL], "no-store");
        let login_cookie = cookie(&page, "__Host-telemetry_login=");
        let csrf = form_csrf(page).await;
        let fields = format!("password=local+synthetic+password&csrf={csrf}");
        assert_eq!(
            post(&router, "/admin/login", None, fields.clone())
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
        let other_page = get(&router, "/admin/login", None).await;
        let other_cookie = cookie(&other_page, "__Host-telemetry_login=");
        assert_eq!(
            post(&router, "/admin/login", Some(&other_cookie), fields.clone())
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
        let login = post(&router, "/admin/login", Some(&login_cookie), fields).await;
        assert_eq!(login.status(), StatusCode::SEE_OTHER);
        assert_eq!(login.headers()[header::LOCATION], "/admin");
        let session_cookie = cookie(&login, "__Host-telemetry_admin=");
        assert_ne!(
            session_cookie.split_once('=').unwrap().1,
            login_cookie.split_once('=').unwrap().1
        );
        let raw_token = credentials::decode_hex(session_cookie.split_once('=').unwrap().1).unwrap();
        {
            let connection = admin.0.connection.lock().unwrap();
            let hash: [u8; 32] = connection
                .query_row("SELECT token_hash FROM admin_sessions", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_ne!(hash, raw_token);
            assert_eq!(hash, digest(&raw_token));
        }

        let ambiguous = format!("{session_cookie}; {session_cookie}");
        assert_eq!(
            get(&router, "/admin", Some(&ambiguous)).await.status(),
            StatusCode::SEE_OTHER
        );
        let admin_page = get(&router, "/admin", Some(&session_cookie)).await;
        assert_eq!(admin_page.status(), StatusCode::OK);
        let logout_csrf = form_csrf(admin_page).await;
        assert_ne!(logout_csrf, csrf);
        assert_eq!(
            post(
                &router,
                "/admin/logout",
                Some(&session_cookie),
                format!("csrf={csrf}")
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
        let logout = post(
            &router,
            "/admin/logout",
            Some(&session_cookie),
            format!("csrf={logout_csrf}"),
        )
        .await;
        assert_eq!(logout.status(), StatusCode::SEE_OTHER);
        assert_eq!(logout.headers()[header::LOCATION], "/admin/login");
        assert!(logout.headers()[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .contains("Max-Age=0"));
        assert_eq!(
            get(&router, "/admin", Some(&session_cookie)).await.status(),
            StatusCode::SEE_OTHER
        );
    });
}

#[test]
fn login_budget_denies_over_limit_and_session_expiry_is_enforced() {
    run(async {
        let (admin, router) = app();
        for _ in 0..LOGIN_ATTEMPTS {
            let page = get(&router, "/admin/login", None).await;
            let challenge = cookie(&page, "__Host-telemetry_login=");
            let csrf = form_csrf(page).await;
            assert_eq!(
                post(
                    &router,
                    "/admin/login",
                    Some(&challenge),
                    format!("password=wrong&csrf={csrf}")
                )
                .await
                .status(),
                StatusCode::UNAUTHORIZED
            );
        }
        let page = get(&router, "/admin/login", None).await;
        let challenge = cookie(&page, "__Host-telemetry_login=");
        let csrf = form_csrf(page).await;
        let fields = format!("password=local+synthetic+password&csrf={csrf}");
        let denied = post(&router, "/admin/login", Some(&challenge), fields.clone()).await;
        assert_eq!(denied.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!((1..=LOGIN_WINDOW_SECONDS).contains(
            &denied.headers()[header::RETRY_AFTER]
                .to_str()
                .unwrap()
                .parse()
                .unwrap()
        ));

        let expired_window = now_seconds().unwrap() - LOGIN_WINDOW_SECONDS;
        admin
            .0
            .connection
            .lock()
            .unwrap()
            .execute(
                "UPDATE admin_login_budget SET window_start = ?1",
                [expired_window],
            )
            .unwrap();
        let login = post(&router, "/admin/login", Some(&challenge), fields).await;
        let session_cookie = cookie(&login, "__Host-telemetry_admin=");
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            header::COOKIE,
            HeaderValue::from_str(&session_cookie).unwrap(),
        );
        assert!(admin.authenticate(&headers).await.unwrap().is_some());
        let expiry = now_seconds().unwrap();
        admin
            .0
            .connection
            .lock()
            .unwrap()
            .execute(
                "UPDATE admin_sessions SET created_at = ?1 - 1, expires_at = ?1",
                [expiry],
            )
            .unwrap();
        assert!(admin.authenticate(&headers).await.unwrap().is_none());
    });
}

struct TempDb(std::path::PathBuf);

impl TempDb {
    fn new() -> Self {
        let nonce = credentials::encode_hex(&credentials::generate_secret().unwrap());
        let path = std::env::temp_dir().join(format!("telemetry-admin-{nonce}"));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn sessions_and_login_budget_persist_in_the_same_database() {
    run(async {
        let scratch = TempDb::new();
        let db_path = scratch.0.join("admin.sqlite");
        {
            let mut connection = Connection::open(&db_path).unwrap();
            let tx = connection.transaction().unwrap();
            install(&tx).unwrap();
            bootstrap_password(&tx, PASSWORD).unwrap();
            tx.commit().unwrap();
        }
        let admin = Admin::open(&db_path).unwrap();
        let LoginResult::Authorized(token) = admin.login(PASSWORD.into(), None).await.unwrap()
        else {
            panic!("synthetic login should succeed");
        };
        for _ in 0..LOGIN_ATTEMPTS {
            assert!(matches!(
                admin.login("wrong".into(), None).await.unwrap(),
                LoginResult::Denied
            ));
        }
        drop(admin);

        let reopened = Admin::open(&db_path).unwrap();
        let mut headers = axum::http::HeaderMap::new();
        let value = format!("__Host-telemetry_admin={}", credentials::encode_hex(&token));
        headers.insert(header::COOKIE, HeaderValue::from_str(&value).unwrap());
        let session = reopened.authenticate(&headers).await.unwrap().unwrap();
        let now = now_seconds().unwrap();
        let mut connection = Connection::open(&db_path).unwrap();
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        assert!(session.valid_in(&tx, now).unwrap());
        assert!(!session.valid_in(&tx, now + SESSION_TTL_SECONDS).unwrap());
        tx.execute("DELETE FROM admin_sessions", []).unwrap();
        assert!(!session.valid_in(&tx, now).unwrap());
        tx.rollback().unwrap();
        assert!(matches!(
            reopened.login(PASSWORD.into(), None).await.unwrap(),
            LoginResult::Limited(_),
        ));
    });
}

#[test]
fn totp_login_requires_password_and_fresh_code_across_restarts() {
    run(async {
        const SEED: &str = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ";
        let scratch = TempDb::new();
        let db_path = scratch.0.join("admin.sqlite");
        {
            let mut connection = Connection::open(&db_path).unwrap();
            let tx = connection.transaction().unwrap();
            install(&tx).unwrap();
            bootstrap_password(&tx, PASSWORD).unwrap();
            tx.commit().unwrap();
        }

        let password_only = Admin::open(&db_path).unwrap();
        let password_router = routes(password_only.clone());
        let form = get(&password_router, "/admin/login", None).await;
        let body = to_bytes(form.into_body(), 8_192).await.unwrap();
        assert!(!std::str::from_utf8(&body)
            .unwrap()
            .contains("name=\"totp\""));
        let LoginResult::Authorized(old_token) =
            password_only.login(PASSWORD.into(), None).await.unwrap()
        else {
            panic!("password-only fixture must be authorized before enabling TOTP");
        };
        let old_cookie = format!(
            "__Host-telemetry_admin={}",
            credentials::encode_hex(&old_token)
        );
        assert!(matches!(
            Admin::open_with_totp(&db_path, Some("bad-seed")),
            Err(AdminError::InvalidTotpSeed)
        ));

        let admin = Admin::open_with_totp(&db_path, Some(SEED)).unwrap();
        let router = routes(admin);
        assert_eq!(
            get(&router, "/admin", Some(&old_cookie)).await.status(),
            StatusCode::SEE_OTHER
        );
        assert!(matches!(
            password_only.login(PASSWORD.into(), None).await,
            Err(AdminError::Unavailable)
        ));
        drop(password_only);
        drop(password_router);

        let now = now_seconds().unwrap();
        let authenticator = totp::Totp::from_base32(SEED).unwrap();
        let code = authenticator.code_at(now);
        let form = get(&router, "/admin/login", None).await;
        let challenge = cookie(&form, "__Host-telemetry_login=");
        let html = to_bytes(form.into_body(), 8_192).await.unwrap();
        let text = std::str::from_utf8(&html).unwrap();
        assert!(text.contains("name=\"totp\""));
        assert!(!text.contains(SEED));
        let (_, html_csrf) = text.split_once("name=\"csrf\" value=\"").unwrap();
        let (csrf, _) = html_csrf.split_once('"').unwrap();
        let valid = format!("password=local+synthetic+password&totp={code}&csrf={csrf}");
        let denied_without_csrf = post(&router, "/admin/login", None, valid.clone()).await;
        assert_eq!(denied_without_csrf.status(), StatusCode::FORBIDDEN);
        for rejected in [
            format!("password=wrong+synthetic+password&totp={code}&csrf={csrf}"),
            format!("password=local+synthetic+password&csrf={csrf}"),
        ] {
            let response = post(&router, "/admin/login", Some(&challenge), rejected).await;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
        let response = post(&router, "/admin/login", Some(&challenge), valid.clone()).await;
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        let new_cookie = cookie(&response, "__Host-telemetry_admin=");
        assert_eq!(
            get(&router, "/admin", Some(&new_cookie)).await.status(),
            StatusCode::OK
        );
        drop(router);

        let reopened = Admin::open_with_totp(&db_path, Some(SEED)).unwrap();
        let router = routes(reopened);
        let repeated = post(&router, "/admin/login", Some(&challenge), valid).await;
        assert_eq!(repeated.status(), StatusCode::UNAUTHORIZED);
        let connection = Connection::open(&db_path).unwrap();
        let (enabled, consumed): (bool, u64) = connection
            .query_row(
                "SELECT enabled, last_counter FROM admin_totp_state WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert!(enabled);
        assert_eq!(
            consumed,
            authenticator.matching_counter(&code, now).unwrap()
        );
    });
}

#[test]
fn totp_consumption_only_survives_committed_transactions() {
    let mut connection = Connection::open_in_memory().unwrap();
    let setup = connection.transaction().unwrap();
    install(&setup).unwrap();
    totp::configure(&setup, true).unwrap();
    setup.commit().unwrap();
    let failing = connection.transaction().unwrap();
    assert!(totp::consume(&failing, 100).unwrap());
    failing.rollback().unwrap();
    let accepted = connection.transaction().unwrap();
    assert!(totp::consume(&accepted, 100).unwrap());
    accepted.commit().unwrap();
    let later = connection.transaction().unwrap();
    assert!(!totp::consume(&later, 99).unwrap());
    assert!(!totp::consume(&later, 100).unwrap());
    assert!(totp::consume(&later, 101).unwrap());
}
