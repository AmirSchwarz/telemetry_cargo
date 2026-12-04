use super::credentials::{
    decode_hex, encode_hex, generate_secret, token_for, verify_csrf, Secret, LOGIN_CSRF_CONTEXT,
};
use super::{Admin, LoginResult, SESSION_TTL_SECONDS};
use axum::extract::{rejection::FormRejection, DefaultBodyLimit, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Form, Router};
use ring::hmac;
use serde::Deserialize;

const SESSION_COOKIE: &str = "__Host-telemetry_admin";
const LOGIN_COOKIE: &str = "__Host-telemetry_login";
const LOGIN_CHALLENGE_SECONDS: u64 = 10 * 60;
const CSP: &str = "default-src 'none'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'; style-src 'unsafe-inline'";
const STYLES: &str = "
    *{box-sizing:border-box}
    body{margin:0;padding:clamp(1rem,8vh,5rem) 1rem;background:#f5f6fa;color:#182237;font:1rem/1.5 system-ui,sans-serif}
    main{max-width:28rem;margin:auto;padding:clamp(1.25rem,5vw,2.25rem);background:#fff;border:1px solid #dce1eb;border-radius:.65rem}
    h1{margin:.65rem 0 1.15rem;font-size:1.75rem;line-height:1.2;letter-spacing:-.035em}
    .brand{font-weight:750;color:#3049ac}
    label{display:block;font-weight:600}
    input[type=password],input[name=totp]{width:100%;margin:.3rem 0 1rem;padding:.65rem;border:1px solid #aeb8cc;border-radius:.4rem;font:inherit}
    button{padding:.5rem 1rem;border:1px solid #3049ac;border-radius:.4rem;background:#3049ac;color:#fff;font:inherit;font-weight:650;cursor:pointer}
    button:hover{background:#263b92}
    a{color:#3049ac}
    :focus-visible{outline:3px solid #5364d5;outline-offset:3px}
    p[role=alert]{color:#93232e}
";

/// Admin pages can be merged into the server router. A HTTPS reverse proxy
/// is required for browsers to send the Secure admin cookies.
pub fn routes(admin: Admin) -> Router {
    routes_with_landing(admin, None)
}

/// Use a portal landing route when embedding the browser in the telemetry server.
pub fn routes_with_landing(admin: Admin, landing: Option<&'static str>) -> Router {
    Router::new()
        .route(
            "/admin",
            get(move |state, headers| overview(state, headers, landing)),
        )
        .route(
            "/admin/account",
            get(|state, headers| overview(state, headers, None)),
        )
        .route("/admin/login", get(login_form).post(login))
        .route("/admin/logout", post(logout))
        .layer(DefaultBodyLimit::max(4_096))
        .layer(middleware::from_fn(security_headers))
        .with_state(admin)
}

async fn security_headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP),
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

async fn login_form(State(admin): State<Admin>) -> Response {
    login_page(StatusCode::OK, None, admin.requires_totp())
}

#[derive(Deserialize)]
struct LoginForm {
    password: String,
    totp: Option<String>,
    csrf: String,
}

async fn login(
    State(admin): State<Admin>,
    headers: HeaderMap,
    form: Result<Form<LoginForm>, FormRejection>,
) -> Response {
    let Ok(Form(form)) = form else {
        return invalid_form();
    };
    let Some(challenge) = cookie_secret(&headers, LOGIN_COOKIE) else {
        return invalid_csrf();
    };
    let challenge = hmac::Key::new(hmac::HMAC_SHA256, &challenge);
    if !verify_csrf(&challenge, LOGIN_CSRF_CONTEXT, &form.csrf) {
        return invalid_csrf();
    }
    match admin.login(form.password, form.totp).await {
        Ok(LoginResult::Authorized(token)) => {
            let mut response = Redirect::to("/admin").into_response();
            set_cookie(
                response.headers_mut(),
                SESSION_COOKIE,
                &encode_hex(&token),
                SESSION_TTL_SECONDS,
            );
            set_cookie(response.headers_mut(), LOGIN_COOKIE, "", 0);
            response
        }
        Ok(LoginResult::Denied) => {
            let requires_totp = admin.requires_totp();
            let message = if requires_totp {
                "Incorrect sign-in credentials."
            } else {
                "Incorrect password."
            };
            login_page(StatusCode::UNAUTHORIZED, Some(message), requires_totp)
        }
        Ok(LoginResult::Limited(remaining)) => {
            let mut response = login_page(
                StatusCode::TOO_MANY_REQUESTS,
                Some("Too many sign-in attempts. Try again shortly."),
                admin.requires_totp(),
            );
            if let Ok(value) = HeaderValue::from_str(&remaining.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, value);
            }
            response
        }
        Err(_) => unavailable(),
    }
}

async fn overview(
    State(admin): State<Admin>,
    headers: HeaderMap,
    landing: Option<&'static str>,
) -> Response {
    match admin.authenticate(&headers).await {
        Ok(Some(_)) if landing.is_some() => Redirect::to(landing.unwrap()).into_response(),
        Ok(Some(session)) => page(
            "Telemetry administration",
            &format!(
                "<p><a href=\"/admin/applications\">Back to Apps</a></p><form method=\"post\" action=\"/admin/logout\"><input type=\"hidden\" name=\"csrf\" value=\"{}\"><button type=\"submit\">Sign out</button></form><p><a href=\"/\">Corresponding source</a></p>",
                session.csrf_token()
            ),
        )
        .into_response(),
        Ok(None) => Redirect::to("/admin/login").into_response(),
        Err(_) => unavailable(),
    }
}

#[derive(Deserialize)]
struct LogoutForm {
    csrf: String,
}

async fn logout(
    State(admin): State<Admin>,
    headers: HeaderMap,
    form: Result<Form<LogoutForm>, FormRejection>,
) -> Response {
    let Ok(Form(form)) = form else {
        return invalid_form();
    };
    let session = match admin.authenticate(&headers).await {
        Ok(Some(session)) => session,
        Ok(None) => {
            return (StatusCode::UNAUTHORIZED, "Administrator session required.").into_response()
        }
        Err(_) => return unavailable(),
    };
    if !session.verify_csrf(&form.csrf) {
        return invalid_csrf();
    }
    if admin.logout(session).await.is_err() {
        return unavailable();
    }
    let mut response = Redirect::to("/admin/login").into_response();
    set_cookie(response.headers_mut(), SESSION_COOKIE, "", 0);
    response
}

fn login_page(status: StatusCode, error: Option<&'static str>, requires_totp: bool) -> Response {
    let Ok(challenge) = generate_secret() else {
        return unavailable();
    };
    let key = hmac::Key::new(hmac::HMAC_SHA256, &challenge);
    let csrf = token_for(&key, LOGIN_CSRF_CONTEXT);
    let error = error.map_or_else(String::new, |error| {
        format!("<p role=\"alert\">{error}</p>")
    });
    let second_factor = if requires_totp {
        "<label for=\"totp\">Authenticator code</label><input id=\"totp\" name=\"totp\" type=\"text\" inputmode=\"numeric\" autocomplete=\"one-time-code\" pattern=\"[0-9]{6}\" maxlength=\"6\" required>"
    } else {
        ""
    };
    let content = format!(
        "{error}<form method=\"post\" action=\"/admin/login\"><input type=\"hidden\" name=\"csrf\" value=\"{csrf}\"><label for=\"password\">Password</label><input id=\"password\" name=\"password\" type=\"password\" autocomplete=\"current-password\" required>{second_factor}<button type=\"submit\">Sign in</button></form>"
    );
    let mut response = (status, page("Administrator sign-in", &content)).into_response();
    set_cookie(
        response.headers_mut(),
        LOGIN_COOKIE,
        &encode_hex(&challenge),
        LOGIN_CHALLENGE_SECONDS,
    );
    response
}

fn page(heading: &'static str, content: &str) -> Html<String> {
    Html(format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><title>{heading}</title><style>{STYLES}</style></head><body><main><span class=\"brand\">Telemetrics</span><h1>{heading}</h1>{content}</main></body></html>"
    ))
}

fn invalid_csrf() -> Response {
    (
        StatusCode::FORBIDDEN,
        "Invalid form token. Reload the page and try again.",
    )
        .into_response()
}

fn invalid_form() -> Response {
    (StatusCode::BAD_REQUEST, "Invalid admin form.").into_response()
}

fn unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "Administration is temporarily unavailable.",
    )
        .into_response()
}

pub(super) fn session_cookie(headers: &HeaderMap) -> Option<Secret> {
    cookie_secret(headers, SESSION_COOKIE)
}

fn cookie_secret(headers: &HeaderMap, name: &str) -> Option<Secret> {
    let mut secret = None;
    for header in headers.get_all(header::COOKIE) {
        let header = header.to_str().ok()?;
        for entry in header.split(';') {
            let Some((key, value)) = entry.trim().split_once('=') else {
                continue;
            };
            if key == name {
                if secret.is_some() {
                    return None;
                }
                secret = Some(decode_hex(value)?);
            }
        }
    }
    secret
}

fn set_cookie(headers: &mut HeaderMap, name: &str, value: &str, max_age: u64) {
    let cookie =
        format!("{name}={value}; Path=/; Max-Age={max_age}; Secure; HttpOnly; SameSite=Strict");
    let mut cookie =
        HeaderValue::from_str(&cookie).expect("names and values are safe cookie ASCII");
    cookie.set_sensitive(true);
    headers.append(header::SET_COOKIE, cookie);
}
