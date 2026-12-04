use axum::{
    http::{header, HeaderValue, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::get,
    Router,
};
use std::fmt::Write;

pub const PAGE_END: &str = "</main></div></body></html>";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Section {
    Apps,
    Errors,
    Events,
    Alerts,
    Storage,
    Tokens,
}

impl Section {
    fn path(self) -> &'static str {
        match self {
            Self::Apps => "/admin/applications",
            Self::Errors => "/admin/errors",
            Self::Events => "/admin/events",
            Self::Alerts => "/admin/alerts",
            Self::Storage => "/admin/storage",
            Self::Tokens => "/admin/tokens",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Apps => "Apps",
            Self::Errors => "Errors",
            Self::Events => "Logs &amp; Events",
            Self::Alerts => "Alerts",
            Self::Storage => "Storage",
            Self::Tokens => "Tokens",
        }
    }
}

pub fn routes() -> Router {
    Router::new()
        .route(
            "/admin/ui.css",
            get(async || {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("admin_ui/portal.css"),
                )
            }),
        )
        .route(
            "/admin/ui.js",
            get(async || {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("admin_ui/portal.js"),
                )
            }),
        )
        .layer(axum::middleware::map_response(security_headers))
}

pub async fn security_headers(mut response: Response) -> Response {
    let status = response.status();
    if !response.headers().contains_key(header::CONTENT_TYPE) {
        let message = match status {
            StatusCode::NOT_FOUND => Some("The requested app or record is unavailable."),
            StatusCode::BAD_REQUEST => Some("One or more selections are invalid."),
            StatusCode::SERVICE_UNAVAILABLE => {
                Some("The server could not load this page. Try again shortly.")
            }
            _ => None,
        };
        if let Some(message) = message {
            let mut html = page_start("Unable to load page", Section::Apps, None, &[], &[]);
            write!(html, "<p class=\"notice\" role=\"alert\">{message}</p><p><a href=\"/admin/applications\">Back to Apps</a></p>{PAGE_END}").unwrap();
            response = (status, Html(html)).into_response();
        }
    }
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(
        "default-src 'none'; script-src 'self'; style-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'",
    ));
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

pub fn page_start(
    title: &str,
    section: Section,
    app: Option<&str>,
    app_ids: &[String],
    filters: &[(&str, &str)],
) -> String {
    let title = escape(title);
    let home = Section::Apps.path();
    let mut html = format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><title>{title} · Telemetrics</title>\
         <link rel=\"stylesheet\" href=\"/admin/ui.css\"><script src=\"/admin/ui.js\" defer></script></head>\
         <body><a class=\"skip-link\" href=\"#content\">Skip to content</a><div class=\"portal\">\
         <header class=\"topbar\"><a class=\"brand\" href=\"{home}\">Telemetrics</a>\
         <button type=\"button\" hidden class=\"menu-toggle\" aria-expanded=\"false\" aria-controls=\"navigation\">Menu</button>"
    );
    if !app_ids.is_empty() {
        let path = section.path();
        write!(
            html,
            "<form class=\"app-picker\" action=\"{path}\" method=\"get\" data-auto-filter>"
        )
        .unwrap();
        for (name, value) in filters {
            write!(
                html,
                "<input type=\"hidden\" name=\"{}\" value=\"{}\">",
                escape(name),
                escape(value)
            )
            .unwrap();
        }
        html.push_str("<label for=\"portal-app\">App</label>");
        if app_ids.len() > 8 {
            html.push_str("<input type=\"search\" aria-label=\"Find an app\" placeholder=\"Find an app\" data-app-search hidden>");
        }
        html.push_str("<select id=\"portal-app\" name=\"app\">");
        if app.is_none() {
            html.push_str("<option value=\"\" disabled selected>Select an app</option>");
        }
        for candidate in app_ids {
            let selected = if app == Some(candidate.as_str()) {
                " selected"
            } else {
                ""
            };
            let candidate = escape(candidate);
            write!(
                html,
                "<option value=\"{candidate}\"{selected}>{candidate}</option>"
            )
            .unwrap();
        }
        html.push_str(
            "</select><button class=\"fallback\" type=\"submit\">View app</button></form>",
        );
    }
    html.push_str(
        "</header><nav id=\"navigation\" class=\"sidebar\" aria-label=\"Administration\">",
    );
    let app_query = app
        .map(|id| format!("?app={}", url_encode(id)))
        .unwrap_or_default();
    for item in [
        Section::Apps,
        Section::Errors,
        Section::Events,
        Section::Alerts,
        Section::Storage,
    ] {
        let current = if item == section || (item == Section::Apps && section == Section::Tokens) {
            " aria-current=\"page\""
        } else {
            ""
        };
        write!(
            html,
            "<a href=\"{}{app_query}\"{current}>{}</a>",
            item.path(),
            item.label()
        )
        .unwrap();
    }
    write!(
        html,
        "<a class=\"account\" href=\"/admin/account\">Account</a></nav><main id=\"content\">\
         <h1>{title}</h1>"
    )
    .unwrap();
    html
}

pub fn escape(value: &str) -> String {
    let mut escaped = String::new();
    for ch in value.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

pub fn url_encode(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            write!(encoded, "%{byte:02X}").unwrap();
        }
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selector_retains_filters_and_escapes_values() {
        let html = page_start(
            "Logs & events",
            Section::Events,
            Some("sample.app"),
            &["sample.app".into(), "other.app".into()],
            &[("q", "a & \"b\"")],
        );
        assert!(html.contains("action=\"/admin/events\" method=\"get\" data-auto-filter"));
        assert!(html.contains("name=\"q\" value=\"a &amp; &quot;b&quot;\""));
        assert!(html.contains("value=\"sample.app\" selected"));
        assert!(html.contains("/admin/events?app=sample.app\" aria-current=\"page\""));
        assert!(html.contains("<h1>Logs &amp; events</h1>"));
        assert_eq!(url_encode("a &/☃"), "a%20%26%2F%E2%98%83");
    }
}
