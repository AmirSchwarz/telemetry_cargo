use crate::sync::{api_url, read_bounded, ScopedClient};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::error::Error;
use std::path::Path;
use std::time::Duration;

const PAGE_SIZE: usize = 128;
const MAX_PAGE_BYTES: u64 = 48 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Page {
    errors: Vec<ErrorGroup>,
    next_after: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ErrorGroup {
    fingerprint: String,
    status: Status,
    highest_severity: Severity,
    count: u64,
    first_occurred_at_unix_ms: u64,
    last_occurred_at_unix_ms: u64,
    last_received_at_unix_ms: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    New,
    Acknowledged,
    Investigating,
    Resolved,
    Returning,
    Ignored,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Severity {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
    Critical,
    Fatal,
}

pub fn fetch(
    endpoint: &str,
    app: &str,
    token_file: &Path,
    allow_insecure_loopback: bool,
    after: Option<&str>,
) -> Result<Page, Box<dyn Error>> {
    telemetry_schema::validate_id(app)?;
    let after = after.map(cursor).transpose()?;
    let scoped = ScopedClient::open(
        endpoint,
        token_file,
        allow_insecure_loopback,
        Duration::from_secs(8),
    )?;
    let mut url = api_url(&scoped.endpoint, ["errors"]);
    url.query_pairs_mut().append_pair("app", app);
    if let Some(after) = &after {
        url.query_pairs_mut().append_pair("after", after);
    }
    let response = scoped.client.get(url).bearer_auth(&scoped.token).send()?;
    if response.status() != StatusCode::OK {
        return Err(format!(
            "error-group API returned HTTP {}",
            response.status().as_u16()
        )
        .into());
    }
    let page: Page = serde_json::from_slice(&read_bounded(response, MAX_PAGE_BYTES)?)
        .map_err(|_| "invalid error-group page")?;
    validate(&page, after.as_deref(), &scoped.token)?;
    Ok(page)
}

fn cursor(value: &str) -> Result<String, &'static str> {
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("invalid error-group cursor");
    }
    Ok(value.to_ascii_lowercase())
}

fn validate(page: &Page, after: Option<&str>, token: &str) -> Result<(), &'static str> {
    if page.errors.len() > PAGE_SIZE {
        return Err("error-group page exceeds row limit");
    }
    let mut previous = after.unwrap_or("");
    for group in &page.errors {
        if cursor(&group.fingerprint)? != group.fingerprint
            || group.fingerprint.as_str() <= previous
            || group.fingerprint.eq_ignore_ascii_case(token)
            || group.count == 0
            || group.first_occurred_at_unix_ms > group.last_occurred_at_unix_ms
            || group.last_occurred_at_unix_ms > group.last_received_at_unix_ms
        {
            return Err("invalid error-group summary");
        }
        previous = &group.fingerprint;
    }
    if let Some(next) = &page.next_after {
        if page.errors.len() != PAGE_SIZE || next != previous {
            return Err("invalid next error-group cursor");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn group(fingerprint: String) -> serde_json::Value {
        json!({
            "fingerprint": fingerprint, "status": "new", "highest_severity": "critical",
            "count": 2, "first_occurred_at_unix_ms": 3, "last_occurred_at_unix_ms": 4,
            "last_received_at_unix_ms": 5,
        })
    }

    #[test]
    fn page_validation_enforces_order_cursor_and_credential_exclusion() {
        let first = format!("{:064x}", 4);
        let token = format!("{:064x}", 5);
        let valid: Page =
            serde_json::from_value(json!({"errors":[group(first.clone())], "next_after":null}))
                .unwrap();
        assert!(validate(&valid, None, &token).is_ok());
        assert!(validate(&valid, Some(&first), &token).is_err());
        let echoed: Page =
            serde_json::from_value(json!({"errors":[group(token.clone())], "next_after":null}))
                .unwrap();
        assert!(validate(&echoed, None, &token).is_err());
        let repeated: Page = serde_json::from_value(
            json!({"errors":[group(first.clone()),group(first)], "next_after":null}),
        )
        .unwrap();
        assert!(validate(&repeated, None, &token).is_err());
        let next = format!("{:064x}", PAGE_SIZE);
        let groups: Vec<_> = (1..=PAGE_SIZE)
            .map(|id| group(format!("{id:064x}")))
            .collect();
        let valid: Page =
            serde_json::from_value(json!({"errors":groups, "next_after":next})).unwrap();
        assert!(validate(&valid, None, "fixture-token").is_ok());
        assert!(cursor("../not-a-cursor").is_err());
    }
}
