use crate::{
    analysis::{read_output, Query},
    Scope,
};
use serde::Deserialize;
use serde_json::Value;
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

const MAX_REMOTE_OUTPUT: usize = 48 * 1024;
const REMOTE_ERROR: &str =
    "The configured telemetry request failed. Check the endpoint, credentials and cache.";

pub struct RemoteScope {
    pub endpoint: String,
    pub token_file: PathBuf,
    pub allow_insecure_loopback: bool,
    pub executable: PathBuf,
}

pub fn valid_cursor(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub fn run(scope: &Scope, query: Query) -> Result<Value, &'static str> {
    let remote = scope
        .remote
        .as_ref()
        .ok_or("Remote telemetry tools are disabled.")?;
    let (command, timeout) = build_command(scope, remote, &query)?;
    let output = read_output(command, timeout, MAX_REMOTE_OUTPUT).map_err(|_| REMOTE_ERROR)?;
    validate_output(&query, &output)
}

fn build_command(
    scope: &Scope,
    remote: &RemoteScope,
    query: &Query,
) -> Result<(Command, Duration), &'static str> {
    let mut command = Command::new(&remote.executable);
    let timeout = match query {
        Query::Sync => {
            command
                .arg("sync")
                .arg("--json")
                // Leave time after the CLI work deadline for lease release
                // and normal process shutdown before the hard timeout.
                .arg("--deadline-seconds")
                .arg("48")
                .arg("--cache")
                .arg(&scope.cache);
            Duration::from_secs(60)
        }
        Query::ListErrors { after } => {
            command.arg("errors");
            if let Some(after) = after {
                if !valid_cursor(after) {
                    return Err("Invalid error-group cursor");
                }
                command.arg("--after").arg(after);
            }
            Duration::from_secs(15)
        }
        _ => return Err(REMOTE_ERROR),
    };
    command
        .arg("--app")
        .arg(&scope.app)
        .arg("--endpoint")
        .arg(&remote.endpoint)
        .arg("--token-file")
        .arg(&remote.token_file)
        .env_clear();
    if let Some(value) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", value);
    }
    if remote.allow_insecure_loopback {
        command.arg("--allow-insecure-loopback");
    }
    Ok((command, timeout))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncReceipt {
    files: usize,
    through_id: i64,
    downloaded: usize,
}

fn validate_output(query: &Query, output: &[u8]) -> Result<Value, &'static str> {
    let json: Value = serde_json::from_slice(output).map_err(|_| REMOTE_ERROR)?;
    match query {
        Query::Sync => {
            let receipt: SyncReceipt =
                serde_json::from_value(json.clone()).map_err(|_| REMOTE_ERROR)?;
            if receipt.files > 100_000
                || receipt.through_id < 0
                || receipt.downloaded > receipt.files
                || (receipt.files > 0 && receipt.through_id == 0)
            {
                return Err(REMOTE_ERROR);
            }
        }
        Query::ListErrors { .. } => {
            // The sibling CLI validates every group, known value and cursor
            // against its typed read-API response before writing JSON.
            if !json.as_object().is_some_and(|fields| {
                fields.len() == 2
                    && fields.contains_key("errors")
                    && fields.contains_key("next_after")
            }) || !json["errors"]
                .as_array()
                .is_some_and(|groups| groups.len() <= 128)
                || !(json["next_after"].is_null()
                    || json["next_after"].as_str().is_some_and(valid_cursor))
            {
                return Err(REMOTE_ERROR);
            }
        }
        _ => return Err(REMOTE_ERROR),
    }
    Ok(json)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_a_configured_sibling_gets_owner_parameters() {
        let scope = Scope {
            app: "fixture.app".into(),
            cache: "/owner/cache".into(),
            analysis_executable: "/owner/telemetry-analysis".into(),
            remote: Some(RemoteScope {
                endpoint: "https://example.test/telemetry".into(),
                token_file: "/owner/key".into(),
                executable: "/owner/telemetryctl".into(),
                allow_insecure_loopback: false,
            }),
        };
        let remote = scope.remote.as_ref().unwrap();
        let (sync, timeout) = build_command(&scope, remote, &Query::Sync).unwrap();
        assert_eq!(sync.get_program(), "/owner/telemetryctl");
        assert_eq!(timeout, Duration::from_secs(60));
        let arguments: Vec<_> = sync.get_args().map(|arg| arg.to_str().unwrap()).collect();
        assert_eq!(
            arguments,
            [
                "sync",
                "--json",
                "--deadline-seconds",
                "48",
                "--cache",
                "/owner/cache",
                "--app",
                "fixture.app",
                "--endpoint",
                "https://example.test/telemetry",
                "--token-file",
                "/owner/key",
            ]
        );
        assert!(build_command(
            &scope,
            remote,
            &Query::ListErrors {
                after: Some("/other".into())
            }
        )
        .is_err());
    }

    #[test]
    fn bounds_remote_receipts() {
        let receipt = json!({"files":2,"through_id":10,"downloaded":1});
        assert!(validate_output(&Query::Sync, &serde_json::to_vec(&receipt).unwrap()).is_ok());
        let extra = json!({"files":2,"through_id":10,"downloaded":1,"token":"synthetic"});
        assert!(validate_output(&Query::Sync, &serde_json::to_vec(&extra).unwrap()).is_err());
        let error_query = Query::ListErrors { after: None };
        assert!(validate_output(&error_query, br#"{"errors":[],"next_after":null}"#).is_ok());
        assert!(validate_output(&error_query, br#"{"errors":[],"next_after":"invalid"}"#).is_err());
    }
}
