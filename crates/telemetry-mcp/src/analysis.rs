use crate::Scope;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(60);
const MAX_ANALYSIS_BYTES: usize = 40 * 1024;
const ANALYSIS_ERROR: &str =
    "Local telemetry analysis failed. Verify the cache and DuckDB installation.";
const ANALYSIS_TIME_LIMIT: &str = "Local telemetry analysis reached its time limit.";

#[derive(Debug, PartialEq, Eq)]
pub enum Query {
    ListApps,
    Schema,
    Sync,
    ListErrors {
        after: Option<String>,
    },
    Performance {
        release: Option<String>,
        from_ms: Option<u64>,
        to_ms: Option<u64>,
    },
    Workflow {
        release: Option<String>,
        from_ms: Option<u64>,
        to_ms: Option<u64>,
    },
    Summary {
        from_ms: Option<u64>,
        to_ms: Option<u64>,
    },
    Compare {
        baseline: String,
        release: String,
        from_ms: Option<u64>,
        to_ms: Option<u64>,
    },
}

impl Query {
    pub fn time_range(&self) -> (Option<u64>, Option<u64>) {
        match self {
            Self::ListApps | Self::Schema | Self::Sync | Self::ListErrors { .. } => (None, None),
            Self::Summary { from_ms, to_ms }
            | Self::Performance { from_ms, to_ms, .. }
            | Self::Workflow { from_ms, to_ms, .. }
            | Self::Compare { from_ms, to_ms, .. } => (*from_ms, *to_ms),
        }
    }

    fn command(&self, scope: &Scope) -> Command {
        let mut command = Command::new(&scope.analysis_executable);
        match self {
            Self::ListApps | Self::Schema | Self::Sync | Self::ListErrors { .. } => {
                unreachable!("only local analysis queries use this child")
            }
            Self::Performance { release, .. } | Self::Workflow { release, .. } => {
                command.arg(if matches!(self, Self::Performance { .. }) {
                    "performance"
                } else {
                    "workflow"
                });
                if let Some(release) = release {
                    command.arg("--release").arg(release);
                }
                &mut command
            }
            Self::Summary { .. } => command.arg("summary"),
            Self::Compare {
                baseline, release, ..
            } => command
                .arg("compare")
                .arg("--baseline")
                .arg(baseline)
                .arg("--release")
                .arg(release),
        };
        command
            .arg("--app")
            .arg(&scope.app)
            .arg("--cache")
            .arg(&scope.cache);
        let (from_ms, to_ms) = self.time_range();
        if let Some(from_ms) = from_ms {
            command.arg("--from-ms").arg(from_ms.to_string());
        }
        if let Some(to_ms) = to_ms {
            command.arg("--to-ms").arg(to_ms.to_string());
        }
        command.env_clear();
        for name in [
            "PATH",
            "SystemRoot",
            "TEMP",
            "TMP",
            "TMPDIR",
            "TELEMETRY_DUCKDB_PYTHON",
        ] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        command
    }
}

pub fn run(scope: &Scope, query: Query) -> Result<Value, &'static str> {
    match query {
        Query::ListApps => return Ok(json!({"apps": [scope.app]})),
        Query::Schema => {
            let registry: Value =
                serde_json::from_str(include_str!("../../../schemas/registry-v1.json"))
                    .map_err(|_| "Could not read the built-in telemetry schema.")?;
            return Ok(json!({"version": 1, "events": registry}));
        }
        Query::Sync | Query::ListErrors { .. } => return crate::remote::run(scope, query),
        _ => {}
    }
    let output = read_output(query.command(scope), DEADLINE, MAX_ANALYSIS_BYTES)?;
    check_result(&scope.app, &query, &output)
}

pub(super) fn read_output(
    mut command: Command,
    timeout: Duration,
    maximum_bytes: usize,
) -> Result<Vec<u8>, &'static str> {
    let deadline = Instant::now() + timeout;
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| ANALYSIS_ERROR)?;
    let stdout = child.stdout.take().expect("piped analysis stdout");
    let (sender, receiver) = mpsc::sync_channel(1);
    let reading = thread::Builder::new()
        .name("telemetry-mcp-analysis-output".into())
        .spawn(move || {
            let mut output = Vec::new();
            let result = stdout
                .take((maximum_bytes + 1) as u64)
                .read_to_end(&mut output)
                .map(|_| output);
            let _ = sender.send(result);
        });
    let outcome = (|| {
        reading.map_err(|_| ANALYSIS_ERROR)?;
        let output = receiver
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|error| match error {
                mpsc::RecvTimeoutError::Timeout => ANALYSIS_TIME_LIMIT,
                mpsc::RecvTimeoutError::Disconnected => ANALYSIS_ERROR,
            })?
            .map_err(|_| ANALYSIS_ERROR)?;
        if output.len() > maximum_bytes {
            return Err(ANALYSIS_ERROR);
        }
        loop {
            if let Some(exit) = child.try_wait().map_err(|_| ANALYSIS_ERROR)? {
                return if exit.success() {
                    Ok(output)
                } else {
                    Err(ANALYSIS_ERROR)
                };
            }
            if Instant::now() >= deadline {
                return Err(ANALYSIS_TIME_LIMIT);
            }
            thread::sleep(Duration::from_millis(10));
        }
    })();
    if outcome.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    outcome
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Output {
    app_id: String,
    through_id: u64,
    files: u64,
    rows: Vec<Aggregate>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Aggregate {
    app_version: Option<String>,
    signal: String,
    records: u64,
    diagnostic_errors: u64,
}

pub enum Projection {
    Full,
    Releases,
    Counts {
        release: Option<String>,
        signal: Option<&'static str>,
    },
    DiagnosticErrors {
        release: Option<String>,
    },
}

impl Projection {
    pub fn render(self, result: Value) -> Result<Value, &'static str> {
        if matches!(self, Self::Full) {
            return Ok(result);
        }
        let output: Output = serde_json::from_value(result).map_err(|_| ANALYSIS_ERROR)?;
        let mut projected = json!({
            "app_id": output.app_id,
            "through_id": output.through_id,
            "files": output.files,
        });
        match self {
            Self::Full => unreachable!("full projection was handled above"),
            Self::Releases => {
                let releases: std::collections::BTreeSet<_> = output
                    .rows
                    .into_iter()
                    .filter_map(|row| row.app_version)
                    .collect();
                projected["releases"] = json!(releases);
            }
            Self::Counts { release, signal } => {
                let counts: Vec<_> = select(output.rows, release.as_deref(), signal).collect();
                projected["rows"] = json!(counts);
            }
            Self::DiagnosticErrors { release } => {
                let rows: Vec<_> = select(output.rows, release.as_deref(), Some("logs"))
                    .map(|row| {
                        json!({
                            "app_version": row.app_version,
                            "observed_logs": row.records,
                            "diagnostic_errors": row.diagnostic_errors,
                        })
                    })
                    .collect();
                projected["rows"] = json!(rows);
            }
        }
        Ok(projected)
    }
}

fn select<'a>(
    rows: Vec<Aggregate>,
    release: Option<&'a str>,
    signal: Option<&'static str>,
) -> impl Iterator<Item = Aggregate> + 'a {
    rows.into_iter().filter(move |row| {
        release.is_none_or(|release| row.app_version.as_deref() == Some(release))
            && signal.is_none_or(|signal| row.signal == signal)
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PerformanceOutput {
    app_id: String,
    through_id: u64,
    files: u64,
    span_samples: u64,
    p50_ms: Option<f64>,
    p95_ms: Option<f64>,
    mean_ms: Option<f64>,
    max_ms: Option<f64>,
}

fn check_performance(app_id: &str, json: &Value) -> Result<(), &'static str> {
    const STATS: [&str; 4] = ["p50_ms", "p95_ms", "mean_ms", "max_ms"];
    if STATS.iter().any(|field| json.get(field).is_none()) {
        return Err(ANALYSIS_ERROR);
    }
    let result: PerformanceOutput =
        serde_json::from_value(json.clone()).map_err(|_| ANALYSIS_ERROR)?;
    if result.app_id != app_id
        || result.files > result.through_id
        || (result.files == 0 && result.span_samples != 0)
    {
        return Err(ANALYSIS_ERROR);
    }
    match (
        result.span_samples,
        result.p50_ms,
        result.p95_ms,
        result.mean_ms,
        result.max_ms,
    ) {
        (0, None, None, None, None) => Ok(()),
        (samples, Some(p50), Some(p95), Some(mean), Some(max))
            if samples > 0
                && [p50, p95, mean, max].into_iter().all(|value| {
                    value.is_finite() && value >= 0.0 && value <= u64::MAX as f64 / 1_000_000.0
                })
                && p50 <= p95
                && p95 <= max
                && mean <= max * (1.0 + 1e-10) =>
        {
            Ok(())
        }
        _ => Err(ANALYSIS_ERROR),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkflowOutput {
    app_id: String,
    through_id: u64,
    files: u64,
    observed_starts: u64,
    observed_steps: u64,
    observed_ends: u64,
    end_outcomes: EndOutcomes,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EndOutcomes {
    complete: u64,
    cancelled: u64,
    failed: u64,
    timeout: u64,
}

fn check_workflow(app_id: &str, json: &Value) -> Result<(), &'static str> {
    let output: WorkflowOutput =
        serde_json::from_value(json.clone()).map_err(|_| ANALYSIS_ERROR)?;
    let end = output.end_outcomes;
    let classified = [end.complete, end.cancelled, end.failed, end.timeout]
        .into_iter()
        .try_fold(0u64, u64::checked_add);
    if output.app_id != app_id
        || output.files > output.through_id
        || (output.files == 0
            && [
                output.observed_starts,
                output.observed_steps,
                output.observed_ends,
            ]
            .iter()
            .any(|count| *count > 0))
        || !classified.is_some_and(|count| count <= output.observed_ends)
    {
        return Err(ANALYSIS_ERROR);
    }
    Ok(())
}

fn check_result(app_id: &str, query: &Query, output: &[u8]) -> Result<Value, &'static str> {
    let json: Value = serde_json::from_slice(output).map_err(|_| ANALYSIS_ERROR)?;
    if matches!(query, Query::Performance { .. }) {
        check_performance(app_id, &json)?;
        return Ok(json);
    }
    if matches!(query, Query::Workflow { .. }) {
        check_workflow(app_id, &json)?;
        return Ok(json);
    }
    let typed: Output = serde_json::from_value(json.clone()).map_err(|_| ANALYSIS_ERROR)?;
    let max_rows = match query {
        Query::Summary { .. } => 200,
        Query::Compare { .. } => 6,
        _ => return Err(ANALYSIS_ERROR),
    };
    if typed.app_id != app_id
        || typed.rows.len() > max_rows
        || (typed.through_id == 0 && typed.files != 0)
    {
        return Err(ANALYSIS_ERROR);
    }
    let mut seen = std::collections::BTreeSet::new();
    for row in &typed.rows {
        let version = row.app_version.as_deref();
        let version_ok = match query {
            Query::Summary { .. } => {
                version.is_none_or(|version| crate::valid_id(version, 128, true))
            }
            Query::Compare {
                baseline, release, ..
            } => version.is_some_and(|version| version == baseline || version == release),
            _ => return Err(ANALYSIS_ERROR),
        };
        if !version_ok
            || !matches!(row.signal.as_str(), "logs" | "metrics" | "traces")
            || row.diagnostic_errors > row.records
            || !seen.insert((version, row.signal.as_str()))
        {
            return Err(ANALYSIS_ERROR);
        }
    }
    Ok(json)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[cfg(unix)]
    #[test]
    fn child_stdout_is_bounded_and_stderr_is_not_disclosed() {
        let mut valid = Command::new("/bin/sh");
        valid.args(["-c", "printf '{}'; printf 'private diagnostic' >&2"]);
        assert_eq!(
            read_output(valid, DEADLINE, MAX_ANALYSIS_BYTES).unwrap(),
            b"{}"
        );

        let mut excessive = Command::new("/bin/sh");
        excessive.args([
            "-c",
            r#"i=0; while [ "$i" -lt 8192 ]; do printf '%s' '0123456789'; i=$((i + 1)); done"#,
        ]);
        assert_eq!(
            read_output(excessive, DEADLINE, MAX_ANALYSIS_BYTES),
            Err(ANALYSIS_ERROR)
        );
    }

    #[test]
    fn checks_performance_scope_counts_nullability_and_duration_ranges() {
        let query = Query::Performance {
            release: None,
            from_ms: None,
            to_ms: None,
        };
        let empty = json!({
            "app_id": "example.app", "through_id": 3, "files": 0, "span_samples": 0,
            "p50_ms": null, "p95_ms": null, "mean_ms": null, "max_ms": null
        });
        let measured = json!({
            "app_id": "example.app", "through_id": 3, "files": 2, "span_samples": 9,
            "p50_ms": 3.0, "p95_ms": 4.0, "mean_ms": 3.8, "max_ms": 4.1
        });
        let check = |value: &Value| {
            check_result("example.app", &query, &serde_json::to_vec(value).unwrap())
        };
        assert!(check(&empty).is_ok());
        assert!(check(&measured).is_ok());
        for (field, value) in [
            ("app_id", json!("another.app")),
            ("span_samples", json!(0)),
            ("files", json!(0)),
            ("files", json!(4)),
            ("p50_ms", json!(-0.1)),
            ("p50_ms", json!(4.05)),
            ("p95_ms", json!(4.2)),
            ("mean_ms", json!(5)),
            ("max_ms", json!(null)),
            ("raw_event", json!("private")),
        ] {
            let mut invalid = measured.clone();
            invalid[field] = value;
            assert!(check(&invalid).is_err(), "accepted invalid {field}");
        }
        let mut missing = empty;
        missing.as_object_mut().unwrap().remove("mean_ms");
        assert!(check(&missing).is_err());
    }

    #[test]
    fn checks_workflow_counts_and_excludes_all_event_identifiers() {
        let query = Query::Workflow {
            release: None,
            from_ms: None,
            to_ms: None,
        };
        let report = json!({
            "app_id":"fixture.app","through_id":1,"files":1,
            "observed_starts":3,"observed_steps":1,"observed_ends":2,
            "end_outcomes":{"complete":1,"cancelled":0,"failed":0,"timeout":0}
        });
        let check = |value: &Value| {
            check_result("fixture.app", &query, &serde_json::to_vec(value).unwrap())
        };
        assert!(check(&report).is_ok());
        for (field, invalid) in [
            ("app_id", json!("other.app")),
            ("files", json!(0)),
            ("files", json!(2)),
            ("observed_steps", json!(-1)),
            ("observed_ends", json!(0)),
            ("workflow_id", json!("discard")),
            ("session_id", json!("discard")),
            (
                "end_outcomes",
                json!({"complete":1,"cancelled":0,"failed":0,"timeout":0,"unknown":0}),
            ),
            (
                "end_outcomes",
                json!({"complete":u64::MAX,"cancelled":2,"failed":0,"timeout":0}),
            ),
        ] {
            let mut corrupted = report.clone();
            corrupted[field] = invalid;
            assert!(check(&corrupted).is_err(), "accepted invalid {field}");
        }
    }

    #[test]
    fn analysis_command_passes_no_external_tool_arguments() {
        let scope = Scope {
            app: "example.app".into(),
            cache: std::path::PathBuf::from("/fixed/cache"),
            analysis_executable: std::path::PathBuf::from("/fixed/bin/telemetry-analysis"),
            remote: None,
        };
        let query = Query::Performance {
            release: Some("1.2.3+build".into()),
            from_ms: Some(123),
            to_ms: Some(789),
        };
        let command = query.command(&scope);
        assert_eq!(command.get_program(), "/fixed/bin/telemetry-analysis");
        let strings: Vec<_> = command
            .get_args()
            .map(|arg| arg.to_str().unwrap())
            .collect();
        assert_eq!(
            strings,
            [
                "performance",
                "--release",
                "1.2.3+build",
                "--app",
                "example.app",
                "--cache",
                "/fixed/cache",
                "--from-ms",
                "123",
                "--to-ms",
                "789",
            ]
        );
    }

    #[test]
    fn only_returns_fixed_aggregate_fields_for_the_configured_application() {
        let query = Query::Summary {
            from_ms: None,
            to_ms: None,
        };
        let mut output = json!({
            "app_id": "example.app",
            "through_id": 1,
            "files": 1,
            "rows": [{
                "app_version": "1.0.0",
                "signal": "logs",
                "records": 4,
                "diagnostic_errors": 1
            }]
        });
        assert!(check_result("example.app", &query, &serde_json::to_vec(&output).unwrap()).is_ok());
        assert!(check_result("other.app", &query, &serde_json::to_vec(&output).unwrap()).is_err());
        output["rows"][0]["message"] = json!("synthetic event data");
        assert!(
            check_result("example.app", &query, &serde_json::to_vec(&output).unwrap()).is_err()
        );
    }
}
