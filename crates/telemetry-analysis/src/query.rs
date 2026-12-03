use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const MAX_REQUEST: usize = 2 * 1024 * 1024;
const MAX_OUTPUT: u64 = 128 * 1024;
const MAX_EXPORT_OUTPUT: u64 = 2 * 1024 * 1024;

#[derive(Serialize)]
pub struct Request<'a> {
    pub app: &'a str,
    pub paths: &'a [PathBuf],
    pub from_ms: i64,
    pub to_ms: i64,
    pub versions: Option<&'a [String; 2]>,
    pub release_filter: Option<&'a str>,
    pub category_filter: Option<telemetry_schema::Category>,
    pub performance: bool,
    pub workflow: bool,
    pub export: Option<ExportFormat>,
    pub parquet_destination: Option<&'a Path>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ExportFormat {
    Csv,
    Jsonl,
}

impl ExportFormat {
    pub fn empty_output(self) -> Vec<u8> {
        match self {
            Self::Csv => b"app_id,app_version,signal,received_at_unix_ms,occurred_at_unix_nano,platform,sdk_version,schema_version,category,event_type,severity_number\r\n".to_vec(),
            Self::Jsonl => Vec::new(),
        }
    }
}

#[derive(Deserialize, Serialize)]
pub struct Row {
    app_version: Option<String>,
    signal: String,
    records: u64,
    diagnostic_errors: u64,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Performance {
    span_samples: u64,
    p50_ms: Option<f64>,
    p95_ms: Option<f64>,
    mean_ms: Option<f64>,
    max_ms: Option<f64>,
}

pub fn execute_performance(
    mut request: Request<'_>,
    deadline: Instant,
) -> Result<Performance, String> {
    request.performance = true;
    let bytes = worker(request, MAX_OUTPUT, deadline)?;
    let result: Performance =
        serde_json::from_slice(&bytes).map_err(|_| "invalid local performance result")?;
    let statistics = [result.p50_ms, result.p95_ms, result.mean_ms, result.max_ms];
    let valid = if result.span_samples == 0 {
        statistics.into_iter().all(|statistic| statistic.is_none())
    } else {
        statistics
            .into_iter()
            .all(|statistic| statistic.is_some_and(|value| value.is_finite() && value >= 0.0))
    };
    if !valid {
        return Err("invalid local performance result".into());
    }
    Ok(result)
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Workflow {
    observed_starts: u64,
    observed_steps: u64,
    observed_ends: u64,
    end_outcomes: EndOutcomes,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EndOutcomes {
    complete: u64,
    cancelled: u64,
    failed: u64,
    timeout: u64,
}

pub fn execute_workflow(mut request: Request<'_>, deadline: Instant) -> Result<Workflow, String> {
    request.workflow = true;
    let bytes = worker(request, MAX_OUTPUT, deadline)?;
    let result: Workflow =
        serde_json::from_slice(&bytes).map_err(|_| "invalid local workflow result")?;
    let end = &result.end_outcomes;
    let classified = [end.complete, end.cancelled, end.failed, end.timeout]
        .into_iter()
        .try_fold(0u64, u64::checked_add);
    if !classified.is_some_and(|count| count <= result.observed_ends) {
        return Err("invalid local workflow result".into());
    }
    Ok(result)
}

pub fn empty_result(versions: Option<&[String; 2]>) -> Vec<Row> {
    versions
        .into_iter()
        .flatten()
        .flat_map(|version| {
            ["logs", "metrics", "traces"].map(|signal| Row {
                app_version: Some(version.clone()),
                signal: signal.into(),
                records: 0,
                diagnostic_errors: 0,
            })
        })
        .collect()
}

pub fn execute(request: Request<'_>, deadline: Instant) -> Result<Vec<Row>, String> {
    let bytes = worker(request, MAX_OUTPUT, deadline)?;
    let result: Vec<Row> =
        serde_json::from_slice(&bytes).map_err(|_| "invalid local analysis result")?;
    if result.len() > 200
        || result.iter().any(|row| {
            !matches!(row.signal.as_str(), "logs" | "metrics" | "traces")
                || row.diagnostic_errors > row.records
                || row
                    .app_version
                    .as_deref()
                    .is_some_and(|version| !crate::version_label(version))
        })
    {
        return Err("invalid local analysis result".into());
    }
    Ok(result)
}

pub fn execute_export(
    mut request: Request<'_>,
    format: ExportFormat,
    deadline: Instant,
) -> Result<Vec<u8>, String> {
    request.export = Some(format);
    worker(request, MAX_EXPORT_OUTPUT, deadline)
}

pub fn execute_parquet<'a>(
    mut request: Request<'a>,
    destination: &'a Path,
    deadline: Instant,
) -> Result<(), String> {
    request.parquet_destination = Some(destination);
    let output = worker(request, MAX_OUTPUT, deadline)?;
    if !output.is_empty() {
        return Err("unexpected Parquet worker output".into());
    }
    Ok(())
}

fn worker(request: Request<'_>, max_output: u64, deadline: Instant) -> Result<Vec<u8>, String> {
    let body = serde_json::to_vec(&request).map_err(|_| "could not encode analysis request")?;
    if body.len() > MAX_REQUEST || Instant::now() >= deadline {
        return Err("analysis request exceeded its input limit or deadline".into());
    }
    let python = match std::env::var_os("TELEMETRY_DUCKDB_PYTHON") {
        Some(path) if PathBuf::from(&path).is_absolute() => path,
        Some(_) => {
            return Err("TELEMETRY_DUCKDB_PYTHON must be an absolute executable path".into())
        }
        None => if cfg!(windows) { "python" } else { "python3" }.into(),
    };
    let mut command = Command::new(python);
    command
        .env_clear()
        .arg("-I")
        .arg("-c")
        .arg(include_str!("duckdb_worker.py"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for name in ["PATH", "SystemRoot"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let mut child = command
        .spawn()
        .map_err(|_| "could not start DuckDB Python")?;
    let mut input = child.stdin.take().expect("piped stdin");
    let output = child.stdout.take().expect("piped stdout");
    let writer = thread::spawn(move || input.write_all(&body));
    let reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        output.take(max_output + 1).read_to_end(&mut bytes)?;
        Ok::<_, std::io::Error>(bytes)
    });
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Ok(status),
            Ok(None) if Instant::now() >= deadline => {
                break Err("local analysis exceeded its time limit")
            }
            Ok(None) if exceeded_process_memory(child.id()) => {
                break Err("local analysis exceeded its process memory limit")
            }
            Ok(None) => thread::sleep(Duration::from_millis(20)),
            Err(_) => break Err("could not wait for DuckDB"),
        }
    };
    if status.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    let wrote = writer.join().ok().and_then(Result::ok).is_some();
    let bytes = reader
        .join()
        .map_err(|_| "could not read analysis output")?
        .map_err(|_| "could not read analysis output")?;
    match status?.code() {
        Some(0) if wrote && bytes.len() as u64 <= max_output => {}
        Some(12) => return Err("install DuckDB in the selected Python environment".into()),
        Some(15) => {
            return Err("analysis result exceeded its group limit; narrow the time range".into())
        }
        Some(16) => {
            return Err("export exceeded its row or byte limit; narrow the time range".into())
        }
        _ => return Err("local DuckDB analysis failed or exceeded its output limit".into()),
    }
    Ok(bytes)
}

#[cfg(target_os = "linux")]
fn exceeded_process_memory(pid: u32) -> bool {
    const MAX_RESIDENT_KIB: u64 = 512 * 1024;
    let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status")) else {
        return false;
    };
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.split_ascii_whitespace().next())
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|resident_kib| resident_kib > MAX_RESIDENT_KIB)
}

#[cfg(not(target_os = "linux"))]
fn exceeded_process_memory(_pid: u32) -> bool {
    false
}
