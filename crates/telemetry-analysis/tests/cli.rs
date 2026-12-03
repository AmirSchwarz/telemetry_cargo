use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{SystemTime, UNIX_EPOCH};

const FILE: &str = "archive-00000000000000000001.parquet";

struct Cache(PathBuf);

impl Cache {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "telemetry-analysis-test-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join(".sync.lock"), []).unwrap();
        Self(directory)
    }

    fn manifest(&self, files: Value, through_id: i64) {
        fs::write(
            self.0.join("manifest.json"),
            serde_json::to_vec(&json!({
                "endpoint": "https://example.test/",
                "app_id": "example.app",
                "through_id": through_id,
                "files": files
            }))
            .unwrap(),
        )
        .unwrap();
    }

    fn entry(name: &str, data: &[u8]) -> Value {
        json!({
            "id": 1,
            "name": name,
            "app_id": "example.app",
            "signal": "logs",
            "row_count": 1,
            "min_received_at_unix_ms": 1000,
            "max_received_at_unix_ms": 4000,
            "byte_size": data.len(),
            "blake3": blake3::hash(data).to_hex().to_string()
        })
    }

    fn run(&self, command: &str, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_telemetry-analysis"))
            .arg(command)
            .args(["--app", "example.app", "--cache"])
            .arg(&self.0)
            .args(args)
            .output()
            .unwrap()
    }
}

impl Drop for Cache {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn empty_snapshot_returns_empty_summary_and_zero_release_comparison() {
    let cache = Cache::new();
    cache.manifest(json!([]), 0);
    let summary = decode(cache.run("summary", &[]));
    assert_eq!(summary["files"], 0);
    assert_eq!(summary["rows"], json!([]));
    let comparison = decode(cache.run("compare", &["--baseline", "1.0", "--release", "2.0"]));
    let groups = comparison["rows"].as_array().unwrap();
    assert_eq!(groups.len(), 6);
    assert!(groups.iter().all(|row| row["records"] == 0));
}

#[test]
fn export_requires_explicit_bounds_and_has_a_stable_empty_output() {
    let cache = Cache::new();
    cache.manifest(json!([]), 0);
    let response = cache.run("export", &["--format", "csv"]);
    assert!(!response.status.success());
    assert!(response.stdout.is_empty());

    let csv = cache.run(
        "export",
        &["--format", "csv", "--from-ms", "1", "--to-ms", "2"],
    );
    assert!(csv.status.success());
    assert_eq!(
        String::from_utf8(csv.stdout).unwrap(),
        concat!(
            "app_id,app_version,signal,received_at_unix_ms,occurred_at_unix_nano,",
            "platform,sdk_version,schema_version,category,event_type,severity_number\r\n"
        )
    );
    let jsonl = cache.run(
        "export",
        &["--format", "jsonl", "--from-ms", "1", "--to-ms", "2"],
    );
    assert!(jsonl.status.success());
    assert!(jsonl.stdout.is_empty());
}

#[test]
fn rejects_category_literals_outside_the_telemetry_schema() {
    let cache = Cache::new();
    cache.manifest(json!([]), 0);
    let response = cache.run(
        "export",
        &[
            "--format",
            "csv",
            "--from-ms",
            "1",
            "--to-ms",
            "2",
            "--category",
            "not-a-category",
        ],
    );
    assert!(!response.status.success());
    assert!(response.stdout.is_empty());
    assert!(String::from_utf8_lossy(&response.stderr).contains("invalid category filter"));
}

#[test]
fn empty_performance_result_has_no_latency_statistics() {
    let cache = Cache::new();
    cache.manifest(json!([]), 0);
    assert_eq!(
        decode(cache.run("performance", &[])),
        json!({
            "app_id": "example.app", "through_id": 0, "files": 0,
            "span_samples": 0, "p50_ms": null, "p95_ms": null,
            "mean_ms": null, "max_ms": null
        })
    );
}

#[test]
fn parquet_export_requires_a_new_destination() {
    let cache = Cache::new();
    cache.manifest(json!([]), 0);
    let response = cache.run(
        "export",
        &["--format", "parquet", "--from-ms", "1", "--to-ms", "2"],
    );
    assert!(!response.status.success());
    assert!(response.stdout.is_empty());

    let destination = cache.0.join("existing.parquet");
    fs::write(&destination, b"preserve").unwrap();
    let result = cache.run(
        "export",
        &[
            "--format",
            "parquet",
            "--from-ms",
            "1",
            "--to-ms",
            "2",
            "--output",
            destination.to_str().unwrap(),
        ],
    );
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("output already exists"));
    assert_eq!(fs::read(destination).unwrap(), b"preserve");
}

#[test]
fn wrong_checksum_and_noncanonical_file_name_are_rejected() {
    let cache = Cache::new();
    let bytes = b"original";
    fs::write(cache.0.join(FILE), b"modified").unwrap();
    cache.manifest(json!([Cache::entry(FILE, bytes)]), 1);
    let result = cache.run("summary", &[]);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("checksum mismatch"));

    cache.manifest(json!([Cache::entry("../escape.parquet", bytes)]), 1);
    let result = cache.run("summary", &[]);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("invalid archive metadata"));
}

#[test]
fn cache_sync_lock_prevents_reading_a_snapshot_during_mutation() {
    let cache = Cache::new();
    cache.manifest(json!([]), 0);
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(cache.0.join(".sync.lock"))
        .unwrap();
    lock.lock().unwrap();
    let result = cache.run("summary", &[]);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("synchronization is active"));
}

#[test]
#[ignore = "requires a Python environment with DuckDB for actual Parquet queries"]
fn embedded_worker_executes_bound_and_filtered_parquet_aggregates() {
    let cache = Cache::new();
    let archive = cache.0.join(FILE);
    create_parquet(&archive, false);
    let bytes = fs::read(&archive).unwrap();
    cache.manifest(json!([Cache::entry(FILE, &bytes)]), 1);
    let injection_like_release = "baseline'quote";
    let comparison = decode(cache.run(
        "compare",
        &[
            "--baseline",
            injection_like_release,
            "--release",
            "2.0",
            "--from-ms",
            "1000",
            "--to-ms",
            "4000",
        ],
    ));
    assert_eq!(comparison["files"], 1);
    assert_eq!(
        comparison["rows"][0],
        json!({"app_version":injection_like_release,"signal":"logs","records":1,"diagnostic_errors":1})
    );
    assert_eq!(
        comparison["rows"][4],
        json!({"app_version":"2.0","signal":"metrics","records":1,"diagnostic_errors":0})
    );
    let jsonl = cache.run(
        "export",
        &["--format", "jsonl", "--from-ms", "1000", "--to-ms", "4000"],
    );
    assert!(
        jsonl.status.success(),
        "{}",
        String::from_utf8_lossy(&jsonl.stderr)
    );
    let lines = String::from_utf8(jsonl.stdout).unwrap();
    let rows: Vec<Value> = lines
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["received_at_unix_ms"], 1000);
    assert_eq!(rows[0]["severity_number"], 21);
    assert_eq!(rows[1]["received_at_unix_ms"], 2000);
    assert!(rows[1]["severity_number"].is_null());
    assert_eq!(rows[2]["received_at_unix_ms"], 3500);
    assert!(rows
        .iter()
        .all(|row| row.get("event_id").is_none() && row.get("payload_json").is_none()));

    let filtered = cache.run(
        "export",
        &[
            "--format",
            "jsonl",
            "--from-ms",
            "1000",
            "--to-ms",
            "4000",
            "--release",
            "baseline'quote",
            "--category",
            "diagnostics",
        ],
    );
    assert!(filtered.status.success());
    let jsonl = String::from_utf8(filtered.stdout).unwrap();
    assert_eq!(jsonl.lines().count(), 1);
    let row: Value = serde_json::from_str(jsonl.lines().next().unwrap()).unwrap();
    assert_eq!(row["app_version"], "baseline'quote");
    assert_eq!(row["received_at_unix_ms"], 1000);

    let csv = cache.run(
        "export",
        &[
            "--format",
            "csv",
            "--from-ms",
            "1000",
            "--to-ms",
            "4000",
            "--release",
            "=expression",
            "--category",
            "performance",
        ],
    );
    assert!(
        csv.status.success(),
        "{}",
        String::from_utf8_lossy(&csv.stderr)
    );
    let csv = String::from_utf8(csv.stdout).unwrap();
    assert!(csv.starts_with("app_id,app_version,signal,received_at_unix_ms,"));
    assert!(csv
        .lines()
        .nth(1)
        .unwrap()
        .starts_with("example.app,'=expression,traces,3500,"));
    assert_eq!(csv.lines().count(), 2);

    let filtered = decode(cache.run("summary", &["--from-ms", "4001"]));
    assert_eq!(filtered["files"], 0);
    assert_eq!(filtered["rows"], json!([]));

    let destination = cache.0.join("event metadata's export.parquet");
    parquet_export(&cache, &destination, "1000", "4000", &[]);
    let parquet = read_parquet(&destination);
    assert_eq!(
        parquet["columns"],
        json!([
            "app_id",
            "app_version",
            "signal",
            "received_at_unix_ms",
            "occurred_at_unix_nano",
            "platform",
            "sdk_version",
            "schema_version",
            "category",
            "event_type",
            "severity_number"
        ])
    );
    assert_eq!(parquet["received_at_unix_ms"], json!([1000, 2000, 3500]));
    assert_eq!(parquet["severity_number"], json!([21, null, null]));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&destination).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    let filtered_parquet = cache.0.join("filtered.parquet");
    parquet_export(
        &cache,
        &filtered_parquet,
        "1000",
        "4000",
        &["--release", "2.0", "--category", "usage_aggregate"],
    );
    assert_eq!(
        read_parquet(&filtered_parquet)["received_at_unix_ms"],
        json!([2000])
    );

    let empty = cache.0.join("empty.parquet");
    parquet_export(&cache, &empty, "4001", "4002", &[]);
    let empty = read_parquet(&empty);
    assert_eq!(empty["columns"], parquet["columns"]);
    assert_eq!(empty["received_at_unix_ms"], json!([]));
}

fn parquet_export(cache: &Cache, path: &Path, from_ms: &str, to_ms: &str, filters: &[&str]) {
    let mut args = vec![
        "--format",
        "parquet",
        "--from-ms",
        from_ms,
        "--to-ms",
        to_ms,
        "--output",
        path.to_str().unwrap(),
    ];
    args.extend(filters);
    let output = cache.run("export", &args);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.is_empty());
}

fn read_parquet(path: &Path) -> Value {
    let output = Command::new(python())
        .args([
            "-I",
            "-c",
            r#"
import duckdb
import json
import sys
db = duckdb.connect()
result = db.execute("SELECT * FROM read_parquet(?) ORDER BY received_at_unix_ms", [sys.argv[1]])
columns = [column[0] for column in result.description]
rows = result.fetchall()
print(json.dumps({
    "columns": columns,
    "received_at_unix_ms": [row[columns.index("received_at_unix_ms")] for row in rows],
    "severity_number": [row[columns.index("severity_number")] for row in rows],
}))
"#,
        ])
        .arg(path)
        .output()
        .unwrap();
    decode(output)
}

#[test]
#[ignore = "requires a Python environment with DuckDB for actual Parquet queries"]
fn export_exceeds_row_limit_without_returning_partial_output() {
    let cache = Cache::new();
    let archive = cache.0.join(FILE);
    create_parquet(&archive, true);
    let bytes = fs::read(&archive).unwrap();
    cache.manifest(json!([Cache::entry(FILE, &bytes)]), 1);
    let output = cache.run(
        "export",
        &["--format", "jsonl", "--from-ms", "0", "--to-ms", "4000"],
    );
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("exceeded its row or byte limit"));

    let destination = cache.0.join("over-limit.parquet");
    let output = cache.run(
        "export",
        &[
            "--format",
            "parquet",
            "--from-ms",
            "0",
            "--to-ms",
            "4000",
            "--output",
            destination.to_str().unwrap(),
        ],
    );
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("exceeded its row or byte limit"));
    assert!(!destination.exists());
    assert!(!fs::read_dir(&cache.0).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".telemetry-export-")
    }));
}

fn python() -> std::ffi::OsString {
    std::env::var_os("TELEMETRY_DUCKDB_PYTHON")
        .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into())
}

fn create_parquet(path: &Path, many: bool) {
    let status = Command::new(python())
        .args([
            "-I",
            "-c",
            r#"
import duckdb
import sys
db = duckdb.connect()
db.execute("""CREATE TABLE sample (
    sequence BIGINT, app_id VARCHAR, app_version VARCHAR, signal VARCHAR,
    received_at_unix_ms TIMESTAMPTZ, severity_number INTEGER,
    occurred_at_unix_nano UBIGINT, platform VARCHAR, sdk_version VARCHAR,
    schema_version INTEGER, category VARCHAR, event_type VARCHAR,
    event_id VARCHAR, payload_json VARCHAR
)""")
db.executemany("""INSERT INTO sample VALUES (?, ?, ?, ?, to_timestamp(?), ?,
    999000000, 'linux', '1.0', 1, ?, ?, 'private-id', 'private-payload')""", [
    (1, "example.app", "baseline'quote", "logs", 1, 21, "diagnostics", "error"),
    (2, "example.app", "baseline'quote", "logs", 4, 17, "diagnostics", "error"),
    (3, "example.app", "2.0", "metrics", 2, None, "usage_aggregate", "metric.increment"),
    (4, "other.app", "2.0", "logs", 3, 24, "diagnostics", "error"),
    (5, "example.app", "=expression", "traces", 3.5, None, "performance", "span"),
])
if sys.argv[2] == "many":
    db.execute("INSERT INTO sample SELECT i + 10, sample.* EXCLUDE (sequence) FROM sample, range(5001) a(i) WHERE sequence = 1")
db.execute("COPY sample TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [sys.argv[1]])
"#,
        ])
        .arg(path)
        .arg(if many { "many" } else { "few" })
        .status()
        .unwrap();
    assert!(status.success());
}

fn decode(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
#[ignore = "requires a Python environment with DuckDB for actual Parquet queries"]
fn performance_uses_individual_trace_durations_from_both_archive_schemas() {
    let cache = Cache::new();
    let v1_name = FILE;
    let v2_name = "archive-00000000000000000002.parquet";
    let v1_path = cache.0.join(v1_name);
    let v2_path = cache.0.join(v2_name);
    write_performance_archives(&v1_path, &v2_path);
    let mut first = Cache::entry(v1_name, &fs::read(v1_path).unwrap());
    first["signal"] = json!("traces");
    let mut second = Cache::entry(v2_name, &fs::read(v2_path).unwrap());
    second["id"] = json!(2);
    second["signal"] = json!("traces");

    cache.manifest(json!([first.clone()]), 1);
    let legacy = decode(cache.run("performance", &["--from-ms", "1000", "--to-ms", "4000"]));
    assert_performance(&legacy, 2, [2.0, 2.9, 2.0, 3.0]);

    cache.manifest(json!([first, second]), 2);
    let result = decode(cache.run("performance", &["--from-ms", "1000", "--to-ms", "4000"]));
    assert_eq!(result["app_id"], "example.app");
    assert_eq!(result["files"], 2);
    assert_eq!(result["through_id"], 2);
    assert_performance(&result, 4, [5.0, 8.7, 5.0, 9.0]);

    let release = decode(cache.run(
        "performance",
        &["--from-ms", "1000", "--to-ms", "4000", "--release", "2.0"],
    ));
    assert_performance(&release, 2, [8.0, 8.9, 8.0, 9.0]);

    let none = decode(cache.run(
        "performance",
        &[
            "--from-ms",
            "1000",
            "--to-ms",
            "4000",
            "--release",
            "missing",
        ],
    ));
    assert_eq!(none["span_samples"], 0);
    assert!(none["p95_ms"].is_null());
}

fn assert_performance(result: &Value, samples: u64, durations: [f64; 4]) {
    assert_eq!(result["span_samples"], samples);
    for (field, expected) in ["p50_ms", "p95_ms", "mean_ms", "max_ms"]
        .into_iter()
        .zip(durations)
    {
        let actual = result[field].as_f64().unwrap();
        assert!(
            (actual - expected).abs() < 1e-10,
            "{field} = {actual}, expected {expected}"
        );
    }
}

fn write_performance_archives(v1: &Path, v2: &Path) {
    let output = Command::new(python())
        .args([
            "-I",
            "-c",
            r#"
import duckdb
import json
import sys
db = duckdb.connect()
db.execute("""CREATE TABLE spans (
    app_id VARCHAR, app_version VARCHAR, received_at_unix_ms TIMESTAMPTZ,
    signal VARCHAR, category VARCHAR, event_type VARCHAR, payload_json VARCHAR
)""")
def trace(start, finish):
    return json.dumps({"span": {"start_time_unix_nano": start, "end_time_unix_nano": finish}})
db.executemany("INSERT INTO spans VALUES (?, '1.0', to_timestamp(?), 'traces', 'performance', 'span', ?)", [
    ("example.app", 1, trace(0, 1000000)),
    ("example.app", 2, trace(0, 3000000)),
    ("example.app", 2, trace(1, "1000000.5")),
    ("example.app", 2, trace(10, 1)),
    ("other.app", 2, trace(0, 123000000)),
])
db.execute("COPY spans TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [sys.argv[1]])
db.execute("DELETE FROM spans")
db.execute("ALTER TABLE spans ADD COLUMN span_duration_nano UBIGINT")
db.executemany("INSERT INTO spans VALUES ('example.app', '2.0', to_timestamp(?), ?, 'performance', ?, ?, ?)", [
    (2.5, "traces", "span", trace(0, 500000000), 7000000),
    (3, "traces", "span", "invalid but unused with typed duration", 9000000),
    (4, "traces", "span", trace(0, 100000000), 100000000),
    (3, "metrics", "metric.span_window", "{}", 5000000000),
])
db.execute("COPY spans TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [sys.argv[2]])
"#,
        ])
        .arg(v1)
        .arg(v2)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn empty_workflow_report_has_zero_event_and_outcome_counts() {
    let cache = Cache::new();
    cache.manifest(json!([]), 0);
    assert_eq!(
        decode(cache.run(
            "workflow",
            &["--release", "1.0", "--from-ms", "1", "--to-ms", "2"]
        )),
        json!({
            "app_id": "example.app", "through_id": 0, "files": 0,
            "observed_starts": 0, "observed_steps": 0, "observed_ends": 0,
            "end_outcomes": {"complete": 0, "cancelled": 0, "failed": 0, "timeout": 0}
        })
    );
}

#[test]
#[ignore = "requires a Python environment with DuckDB for actual Parquet queries"]
fn workflow_counts_matching_events_and_allowlisted_end_outcomes() {
    let cache = Cache::new();
    let archive = cache.0.join(FILE);
    let status = Command::new(python())
        .args([
            "-I",
            "-c",
            r#"
import duckdb
import json
import sys
db = duckdb.connect()
db.execute("CREATE TABLE sample (app_id VARCHAR, app_version VARCHAR, signal VARCHAR, "
           "received_at_unix_ms TIMESTAMPTZ, category VARCHAR, event_type VARCHAR, payload_json VARCHAR)")
cases = [
    ('example.app', "1.0'quoted", 'logs', 1.0, 'usage_session', 'workflow.start', {}),
    ('example.app', "1.0'quoted", 'logs', 1.2, 'usage_session', 'workflow.start', {}),
    ('example.app', "1.0'quoted", 'logs', 1.4, 'usage_session', 'workflow.step', {}),
    ('example.app', "1.0'quoted", 'logs', 1.6, 'usage_session', 'workflow.end', {'outcome': 'complete'}),
    ('example.app', "1.0'quoted", 'logs', 1.8, 'usage_session', 'workflow.end', {'outcome': 'cancelled'}),
    ('example.app', "1.0'quoted", 'logs', 2.0, 'usage_session', 'workflow.end', {'outcome': 'failed'}),
    ('example.app', "1.0'quoted", 'logs', 2.2, 'usage_session', 'workflow.end', {'outcome': 'timeout'}),
    ('example.app', "1.0'quoted", 'logs', 2.4, 'usage_session', 'workflow.end', {'outcome': 'private.invalid'}),
    ('example.app', "1.0'quoted", 'logs', 2.5, 'usage_session', 'workflow.end', {}),
    ('example.app', "1.0'quoted", 'logs', 3.0, 'usage_session', 'workflow.end', {'outcome': 'failed'}),
    ('example.app', '2.0', 'logs', 2.6, 'usage_session', 'workflow.end', {'outcome': 'complete'}),
    ('another.app', "1.0'quoted", 'logs', 2.7, 'usage_session', 'workflow.end', {'outcome': 'failed'}),
    ('example.app', "1.0'quoted", 'logs', 2.8, 'diagnostics', 'workflow.end', {'outcome': 'failed'}),
    ('example.app', "1.0'quoted", 'traces', 2.9, 'usage_session', 'workflow.end', {'outcome': 'failed'}),
]
db.executemany("INSERT INTO sample VALUES (?, ?, ?, to_timestamp(?), ?, ?, ?)", [
    (*values[:-1], json.dumps({"workflow_id": "private-workflow", "session_id": "private-session",
                              "properties": values[-1]}))
    for values in cases
])
db.execute("COPY sample TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [sys.argv[1]])
"#,
        ])
        .arg(&archive)
        .status()
        .unwrap();
    assert!(status.success());
    let mut entry = Cache::entry(FILE, &fs::read(&archive).unwrap());
    entry["row_count"] = json!(14);
    entry["max_received_at_unix_ms"] = json!(3000);
    cache.manifest(json!([entry]), 1);
    let output = cache.run(
        "workflow",
        &[
            "--release",
            "1.0'quoted",
            "--from-ms",
            "1000",
            "--to-ms",
            "3000",
        ],
    );
    let text = std::str::from_utf8(&output.stdout).unwrap();
    assert!(
        !text.contains("private") && !text.contains("session_id") && !text.contains("workflow_id")
    );
    assert_eq!(
        decode(output),
        json!({
            "app_id": "example.app", "through_id": 1, "files": 1,
            "observed_starts": 2, "observed_steps": 1, "observed_ends": 6,
            "end_outcomes": {"complete": 1, "cancelled": 1, "failed": 1, "timeout": 1}
        })
    );
    let other_release = decode(cache.run("workflow", &["--release", "2.0"]));
    assert_eq!(other_release["observed_starts"], 0);
    assert_eq!(other_release["observed_ends"], 1);
    assert_eq!(other_release["end_outcomes"]["complete"], 1);
}
