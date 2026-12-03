mod cache;
mod parquet_export;
mod query;

use serde::Serialize;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant};

const USAGE: &str = "telemetry-analysis summary --app ID --cache DIRECTORY [--from-ms MS --to-ms MS]\n\
                     telemetry-analysis compare --app ID --cache DIRECTORY --baseline VERSION --release VERSION [--from-ms MS --to-ms MS]\n\
                     telemetry-analysis performance --app ID --cache DIRECTORY [--release VERSION] [--from-ms MS --to-ms MS]\n\
                     telemetry-analysis workflow --app ID --cache DIRECTORY [--release VERSION] [--from-ms MS --to-ms MS]\n\
                     telemetry-analysis export --app ID --cache DIRECTORY --from-ms MS --to-ms MS --format csv|jsonl [--release VERSION] [--category CATEGORY]\n\
                     telemetry-analysis export --app ID --cache DIRECTORY --from-ms MS --to-ms MS --format parquet --output PATH [--release VERSION] [--category CATEGORY]";

fn main() -> std::process::ExitCode {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    if arguments.len() == 1 && arguments[0] == "--help" {
        println!("{USAGE}");
        return std::process::ExitCode::SUCCESS;
    }
    match parse(arguments).and_then(run).and_then(|output| {
        std::io::stdout()
            .lock()
            .write_all(&output)
            .map_err(|_| "could not write analysis output".into())
    }) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("telemetry-analysis: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn run(options: Options) -> Result<Vec<u8>, String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let inputs = cache::VerifiedCache::open(&options, deadline)?;
    let versions = match &options.operation {
        Operation::Compare(versions) => Some(versions),
        _ => None,
    };
    let args = query::Request {
        app: &options.app,
        paths: &inputs.paths,
        from_ms: options.from_ms,
        to_ms: options.to_ms,
        versions,
        release_filter: options.release_filter.as_deref(),
        category_filter: options.category_filter,
        performance: false,
        workflow: false,
        export: None,
        parquet_destination: None,
    };
    if let Operation::ParquetExport(path) = &options.operation {
        let stage = parquet_export::StagedExport::new(path)?;
        query::execute_parquet(args, &stage.path(), deadline)?;
        stage.publish()?;
        return Ok(Vec::new());
    }
    if let Operation::Export(format) = options.operation {
        return if inputs.paths.is_empty() {
            Ok(format.empty_output())
        } else {
            query::execute_export(args, format, deadline)
        };
    }

    if matches!(options.operation, Operation::Performance) {
        let statistics = if inputs.paths.is_empty() {
            query::Performance::default()
        } else {
            query::execute_performance(args, deadline)?
        };
        return json_line(&PerformanceOutput {
            app_id: &options.app,
            through_id: inputs.through_id,
            files: inputs.paths.len(),
            statistics,
        });
    }

    if matches!(options.operation, Operation::Workflow) {
        let counts = if inputs.paths.is_empty() {
            query::Workflow::default()
        } else {
            query::execute_workflow(args, deadline)?
        };
        return json_line(&WorkflowOutput {
            app_id: &options.app,
            through_id: inputs.through_id,
            files: inputs.paths.len(),
            counts,
        });
    }

    let rows = if inputs.paths.is_empty() {
        query::empty_result(versions)
    } else {
        query::execute(args, deadline)?
    };
    json_line(&Output {
        app_id: &options.app,
        through_id: inputs.through_id,
        files: inputs.paths.len(),
        rows,
    })
}

fn json_line(output: &impl Serialize) -> Result<Vec<u8>, String> {
    let mut bytes = serde_json::to_vec(output).map_err(|_| "could not encode analysis result")?;
    bytes.push(b'\n');
    Ok(bytes)
}

#[derive(Serialize)]
struct Output<'a> {
    app_id: &'a str,
    through_id: i64,
    files: usize,
    rows: Vec<query::Row>,
}

#[derive(Serialize)]
struct PerformanceOutput<'a> {
    app_id: &'a str,
    through_id: i64,
    files: usize,
    #[serde(flatten)]
    statistics: query::Performance,
}

#[derive(Serialize)]
struct WorkflowOutput<'a> {
    app_id: &'a str,
    through_id: i64,
    files: usize,
    #[serde(flatten)]
    counts: query::Workflow,
}

struct Options {
    app: String,
    cache: PathBuf,
    from_ms: i64,
    to_ms: i64,
    release_filter: Option<String>,
    category_filter: Option<telemetry_schema::Category>,
    operation: Operation,
}

enum Operation {
    Summary,
    Compare([String; 2]),
    Performance,
    Workflow,
    Export(query::ExportFormat),
    ParquetExport(PathBuf),
}

fn parse(arguments: Vec<std::ffi::OsString>) -> Result<Options, String> {
    let mut args = arguments.into_iter();
    let mode = args.next().ok_or(USAGE)?;
    let mode = mode.to_str().ok_or(USAGE)?;
    if !matches!(
        mode,
        "summary" | "compare" | "performance" | "workflow" | "export"
    ) {
        return Err(USAGE.into());
    }
    let mut flags = BTreeMap::new();
    while let Some(flag) = args.next() {
        let flag = flag.into_string().map_err(|_| USAGE)?;
        if !matches!(
            flag.as_str(),
            "--app"
                | "--cache"
                | "--from-ms"
                | "--to-ms"
                | "--baseline"
                | "--release"
                | "--category"
                | "--format"
                | "--output"
        ) || flags
            .insert(flag, args.next().ok_or("missing option value")?)
            .is_some()
        {
            return Err(USAGE.into());
        }
    }

    let cache = flags.remove("--cache").map(PathBuf::from).ok_or(USAGE)?;
    let output = flags.remove("--output").map(PathBuf::from);
    let mut optional = |name| {
        flags
            .remove(name)
            .map(|value| value.into_string().map_err(|_| "invalid option value"))
            .transpose()
    };
    let app = optional("--app")?.ok_or(USAGE)?;
    telemetry_schema::validate_id(&app).map_err(|_| "invalid app identifier")?;
    let from = optional("--from-ms")?;
    let to = optional("--to-ms")?;
    if mode == "export" && (from.is_none() || to.is_none()) {
        return Err("export requires --from-ms and --to-ms".into());
    }
    let from_ms = timestamp(from, 0)?;
    let to_ms = timestamp(to, i64::MAX)?;
    if from_ms >= to_ms {
        return Err("timestamp range must be increasing".into());
    }
    let baseline = optional("--baseline")?;
    let mut release = optional("--release")?;
    let release_filter = if matches!(mode, "performance" | "workflow" | "export") {
        release.take()
    } else {
        None
    };
    if release_filter
        .as_deref()
        .is_some_and(|value| !version_label(value))
    {
        return Err("invalid release filter".into());
    }
    let category_filter = optional("--category")?
        .map(|value| {
            serde_json::from_value::<telemetry_schema::Category>(serde_json::Value::String(value))
        })
        .transpose()
        .map_err(|_| "invalid category filter")?;
    if category_filter.is_some() && mode != "export" {
        return Err(USAGE.into());
    }
    let format = optional("--format")?;
    let operation = match (mode, baseline, release, format.as_deref(), output) {
        ("summary", None, None, None, None) => Operation::Summary,
        ("performance", None, None, None, None) => Operation::Performance,
        ("workflow", None, None, None, None) => Operation::Workflow,
        ("compare", Some(baseline), Some(release), None, None)
            if version_label(&baseline) && version_label(&release) && baseline != release =>
        {
            Operation::Compare([baseline, release])
        }
        ("export", None, None, Some("csv"), None) => Operation::Export(query::ExportFormat::Csv),
        ("export", None, None, Some("jsonl"), None) => {
            Operation::Export(query::ExportFormat::Jsonl)
        }
        ("export", None, None, Some("parquet"), Some(path)) => Operation::ParquetExport(path),
        _ => return Err(USAGE.into()),
    };
    Ok(Options {
        app,
        cache,
        from_ms,
        to_ms,
        release_filter,
        category_filter,
        operation,
    })
}

fn timestamp(input: Option<String>, default: i64) -> Result<i64, &'static str> {
    match input {
        None => Ok(default),
        Some(value) => value
            .parse::<i64>()
            .ok()
            .filter(|value| *value >= 0)
            .ok_or("timestamp must be non-negative Unix milliseconds"),
    }
}

fn version_label(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && value.bytes().all(|byte| !byte.is_ascii_control())
}
