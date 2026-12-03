mod errors;
mod sync;

use std::env;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::{Command, ExitCode};
use std::time::Duration;

const USAGE: &str = "Usage: telemetryctl sync --app ID --endpoint HTTPS_URL --cache DIRECTORY --token-file PATH [--allow-insecure-loopback] [--json] [--deadline-seconds SECONDS]
       telemetryctl errors --app ID --endpoint HTTPS_URL --token-file PATH [--after CURSOR] [--allow-insecure-loopback]
       telemetryctl export --app ID --cache DIRECTORY --from-ms MS --to-ms MS --format csv|jsonl|parquet [--output PATH]
       telemetryctl compare --app ID --cache DIRECTORY --baseline VERSION --release VERSION
       telemetryctl performance --app ID --cache DIRECTORY [--release VERSION]
       telemetryctl workflow --app ID --cache DIRECTORY [--release VERSION] [--from-ms MS --to-ms MS]
       telemetryctl mcp --app ID --cache DIRECTORY [--endpoint HTTPS_URL --token-file ABS_FILE]";

fn main() -> ExitCode {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    if args.is_empty()
        || args == ["--help"]
        || args == ["sync", "--help"]
        || args == ["errors", "--help"]
    {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    match args.first().and_then(|value| value.to_str()) {
        Some("export" | "compare" | "performance" | "workflow") => {
            return run_sibling("telemetry-analysis", &args)
        }
        Some("mcp") => return run_sibling("telemetry-mcp", &args[1..]),
        _ => {}
    }
    let Some(options) = parse_args(args) else {
        eprintln!("{USAGE}");
        return ExitCode::FAILURE;
    };
    match options {
        Remote::Sync { options, json } => match sync::run(options) {
            Ok(result) => {
                if json {
                    println!(
                        "{}",
                        serde_json::to_string(&result).expect("sync receipt serializes")
                    );
                } else {
                    println!(
                        "Synced {} files through archive ID {} ({} downloaded)",
                        result.files, result.through_id, result.downloaded
                    );
                }
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("Sync failed: {error}");
                ExitCode::FAILURE
            }
        },
        Remote::Errors {
            app,
            endpoint,
            token_file,
            allow_insecure_loopback,
            after,
        } => {
            match errors::fetch(
                &endpoint,
                &app,
                &token_file,
                allow_insecure_loopback,
                after.as_deref(),
            ) {
                Ok(page) => {
                    println!(
                        "{}",
                        serde_json::to_string(&page).expect("error-group page serializes")
                    );
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("Error-group listing failed: {error}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}

fn run_sibling(name: &str, args: &[OsString]) -> ExitCode {
    let binary = env::current_exe()
        .map(|executable| executable.with_file_name(format!("{name}{}", env::consts::EXE_SUFFIX)));
    let outcome = binary.and_then(|binary| Command::new(binary).args(args).status());
    match outcome {
        Ok(status) => ExitCode::from(
            status
                .code()
                .and_then(|code| u8::try_from(code).ok())
                .unwrap_or(1),
        ),
        Err(error) => {
            eprintln!("Could not run {name}: {error}");
            ExitCode::FAILURE
        }
    }
}

enum Remote {
    Sync {
        options: sync::Options,
        json: bool,
    },
    Errors {
        app: String,
        endpoint: String,
        token_file: PathBuf,
        after: Option<String>,
        allow_insecure_loopback: bool,
    },
}

fn parse_args(args: Vec<OsString>) -> Option<Remote> {
    let mut args = args.into_iter();
    let command = args.next()?;
    let is_sync = match command.to_str()? {
        "sync" => true,
        "errors" => false,
        _ => return None,
    };
    let mut app = None;
    let mut endpoint = None;
    let mut cache = None;
    let mut token_file = None;
    let mut after = None;
    let mut total_timeout = None;
    let mut json = false;
    let mut allow_insecure_loopback = false;
    while let Some(flag) = args.next() {
        match flag.to_str()? {
            "--app" if app.is_none() => app = Some(args.next()?.into_string().ok()?),
            "--endpoint" if endpoint.is_none() => endpoint = Some(args.next()?.into_string().ok()?),
            "--token-file" if token_file.is_none() => {
                token_file = Some(PathBuf::from(args.next()?))
            }
            "--cache" if is_sync && cache.is_none() => cache = Some(PathBuf::from(args.next()?)),
            "--json" if is_sync && !json => json = true,
            "--deadline-seconds" if is_sync && total_timeout.is_none() => {
                let seconds = args
                    .next()?
                    .to_str()?
                    .parse::<u64>()
                    .ok()
                    .filter(|value| *value > 0)?;
                total_timeout = Some(Duration::from_secs(seconds));
            }
            "--after" if !is_sync && after.is_none() => {
                after = Some(args.next()?.into_string().ok()?)
            }
            "--allow-insecure-loopback" if !allow_insecure_loopback => {
                allow_insecure_loopback = true
            }
            _ => return None,
        }
    }
    let (app, endpoint, token_file) = (app?, endpoint?, token_file?);
    if is_sync {
        Some(Remote::Sync {
            options: sync::Options {
                app,
                endpoint,
                cache: cache?,
                token_file,
                allow_insecure_loopback,
                total_timeout,
            },
            json,
        })
    } else {
        Some(Remote::Errors {
            app,
            endpoint,
            token_file,
            after,
            allow_insecure_loopback,
        })
    }
}
