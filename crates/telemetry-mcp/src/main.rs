mod analysis;
mod protocol;
mod remote;

use std::env;
use std::ffi::OsString;
use std::io::{self, BufRead, Read, Write};
use std::path::PathBuf;

const MAX_REQUEST_BYTES: usize = 32 * 1024;
const MAX_RESPONSE_BYTES: usize = 96 * 1024;
const USAGE: &str = "usage: telemetry-mcp --app ID --cache ABSOLUTE_DIRECTORY [--endpoint HTTPS_URL --token-file ABSOLUTE_FILE [--allow-insecure-loopback]]";

struct Scope {
    app: String,
    cache: PathBuf,
    analysis_executable: PathBuf,
    remote: Option<remote::RemoteScope>,
}

fn main() -> io::Result<()> {
    let scope = match scope(env::args_os().skip(1)) {
        Ok(scope) => scope,
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(2);
        }
    };
    serve(
        io::stdin().lock(),
        io::stdout().lock(),
        scope.remote.is_some(),
        |query| analysis::run(&scope, query),
    )
}

fn scope(args: impl IntoIterator<Item = OsString>) -> Result<Scope, &'static str> {
    let mut args = args.into_iter();
    let mut app = None;
    let mut cache = None;
    let mut endpoint = None;
    let mut token_file = None;
    let mut allow_insecure_loopback = false;
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--app") if app.is_none() => {
                app = Some(args.next().ok_or(USAGE)?.into_string().map_err(|_| USAGE)?)
            }
            Some("--cache") if cache.is_none() => {
                cache = Some(PathBuf::from(args.next().ok_or(USAGE)?))
            }
            Some("--endpoint") if endpoint.is_none() => {
                endpoint = Some(args.next().ok_or(USAGE)?.into_string().map_err(|_| USAGE)?);
            }
            Some("--token-file") if token_file.is_none() => {
                token_file = Some(PathBuf::from(args.next().ok_or(USAGE)?));
            }
            Some("--allow-insecure-loopback") if !allow_insecure_loopback => {
                allow_insecure_loopback = true
            }
            _ => return Err(USAGE),
        }
    }
    let app = app
        .filter(|value| valid_id(value, 96, false))
        .ok_or(USAGE)?;
    let cache = cache.filter(|path| path.is_absolute()).ok_or(USAGE)?;
    let executable =
        env::current_exe().map_err(|_| "could not locate the telemetry-mcp executable")?;
    let analysis_executable =
        executable.with_file_name(format!("telemetry-analysis{}", env::consts::EXE_SUFFIX));
    let remote = match (endpoint, token_file) {
        (None, None) if !allow_insecure_loopback => None,
        (Some(endpoint), Some(token_file)) if !endpoint.is_empty() && token_file.is_absolute() => {
            Some(remote::RemoteScope {
                endpoint,
                token_file,
                allow_insecure_loopback,
                executable: executable
                    .with_file_name(format!("telemetryctl{}", env::consts::EXE_SUFFIX)),
            })
        }
        _ => return Err(USAGE),
    };
    Ok(Scope {
        app,
        cache,
        analysis_executable,
        remote,
    })
}

fn valid_id(value: &str, max_bytes: usize, allow_plus: bool) -> bool {
    !value.is_empty()
        && value.len() <= max_bytes
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(byte, b'.' | b'_' | b'-')
                || (allow_plus && byte == b'+')
        })
}

fn serve(
    mut input: impl BufRead,
    mut output: impl Write,
    remote_enabled: bool,
    run: impl FnMut(analysis::Query) -> Result<serde_json::Value, &'static str>,
) -> io::Result<()> {
    let mut session = protocol::Session::new(run, remote_enabled);
    let mut line = Vec::new();
    loop {
        line.clear();
        // Limit read_until itself so a peer can never allocate an unbounded line.
        let read = input
            .by_ref()
            .take((MAX_REQUEST_BYTES + 1) as u64)
            .read_until(b'\n', &mut line)?;
        if read == 0 {
            return Ok(());
        }
        let oversized = read > MAX_REQUEST_BYTES;
        let response = if oversized {
            Some(protocol::error(
                &serde_json::Value::Null,
                -32700,
                "Request exceeds the stdio frame limit",
            ))
        } else {
            session.handle(&line)
        };
        if let Some(response) = response {
            let encoded = serde_json::to_vec(&response)?;
            if encoded.len() > MAX_RESPONSE_BYTES {
                let error = protocol::error(
                    &response["id"],
                    -32603,
                    "Response exceeds the stdio frame limit",
                );
                serde_json::to_writer(&mut output, &error)?;
            } else {
                output.write_all(&encoded)?;
            }
            output.write_all(b"\n")?;
            output.flush()?;
        }
        if oversized {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests;
