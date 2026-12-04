#![cfg(unix)]

use std::fs::{self, DirBuilder};
use std::os::unix::fs::DirBuilderExt;
use std::panic;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use telemetry::crash::{CrashRecovery, CrashRecoveryError};
use telemetry::platform::crash::{CrashMarkerConsent, CrashReportStore};
use telemetry::{Category, Config, Error, Event, Telemetry};
use telemetry_schema::{new_id, now_unix_ms};
use telemetry_transport::{Transport, TransportError};

const DIRECTORY_ENV: &str = "TELEMETRY_TEST_CRASH_REPORT_DIRECTORY";
const MODE_ENV: &str = "TELEMETRY_TEST_CRASH_REPORT_MODE";

struct PrivateDirectory(PathBuf);

impl PrivateDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("telemetry-fatal-{}", new_id()));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }

    fn child(&self, mode: &str) -> std::process::Output {
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "application_process"])
            .env(DIRECTORY_ENV, &self.0)
            .env(MODE_ENV, mode)
            .output()
            .unwrap()
    }
}

impl Drop for PrivateDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn config(version: &str) -> Config {
    let mut config = Config::new("crash.test", version);
    config.consent.extended_support = true;
    config
}

fn start(directory: &Path, config: &Config) -> CrashRecovery {
    CrashRecovery::start(directory, config, CrashMarkerConsent::Granted)
        .unwrap()
        .unwrap()
}

#[inline(never)]
fn fixture_failure() {
    panic!("secret payload from /private/user/report.pdf");
}

#[test]
#[ignore = "spawned by crash recovery integration tests"]
fn application_process() {
    let Some(directory) = std::env::var_os(DIRECTORY_ENV) else {
        return;
    };
    let recovery = start(Path::new(&directory), &config("1.2.3"));
    let host = panic::take_hook();
    panic::set_hook(recovery.wrap_panic_hook(host));
    if std::env::var(MODE_ENV).as_deref() == Ok("caught") {
        recovery.run(|| assert!(panic::catch_unwind(fixture_failure).is_err()));
        recovery.finish().unwrap();
    } else {
        recovery.run(fixture_failure);
    }
}

#[derive(Default)]
struct Capture(Mutex<Vec<Event>>);

impl Transport for Capture {
    fn send(&self, events: &[Event], _: Duration) -> Result<(), TransportError> {
        self.0.lock().unwrap().extend_from_slice(events);
        Ok(())
    }
}

#[test]
fn terminal_panic_retries_on_next_launch_with_original_stack_and_release() {
    let directory = PrivateDirectory::new();
    assert!(!directory.child("terminal").status.success());

    let new_release = config("2.0.0");
    let recovery = start(&directory.0, &new_release);
    let mut wrong_app = new_release.clone();
    wrong_app.app_id = "other.app".into();
    let wrong_sdk = Telemetry::init(wrong_app).unwrap();
    assert!(matches!(
        recovery.upload_previous(&wrong_sdk, Duration::from_secs(2)),
        Err(CrashRecoveryError::Telemetry(Error::InvalidInput(_)))
    ));
    assert_eq!(wrong_sdk.diagnostics().queue_depth, 0);

    let sdk = Telemetry::init(new_release.clone()).unwrap();
    assert!(matches!(
        recovery.upload_previous(&sdk, Duration::from_secs(2)),
        Err(CrashRecoveryError::Telemetry(Error::NoTransport))
    ));
    let path = directory.0.join("crash-report.v1");
    let retained = fs::read(&path).unwrap();
    assert!(!retained.is_empty());
    assert!(!String::from_utf8_lossy(&retained).contains("secret payload"));

    let export = Arc::new(Capture::default());
    let sdk = Telemetry::with_transport(new_release, export.clone()).unwrap();
    assert!(recovery
        .upload_previous(&sdk, Duration::from_secs(2))
        .unwrap());
    assert!(!recovery
        .upload_previous(&sdk, Duration::from_secs(2))
        .unwrap());
    recovery.finish().unwrap();
    assert_eq!(fs::metadata(path).unwrap().len(), 0);

    let events = export.0.lock().unwrap();
    assert_eq!(events.len(), 1);
    let report = &events[0];
    assert_eq!(report.app_version, "1.2.3");
    assert_eq!(report.category, Category::ExtendedSupport);
    assert_eq!(report.properties["code"], "crash.rust_panic");
    assert_eq!(report.properties["severity"], "fatal");
    let stacktrace = report.properties["stacktrace"].as_str().unwrap();
    assert!(stacktrace.contains("fixture_failure"), "{stacktrace}");
    assert!(stacktrace.starts_with("at rust.panic (crash_recovery.rs:"));
    assert!(!stacktrace.contains("/private/user/"));
    assert!(!stacktrace.contains("secret payload"));
    assert!(
        String::from_utf8_lossy(&retained).contains(&report.event_id),
        "retry must reuse the persisted ID"
    );
}

#[test]
fn caught_panic_and_revoked_consent_do_not_export_crash_reports() {
    let directory = PrivateDirectory::new();
    assert!(directory.child("caught").status.success());
    let path = directory.0.join("crash-report.v1");
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);

    assert!(!directory.child("terminal").status.success());
    let recovery = start(&directory.0, &config("2.0.0"));
    let export = Arc::new(Capture::default());
    let mut denied = config("2.0.0");
    denied.consent.extended_support = false;
    let sdk = Telemetry::with_transport(denied, export.clone()).unwrap();
    assert!(!recovery
        .upload_previous(&sdk, Duration::from_secs(2))
        .unwrap());
    assert!(export.0.lock().unwrap().is_empty());
    recovery.finish().unwrap();
    assert_eq!(fs::metadata(path).unwrap().len(), 0);
}

#[test]
fn old_report_expires_and_new_terminal_panic_can_be_recovered() {
    let directory = PrivateDirectory::new();
    let id = new_id();
    let old_report = format!(
        "crash.test\n1.0.0\n{id}\n{}\nat previous_crash",
        now_unix_ms() - 8 * 24 * 60 * 60 * 1000
    );
    let store = CrashReportStore::open(&directory.0).unwrap();
    store.write(old_report.as_bytes()).unwrap();
    drop(store);
    assert!(!directory.child("terminal").status.success());

    let recovery = start(&directory.0, &config("2.0.0"));
    let export = Arc::new(Capture::default());
    let sdk = Telemetry::with_transport(config("2.0.0"), export.clone()).unwrap();
    assert!(recovery
        .upload_previous(&sdk, Duration::from_secs(2))
        .unwrap());
    assert_eq!(export.0.lock().unwrap()[0].app_version, "1.2.3");
}
