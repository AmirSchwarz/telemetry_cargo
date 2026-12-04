//! Opt-in, bounded recovery of an application's terminal Rust panics.

use crate::{
    Config, CrashReportOutcome, Error, ErrorReport, ErrorSeverity, Recoverability, RecoveredCrash,
    Telemetry,
};
use std::backtrace::Backtrace;
use std::cell::RefCell;
use std::fmt;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use telemetry_platform::crash::{
    CrashMarkerConsent, CrashMarkerError, CrashReportStore, PanicHook,
};
use telemetry_schema::{
    new_id, now_unix_ms,
    stack::{sanitize_stack, validate_stack},
    validate_id,
};

const REPORT_MAX_AGE_MS: u64 = 7 * 24 * 60 * 60 * 1000;

thread_local! {
    static CAPTURE: RefCell<Option<Capture>> = const { RefCell::new(None) };
}

struct Capture {
    session: *const Mutex<Storage>,
    stacktrace: Option<String>,
    occurred_at: Option<u64>,
}

struct Storage {
    store: Option<CrashReportStore>,
    app_id: String,
    app_version: String,
    event_id: String,
    recorded_current: bool,
}

impl Storage {
    fn record_terminal_panic(&mut self, capture: &Capture) {
        let Some(store) = &self.store else {
            return;
        };
        // A complete, unexpired report takes precedence over a later panic.
        if self.recorded_current {
            return;
        }
        let now = now_unix_ms();
        match store.read() {
            Ok(Some(payload)) if PendingReport::parse(&payload, now).is_some() => return,
            Err(_) => return,
            _ => {}
        }
        let payload = format!(
            "{}\n{}\n{}\n{}\n{}",
            self.app_id,
            self.app_version,
            self.event_id,
            capture.occurred_at.unwrap_or(now),
            capture.stacktrace.as_deref().unwrap_or_default(),
        );
        self.recorded_current = true;
        let _ = store.write(payload.as_bytes());
    }
}

#[derive(Debug)]
pub enum CrashRecoveryError {
    Storage(CrashMarkerError),
    Telemetry(Error),
}

impl fmt::Display for CrashRecoveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(error) => error.fmt(formatter),
            Self::Telemetry(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for CrashRecoveryError {}

impl From<CrashMarkerError> for CrashRecoveryError {
    fn from(error: CrashMarkerError) -> Self {
        Self::Storage(error)
    }
}

impl From<std::io::Error> for CrashRecoveryError {
    fn from(error: std::io::Error) -> Self {
        Self::Storage(error.into())
    }
}

impl From<Error> for CrashRecoveryError {
    fn from(error: Error) -> Self {
        Self::Telemetry(error)
    }
}

/// One Unix application session. The directory must be private to this
/// application. A single pending report is retained across launches.
pub struct CrashRecovery {
    storage: Arc<Mutex<Storage>>,
}

impl CrashRecovery {
    /// Enable local capture only when both the application explicitly opts in
    /// and Extended Support was enabled in the SDK configuration.
    pub fn start(
        directory: impl AsRef<Path>,
        config: &Config,
        consent: CrashMarkerConsent,
    ) -> Result<Option<Self>, CrashRecoveryError> {
        if consent != CrashMarkerConsent::Granted || !config.consent.extended_support {
            return Ok(None);
        }
        for identifier in [&config.app_id, &config.app_version] {
            validate_id(identifier).map_err(|error| Error::InvalidConfig(error.0))?;
        }
        let store = CrashReportStore::open(directory.as_ref())?;
        if let Some(payload) = store.read()? {
            match PendingReport::parse(&payload, now_unix_ms()) {
                Some(report) if report.occurrence.app_id != config.app_id => {
                    return Err(Error::InvalidConfig(
                        "crash directory belongs to another application",
                    )
                    .into());
                }
                None => store.clear()?,
                _ => {}
            }
        }
        Ok(Some(Self {
            storage: Arc::new(Mutex::new(Storage {
                store: Some(store),
                app_id: config.app_id.clone(),
                app_version: config.app_version.clone(),
                event_id: new_id(),
                recorded_current: false,
            })),
        }))
    }

    /// Chain the host hook after capturing only the stack of a panic within
    /// this session's application boundary. The hook never sends telemetry.
    pub fn wrap_panic_hook(&self, host: PanicHook) -> PanicHook {
        let session = Arc::downgrade(&self.storage);
        Box::new(move |info| {
            if let Some(session) = session.upgrade() {
                let _ = CAPTURE.try_with(|capture| {
                    let Ok(mut capture) = capture.try_borrow_mut() else {
                        return;
                    };
                    let Some(capture) = capture.as_mut() else {
                        return;
                    };
                    if !std::ptr::eq(capture.session, Arc::as_ptr(&session)) {
                        return;
                    }
                    capture.occurred_at = Some(now_unix_ms());
                    let backtrace = Backtrace::force_capture();
                    let stacktrace = if let Some(location) = info.location() {
                        format!(
                            "at rust.panic ({}:{}:{})\n{backtrace}",
                            location.file(),
                            location.line(),
                            location.column(),
                        )
                    } else {
                        backtrace.to_string()
                    };
                    capture.stacktrace = sanitize_stack(&stacktrace);
                    #[cfg(panic = "abort")]
                    if let Ok(mut storage) = session.try_lock() {
                        storage.record_terminal_panic(capture);
                    }
                });
            }
            host(info);
        })
    }

    /// Run the outermost application entry point. Panics caught inside the
    /// application do not become crash reports. A panic escaping this
    /// boundary is recorded and then continues unwinding.
    pub fn run<T>(&self, application: impl FnOnce() -> T) -> T {
        let previous = CAPTURE.with(|capture| {
            capture.replace(Some(Capture {
                session: Arc::as_ptr(&self.storage),
                stacktrace: None,
                occurred_at: None,
            }))
        });
        let result = catch_unwind(AssertUnwindSafe(application));
        let capture = CAPTURE.with(|capture| capture.replace(previous));
        match result {
            Ok(value) => value,
            Err(panic) => {
                if let (Ok(mut storage), Some(capture)) = (self.storage.try_lock(), capture) {
                    storage.record_terminal_panic(&capture);
                }
                resume_unwind(panic);
            }
        }
    }

    /// Queue the pending crash with its original event ID and application
    /// release. Clear it after a successful flush or upon consent denial.
    /// Failed exports leave it available for the next retry.
    pub fn upload_previous(
        &self,
        sdk: &Telemetry,
        timeout: Duration,
    ) -> Result<bool, CrashRecoveryError> {
        let storage = self.storage.lock().map_err(|_| Error::Poisoned)?;
        let Some(store) = storage.store.as_ref().filter(|_| !storage.recorded_current) else {
            return Ok(false);
        };
        let Some(payload) = store.read()? else {
            return Ok(false);
        };
        let Some(report) = PendingReport::parse(&payload, now_unix_ms()) else {
            store.clear()?;
            return Ok(false);
        };
        let outcome = sdk.report_recovered_crash(
            ErrorReport {
                code: "crash.rust_panic",
                component: "runtime",
                operation: "app.run",
                severity: ErrorSeverity::Fatal,
                recoverability: Recoverability::Unrecoverable,
            },
            report.stacktrace,
            report.occurrence,
        )?;
        let delivered = matches!(outcome, CrashReportOutcome::Queued);
        if delivered {
            sdk.flush(timeout)?;
        }
        store.clear()?;
        Ok(delivered)
    }

    /// Disarm capture when the host continues normally and exits cleanly.
    pub fn finish(self) -> Result<(), CrashRecoveryError> {
        self.close(false)
    }

    /// Disarm capture and erase the pending report when consent is withdrawn.
    pub fn withdraw(self) -> Result<(), CrashRecoveryError> {
        self.close(true)
    }

    /// Erase a saved report when the application launches with consent denied.
    pub fn discard_previous(directory: impl AsRef<Path>) -> Result<(), CrashRecoveryError> {
        CrashReportStore::discard(directory.as_ref())?;
        Ok(())
    }

    fn close(&self, withdraw: bool) -> Result<(), CrashRecoveryError> {
        let mut storage = self.storage.lock().map_err(|_| Error::Poisoned)?;
        let Some(store) = storage.store.take() else {
            return Ok(());
        };
        if withdraw || storage.recorded_current {
            store.clear()?;
        }
        Ok(())
    }
}

impl Drop for CrashRecovery {
    fn drop(&mut self) {
        let mut storage = self
            .storage
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        storage.store.take();
    }
}

struct PendingReport<'a> {
    occurrence: RecoveredCrash<'a>,
    stacktrace: Option<&'a str>,
}

impl<'a> PendingReport<'a> {
    fn parse(payload: &'a [u8], now: u64) -> Option<Self> {
        let mut fields = std::str::from_utf8(payload).ok()?.splitn(5, '\n');
        let app_id = fields.next()?;
        validate_id(app_id).ok()?;
        let app_version = fields.next()?;
        validate_id(app_version).ok()?;
        let event_id = fields.next()?;
        let occurred_at = fields.next()?.parse().ok()?;
        if occurred_at == 0 || now.saturating_sub(occurred_at) >= REPORT_MAX_AGE_MS {
            return None;
        }
        let stacktrace = fields.next().filter(|stack| validate_stack(stack));
        Some(Self {
            occurrence: RecoveredCrash {
                app_id,
                app_version,
                event_id,
                occurred_at,
            },
            stacktrace,
        })
    }
}
