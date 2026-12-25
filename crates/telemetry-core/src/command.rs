use super::{
    ActionResult, Category, CrashReportOutcome, DiagnosticReport, DiagnosticSeverity, Error,
    ErrorReport, ErrorSeverity, EventDefinition, LogReport, LogSeverity, Properties,
    Recoverability, RecoveredCrash, Telemetry, WorkflowOutcome,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    SetConsent {
        category: Category,
        enabled: bool,
    },
    Event {
        name: String,
        properties: Properties,
    },
    RegisterEvent {
        definition: EventDefinition,
    },
    Action {
        id: String,
        result: ActionResult,
    },
    CaptureError {
        code: String,
        message: String,
    },
    EnableWindowedMetrics {},
    RegisterErrorGroupingKey {
        key: String,
    },
    RegisterErrorContext {
        key: String,
        value: String,
    },
    ReportError {
        report: TypedReport<ErrorSeverity>,
    },
    ReportErrorWithStack {
        report: TypedReport<ErrorSeverity>,
        stacktrace: String,
    },
    ReportRecoveredCrash {
        report: TypedReport<ErrorSeverity>,
        stacktrace: Option<String>,
        occurrence: CrashOccurrence,
    },
    ReportGroupedError {
        key: String,
        report: TypedReport<ErrorSeverity>,
    },
    ReportErrorWithContext {
        key: String,
        value: String,
        report: TypedReport<ErrorSeverity>,
    },
    ReportDiagnostic {
        report: TypedReport<DiagnosticSeverity>,
    },
    Log {
        report: TypedReport<LogSeverity>,
        #[serde(default)]
        message: Option<String>,
        #[serde(default)]
        grouping_key: Option<String>,
        #[serde(default)]
        context_key: Option<String>,
        #[serde(default)]
        context_value: Option<String>,
        #[serde(default)]
        info: Properties,
        #[serde(default)]
        stacktrace: Option<String>,
    },
    SetDiagnosticSampling {
        info_every: u32,
        warn_every: u32,
    },
    LocalDiagnosticCounts {},
    Increment {
        name: String,
        amount: f64,
    },
    ScreenEnter {
        id: String,
    },
    ScreenLeave {
        id: String,
    },
    WorkflowStart {
        name: String,
    },
    WorkflowStep {
        id: String,
        step: String,
    },
    WorkflowEnd {
        id: String,
        outcome: WorkflowOutcome,
    },
    Span {
        name: String,
        duration_ms: f64,
        #[serde(default)]
        consent_epoch: Option<u64>,
    },
    Lifecycle {
        window_id: String,
        visible: bool,
        focused: bool,
    },
    Interaction {},
    Suspend {
        suspended: bool,
    },
    Checkpoint {},
    Flush {
        timeout_ms: u64,
    },
    Shutdown {
        timeout_ms: u64,
    },
    Diagnostics {},
    Aggregates {},
    Capabilities {},
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TypedReport<Severity> {
    code: String,
    component: String,
    operation: String,
    severity: Severity,
    recoverability: WireRecoverability,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireRecoverability {
    Unknown,
    Recoverable,
    Unrecoverable,
}

impl From<WireRecoverability> for Recoverability {
    fn from(value: WireRecoverability) -> Self {
        match value {
            WireRecoverability::Unknown => Self::Unknown,
            WireRecoverability::Recoverable => Self::Recoverable,
            WireRecoverability::Unrecoverable => Self::Unrecoverable,
        }
    }
}

impl TypedReport<ErrorSeverity> {
    fn error_report(&self) -> ErrorReport<'_> {
        ErrorReport {
            code: &self.code,
            component: &self.component,
            operation: &self.operation,
            severity: self.severity,
            recoverability: self.recoverability.into(),
        }
    }
}

impl TypedReport<DiagnosticSeverity> {
    fn diagnostic_report(&self) -> DiagnosticReport<'_> {
        DiagnosticReport {
            code: &self.code,
            component: &self.component,
            operation: &self.operation,
            severity: self.severity,
            recoverability: self.recoverability.into(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CrashOccurrence {
    app_id: String,
    event_id: String,
    occurred_at: u64,
    app_version: String,
}

impl Telemetry {
    /// Language-independent commands retain the same validation and privacy semantics.
    pub fn command(&self, command: Value) -> Result<Value, Error> {
        // The FFI has a byte cap as well. This cap protects in-process dynamic adapters.
        if serde_json::to_vec(&command)
            .map_err(|_| Error::InvalidInput("invalid command"))?
            .len()
            > 1_048_576
        {
            return Err(Error::InvalidInput("command exceeds size budget"));
        }
        let command: Command = serde_json::from_value(command)
            .map_err(|_| Error::InvalidInput("invalid command fields or operation"))?;
        match command {
            Command::SetConsent { category, enabled } => self.set_consent(category, enabled)?,
            Command::Event { name, properties } => self.event(&name, properties)?,
            Command::RegisterEvent { definition } => self.register_event(definition)?,
            Command::Action { id, result } => self.action(&id, result)?,
            Command::CaptureError { code, message } => self.capture_error(&code, &message)?,
            Command::EnableWindowedMetrics {} => self.enable_windowed_metrics()?,
            Command::RegisterErrorGroupingKey { key } => self.register_error_grouping_key(&key)?,
            Command::RegisterErrorContext { key, value } => {
                self.register_error_context(&key, &value)?
            }
            Command::ReportError { report } => self.report_error(report.error_report())?,
            Command::ReportErrorWithStack { report, stacktrace } => {
                self.report_error_with_stack(report.error_report(), &stacktrace)?
            }
            Command::ReportRecoveredCrash {
                report,
                stacktrace,
                occurrence,
            } => {
                let result = self.report_recovered_crash(
                    report.error_report(),
                    stacktrace.as_deref(),
                    RecoveredCrash {
                        app_id: &occurrence.app_id,
                        event_id: &occurrence.event_id,
                        occurred_at: occurrence.occurred_at,
                        app_version: &occurrence.app_version,
                    },
                )?;
                return Ok(json!({ "queued": result == CrashReportOutcome::Queued }));
            }
            Command::ReportGroupedError { key, report } => {
                self.report_grouped_error(report.error_report(), &key)?
            }
            Command::ReportErrorWithContext { key, value, report } => {
                self.report_error_with_context(report.error_report(), &key, &value)?
            }
            Command::ReportDiagnostic { report } => {
                self.report_diagnostic(report.diagnostic_report())?
            }
            Command::Log {
                report,
                message,
                grouping_key,
                context_key,
                context_value,
                info,
                stacktrace,
            } => {
                let info: Vec<(&str, Value)> = info
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.clone()))
                    .collect();
                let context = match (&context_key, &context_value) {
                    (Some(key), Some(value)) => Some((key.as_str(), value.as_str())),
                    (None, None) => None,
                    _ => {
                        return Err(Error::InvalidInput(
                            "log context key and value are required together",
                        ))
                    }
                };
                self.log(LogReport {
                    code: &report.code,
                    component: &report.component,
                    operation: &report.operation,
                    severity: report.severity,
                    recoverability: report.recoverability.into(),
                    message: message.as_deref(),
                    grouping_key: grouping_key.as_deref(),
                    context,
                    info: &info,
                    stacktrace: stacktrace.as_deref(),
                })?
            }
            Command::SetDiagnosticSampling {
                info_every,
                warn_every,
            } => self.set_diagnostic_sampling(info_every, warn_every)?,
            Command::LocalDiagnosticCounts {} => {
                let counts = self.local_diagnostic_counts();
                return Ok(json!({
                    "trace": counts.trace,
                    "debug": counts.debug,
                    "info_sampled_out": counts.info_sampled_out,
                    "warn_sampled_out": counts.warn_sampled_out,
                }));
            }
            Command::Increment { name, amount } => self.increment(&name, amount)?,
            Command::ScreenEnter { id } => self.screen_enter(&id)?,
            Command::ScreenLeave { id } => self.screen_leave(&id)?,
            Command::WorkflowStart { name } => {
                return self.workflow_start(&name).map(|id| json!({ "id": id }))
            }
            Command::WorkflowStep { id, step } => self.workflow_step(&id, &step)?,
            Command::WorkflowEnd { id, outcome } => self.workflow_end(&id, outcome)?,
            Command::Span {
                name,
                duration_ms,
                consent_epoch,
            } => self
                .state()?
                .record_span(&name, duration_ms, consent_epoch)?,
            Command::Lifecycle {
                window_id,
                visible,
                focused,
            } => self.lifecycle(&window_id, visible, focused)?,
            Command::Interaction {} => self.interaction()?,
            Command::Suspend { suspended } => self.suspend(suspended)?,
            Command::Checkpoint {} => self.checkpoint()?,
            Command::Flush { timeout_ms } => self.flush(command_timeout(timeout_ms)?)?,
            Command::Shutdown { timeout_ms } => self.shutdown(command_timeout(timeout_ms)?)?,
            Command::Diagnostics {} => {
                return serde_json::to_value(self.diagnostics())
                    .map_err(|_| Error::InvalidInput("cannot serialize diagnostics"))
            }
            Command::Aggregates {} => {
                return serde_json::to_value(self.aggregates())
                    .map_err(|_| Error::InvalidInput("cannot serialize aggregates"))
            }
            Command::Capabilities {} => return Ok(self.capabilities()),
        }
        Ok(json!({}))
    }
}

fn command_timeout(timeout_ms: u64) -> Result<Duration, Error> {
    if timeout_ms > 86_400_000 {
        return Err(Error::InvalidInput("timeout must not exceed one day"));
    }
    Ok(Duration::from_millis(timeout_ms))
}
