//! Shared privacy-enforcing telemetry engine. Network I/O runs on a worker.
mod aggregation;
mod command;
mod config;
mod diagnostic_sampling;
pub mod lifecycle;
mod metric_windows;
mod remote_settings;
#[cfg(test)]
mod tests;
mod worker;

pub use aggregation::{Aggregates, CounterAggregate, SpanAggregate, SPAN_BUCKET_BOUNDS_MS};
pub use config::Config;
pub use diagnostic_sampling::LocalDiagnosticCounts;
pub use telemetry_privacy::Consent;
pub use telemetry_queue::QueueConfig;
pub use telemetry_schema::{
    Category, DiagnosticSeverity, ErrorSeverity, Event, EventDefinition, Limits, LogSeverity,
    Properties, PropertyRule, RemoteSettings,
};
#[cfg(feature = "http")]
pub use telemetry_transport::OtlpHttpTransport;
pub use telemetry_transport::{DeliveryReport, ExportProtocol, Transport, TransportError};

use diagnostic_sampling::DiagnosticSampling;
use lifecycle::Lifecycle;
use metric_windows::MetricWindows;
use remote_settings::RemoteSettingsState;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use telemetry_privacy::PrivacyGate;
use telemetry_queue::{EventQueue, MemoryQueue};
use telemetry_schema::log::{
    info_properties, is_log_event, normalize_log_message, LOG_EVENT, LOG_MESSAGE_PROPERTY,
    LOG_STACK_EVENT,
};
use telemetry_schema::stack::{sanitize_stack, STACKTRACE_PROPERTY, STACK_ERROR_EVENT};
use telemetry_schema::{error_context, new_id, now_unix_ms, validate_id, Registry};

const MAX_STATE_ENTRIES: usize = 256;
const SDK_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    InvalidConfig(&'static str),
    InvalidInput(&'static str),
    UnknownEvent,
    Queue,
    Closed,
    DeadlineExceeded,
    Transport { retryable: bool },
    NoTransport,
    Capacity,
    Poisoned,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(reason) | Self::InvalidInput(reason) => f.write_str(reason),
            Self::UnknownEvent => f.write_str("event is not registered"),
            Self::Queue => f.write_str("telemetry queue operation failed"),
            Self::Closed => f.write_str("telemetry is shut down"),
            Self::DeadlineExceeded => {
                f.write_str("telemetry deadline exceeded; pending events retained")
            }
            Self::Transport { .. } => f.write_str("telemetry export failed"),
            Self::NoTransport => f.write_str("no exporter configured; pending events retained"),
            Self::Capacity => f.write_str("telemetry state limit reached"),
            Self::Poisoned => f.write_str("telemetry state is unavailable"),
        }
    }
}

impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ActionResult {
    Success,
    Failure,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowOutcome {
    Complete,
    Cancelled,
    Failed,
    Timeout,
}

/// Whether the caller can recover from a reported error.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Recoverability {
    Unknown,
    Recoverable,
    Unrecoverable,
}

/// A structured diagnostic. Use application-defined semantic identifiers
/// for `code`, `component`, and `operation`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ErrorReport<'a> {
    pub code: &'a str,
    pub component: &'a str,
    pub operation: &'a str,
    pub severity: ErrorSeverity,
    pub recoverability: Recoverability,
}

/// Identity and release metadata captured when a previous process crashed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveredCrash<'a> {
    pub app_id: &'a str,
    pub event_id: &'a str,
    pub occurred_at: u64,
    pub app_version: &'a str,
}

/// Whether a recovered report reached the configured queue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CrashReportOutcome {
    Queued,
    Denied,
}

/// A general log entry. It carries the same labels as a structured error and
/// may add a short message, a registered grouping key and a registered
/// context pair. Unlike an error it never opens an error group or an alert.
///
/// `message` is the only free text the SDK exports. It is trimmed, limited to
/// 500 characters, and sent as written, so never pass secrets or input the
/// user did not choose to send.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogReport<'a> {
    pub code: &'a str,
    pub component: &'a str,
    pub operation: &'a str,
    pub severity: LogSeverity,
    pub recoverability: Recoverability,
    pub message: Option<&'a str>,
    pub grouping_key: Option<&'a str>,
    pub context: Option<(&'a str, &'a str)>,
    /// Detail fields exported as `info.<name>`, for example
    /// `("cursor_position", json!("120,340"))`. At most 16. A value is a
    /// number, a boolean, or text with the same rules as `message`.
    pub info: &'a [(&'a str, Value)],
    /// A stack captured where the entry was written. It is sanitized like an
    /// error stack and sent only with Extended Support consent.
    pub stacktrace: Option<&'a str>,
}

/// A diagnostic below Error with fixed, application-defined labels.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DiagnosticReport<'a> {
    pub code: &'a str,
    pub component: &'a str,
    pub operation: &'a str,
    pub severity: DiagnosticSeverity,
    pub recoverability: Recoverability,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Diagnostics {
    pub queue_depth: usize,
    pub queued_bytes: usize,
    pub accepted: u64,
    pub dropped: u64,
    pub denied: u64,
    pub exporter_failures: u64,
    pub closed: bool,
    pub consent: BTreeMap<Category, bool>,
    pub consent_epoch: u64,
}

pub struct Telemetry {
    inner: Arc<Inner>,
}

struct Inner {
    state: Mutex<State>,
    changed: Condvar,
    /// Serializes consent withdrawal and sends without blocking normal collection.
    upload_gate: Mutex<()>,
    transport: Option<Arc<dyn Transport>>,
    handles: AtomicUsize,
}

struct State {
    config: Config,
    gate: PrivacyGate,
    registry: Registry,
    error_grouping_keys: BTreeSet<String>,
    error_context: BTreeMap<String, BTreeSet<String>>,
    diagnostic_sampling: DiagnosticSampling,
    queue: Box<dyn EventQueue>,
    session_id: Option<String>,
    consent_epoch: u64,
    lifecycle: Option<Lifecycle>,
    screens: BTreeMap<String, u64>,
    workflows: BTreeMap<String, Instant>,
    origin: Instant,
    diagnostics: Diagnostics,
    aggregates: Aggregates,
    metric_windows: Option<MetricWindows>,
    closing: bool,
    stopped: bool,
    requested: bool,
    flush_deadline: Option<Instant>,
    next_export: NextExport,
    remote_settings: RemoteSettingsState,
    retry_at: Instant,
    failures: u32,
    send_attempt: u64,
    last_permanent_error_attempt: u64,
}

/// Keep the scheduling anchor so an expiring upload policy cannot delay the
/// next ordinary export beyond the local interval.
enum NextExport {
    PeriodicSince(Instant),
    At(Instant),
}

impl Clone for Telemetry {
    fn clone(&self) -> Self {
        self.inner.handles.fetch_add(1, Ordering::Relaxed);
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl fmt::Debug for Telemetry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Telemetry")
            .field("diagnostics", &self.diagnostics())
            .finish_non_exhaustive()
    }
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        if self.inner.handles.fetch_sub(1, Ordering::AcqRel) == 1 {
            if let Ok(mut state) = self.inner.state.lock() {
                state.stopped = true;
                state.closing = true;
            }
            self.inner.changed.notify_all();
        }
    }
}

impl State {
    fn open(&self) -> Result<(), Error> {
        if self.closing || self.stopped {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }

    fn next_export_at(&self) -> Instant {
        match self.next_export {
            NextExport::PeriodicSince(anchor) => {
                let interval = self
                    .remote_settings
                    .active()
                    .map_or(self.config.flush_interval_ms, |settings| {
                        settings.upload_interval_ms
                    });
                anchor + Duration::from_millis(interval)
            }
            NextExport::At(time) => time,
        }
    }

    fn effective_batch_size(&self) -> usize {
        self.remote_settings
            .active()
            .map_or(self.config.batch_size, |settings| settings.batch_size)
    }

    fn tick(&self) -> u64 {
        self.origin.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
    }

    fn eligible(&mut self, category: Category) -> Result<bool, Error> {
        self.open()?;
        if !self.gate.enabled(category) {
            self.diagnostics.denied = self.diagnostics.denied.saturating_add(1);
            return Ok(false);
        }
        Ok(true)
    }

    fn emit(
        &mut self,
        name: &str,
        properties: Properties,
        workflow_id: Option<String>,
    ) -> Result<(), Error> {
        self.emit_at(name, properties, workflow_id, now_unix_ms())
    }

    fn emit_at(
        &mut self,
        name: &str,
        mut properties: Properties,
        workflow_id: Option<String>,
        occurred_at: u64,
    ) -> Result<(), Error> {
        let definition = self.registry.definition(name).ok_or(Error::UnknownEvent)?;
        if !self.gate.enabled(definition.category) {
            self.diagnostics.denied = self.diagnostics.denied.saturating_add(1);
            return Ok(());
        }
        if name == "error" || is_log_event(name) {
            if properties.get("grouping_key").is_some_and(|value| {
                value
                    .as_str()
                    .is_none_or(|key| !self.error_grouping_keys.contains(key))
            }) {
                return Err(Error::InvalidInput("error grouping key is not registered"));
            }
            let context =
                error_context(&properties).map_err(|error| Error::InvalidInput(error.0))?;
            if context.is_some_and(|(key, value)| {
                self.error_context
                    .get(key)
                    .is_none_or(|values| !values.contains(value))
            }) {
                return Err(Error::InvalidInput("error context pair is not registered"));
            }
        }
        self.gate.sanitize(definition, &mut properties);
        let category = definition.category;
        let event = self.event_envelope(name, category, properties, workflow_id, occurred_at);
        self.registry
            .validate(&event, &self.config.limits)
            .map_err(|_| Error::InvalidInput("event violates registry or data limits"))?;
        if name == "error"
            && event
                .properties
                .get("severity")
                .and_then(Value::as_str)
                .and_then(DiagnosticSeverity::from_exported_label)
                .is_some_and(|severity| !self.diagnostic_sampling.keep(severity))
        {
            return Ok(());
        }
        self.enqueue_event(event, now_unix_ms())
    }

    fn event_envelope(
        &self,
        name: &str,
        category: Category,
        properties: Properties,
        workflow_id: Option<String>,
        occurred_at: u64,
    ) -> Event {
        Event {
            schema_version: 1,
            event_id: new_id(),
            app_id: self.config.app_id.clone(),
            app_version: self.config.app_version.clone(),
            platform: std::env::consts::OS.to_owned(),
            sdk_version: SDK_VERSION.to_owned(),
            category,
            event_name: name.to_owned(),
            occurred_at,
            properties,
            session_id: if category == Category::UsageSession {
                self.session_id.clone()
            } else {
                None
            },
            workflow_id,
        }
    }

    fn enqueue_event(&mut self, event: Event, queued_at: u64) -> Result<(), Error> {
        let dropped = self
            .queue
            .enqueue(event, queued_at)
            .map_err(|_| Error::Queue)?;
        self.diagnostics.accepted = self.diagnostics.accepted.saturating_add(1);
        self.diagnostics.dropped = self.diagnostics.dropped.saturating_add(dropped as u64);
        Ok(())
    }

    fn running_time(&mut self) -> u64 {
        let tick = self.tick();
        self.lifecycle.as_mut().map_or(0, |lifecycle| {
            lifecycle.advance(tick);
            lifecycle.totals().running_ms
        })
    }

    fn diagnostic_snapshot(&self) -> Diagnostics {
        Diagnostics {
            queue_depth: self.queue.len(),
            queued_bytes: self.queue.byte_len(),
            closed: self.closing || self.stopped,
            consent: Category::ALL
                .into_iter()
                .map(|category| (category, self.gate.enabled(category)))
                .collect(),
            consent_epoch: self.consent_epoch,
            ..self.diagnostics.clone()
        }
    }

    fn close_metric_windows(&mut self, now: Instant) -> Result<(), Error> {
        let Some(mut windows) = self.metric_windows.take() else {
            return Ok(());
        };
        let result = windows.advance(now, |name, properties, end_ms| {
            match self.emit_at(name, properties, None, end_ms) {
                Err(Error::InvalidInput(_)) => {
                    self.diagnostics.dropped = self.diagnostics.dropped.saturating_add(1);
                    Ok(())
                }
                result => result,
            }
        });
        self.metric_windows = Some(windows);
        result
    }

    fn validate_metric_name(&self, name: &str) -> Result<(), Error> {
        validate_id(name).map_err(|_| Error::InvalidInput("invalid metric identifier"))?;
        if name.len() > self.config.limits.max_string_bytes {
            return Err(Error::InvalidInput(
                "metric identifier exceeds string budget",
            ));
        }
        Ok(())
    }

    fn record_span(
        &mut self,
        name: &str,
        duration_ms: f64,
        epoch: Option<u64>,
    ) -> Result<(), Error> {
        if !self.eligible(Category::Performance)?
            || epoch.is_some_and(|epoch| epoch != self.consent_epoch)
        {
            return Ok(());
        }
        if !duration_ms.is_finite() || duration_ms < 0.0 {
            return Err(Error::InvalidInput(
                "span duration must be finite and nonnegative",
            ));
        }
        if let Some(existing) = self.aggregates.spans.get(name) {
            if !(existing.sum_ms + duration_ms).is_finite() {
                return Err(Error::InvalidInput("span aggregate exceeds numeric budget"));
            }
        } else if self.aggregates.spans.len() >= MAX_STATE_ENTRIES {
            return Err(Error::Capacity);
        }
        if self.metric_windows.is_some() {
            self.validate_metric_name(name)?;
            self.close_metric_windows(Instant::now())?;
            self.metric_windows
                .as_mut()
                .expect("windowing remains enabled")
                .aggregates
                .spans
                .entry(name.to_owned())
                .and_modify(|aggregate| aggregate.add(duration_ms))
                .or_insert_with(|| SpanAggregate::new(duration_ms));
        } else {
            self.emit(
                "span",
                props([("name", json!(name)), ("duration_ms", json!(duration_ms))]),
                None,
            )?;
        }
        self.aggregates
            .spans
            .entry(name.to_owned())
            .and_modify(|aggregate| aggregate.add(duration_ms))
            .or_insert_with(|| SpanAggregate::new(duration_ms));
        Ok(())
    }
}

fn props(values: impl IntoIterator<Item = (&'static str, Value)>) -> Properties {
    values
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect()
}

fn stack_error_properties(report: ErrorReport<'_>, stacktrace: Option<&str>) -> Properties {
    let mut properties = diagnostic_properties(
        report.code,
        report.component,
        report.operation,
        report.severity,
        report.recoverability,
    );
    if let Some(frames) = stacktrace.and_then(sanitize_stack) {
        properties.insert(STACKTRACE_PROPERTY.to_owned(), Value::String(frames));
    }
    properties
}

fn diagnostic_properties(
    code: &str,
    component: &str,
    operation: &str,
    severity: impl Serialize,
    recoverability: Recoverability,
) -> Properties {
    props([
        ("code", json!(code)),
        ("component", json!(component)),
        ("operation", json!(operation)),
        ("severity", json!(severity)),
        ("recoverability", json!(recoverability)),
    ])
}

impl Telemetry {
    pub fn init(config: Config) -> Result<Self, Error> {
        let transport: Option<Arc<dyn Transport>> = if let Some(endpoint) = &config.endpoint {
            #[cfg(feature = "http")]
            {
                let transport: Arc<dyn Transport> = match config.export_protocol {
                    ExportProtocol::OtlpHttpJson => Arc::new(
                        telemetry_transport::OtlpHttpTransport::new(
                            endpoint,
                            config.ingestion_token.clone(),
                            config.otlp_headers.clone(),
                            config.allow_insecure_loopback,
                        )
                        .map_err(|_| Error::InvalidConfig("invalid OTLP exporter configuration"))?,
                    ),
                    ExportProtocol::LegacyJson => Arc::new(
                        telemetry_transport::HttpTransport::new(
                            endpoint,
                            config.ingestion_token.clone(),
                        )
                        .map_err(|_| {
                            Error::InvalidConfig("invalid HTTPS exporter configuration")
                        })?,
                    ),
                };
                Some(transport)
            }
            #[cfg(not(feature = "http"))]
            {
                let _ = endpoint;
                return Err(Error::InvalidConfig("HTTP exporter feature is not enabled"));
            }
        } else {
            None
        };
        Self::build(config, transport)
    }

    pub fn with_transport(config: Config, transport: Arc<dyn Transport>) -> Result<Self, Error> {
        Self::build(config, Some(transport))
    }

    fn build(mut config: Config, transport: Option<Arc<dyn Transport>>) -> Result<Self, Error> {
        if config.export_protocol == ExportProtocol::LegacyJson
            && (!config.otlp_headers.is_empty() || config.allow_insecure_loopback)
        {
            return Err(Error::InvalidConfig(
                "OTLP options cannot be used with the legacy exporter",
            ));
        }
        validate_id(&config.app_id)
            .map_err(|_| Error::InvalidConfig("app_id must be a semantic identifier"))?;
        if config.app_version.is_empty() || config.app_version.len() > 128 {
            return Err(Error::InvalidConfig(
                "app_version length must be 1..128 bytes",
            ));
        }
        config
            .queue
            .validate()
            .map_err(|_| Error::InvalidConfig("invalid queue limits"))?;
        config
            .limits
            .validate()
            .map_err(|_| Error::InvalidConfig("invalid event limits"))?;
        if config.batch_size == 0 || config.batch_size > 1_024 {
            return Err(Error::InvalidConfig("batch_size must be 1..1024"));
        }
        if !(1..=86_400_000).contains(&config.idle_threshold_ms) {
            return Err(Error::InvalidConfig(
                "idle_threshold_ms must be 1..86400000",
            ));
        }
        if !(10..=3_600_000).contains(&config.flush_interval_ms) {
            return Err(Error::InvalidConfig(
                "flush_interval_ms must be 10..3600000",
            ));
        }
        let mut queue: Box<dyn EventQueue> = if let Some(path) = &config.sqlite_path {
            #[cfg(feature = "sqlite")]
            {
                Box::new(
                    telemetry_queue::SqliteQueue::open(path, config.queue.clone())
                        .map_err(|_| Error::Queue)?,
                )
            }
            #[cfg(not(feature = "sqlite"))]
            {
                let _ = path;
                return Err(Error::InvalidConfig("SQLite feature is not enabled"));
            }
        } else {
            Box::new(MemoryQueue::new(config.queue.clone()).map_err(|_| Error::Queue)?)
        };
        let gate = PrivacyGate::new(config.consent.clone(), config.essential_operations_reviewed);
        let registry = Registry::default();
        queue
            .retain_categories(&gate.allowed_categories())
            .map_err(|_| Error::Queue)?;
        let invalid: Vec<String> = queue
            .batch(usize::MAX, now_unix_ms())
            .map_err(|_| Error::Queue)?
            .into_iter()
            .filter(|event| {
                event.app_id != config.app_id || registry.validate(event, &config.limits).is_err()
            })
            .map(|event| event.event_id)
            .collect();
        queue.acknowledge(&invalid).map_err(|_| Error::Queue)?;
        let session_enabled = gate.enabled(Category::UsageSession);
        // Tokens and local filesystem locations are needed only during initialization.
        config.ingestion_token = None;
        config.otlp_headers.clear();
        config.sqlite_path = None;
        let now = Instant::now();
        let inner = Arc::new(Inner {
            state: Mutex::new(State {
                lifecycle: session_enabled.then(|| Lifecycle::new(0, config.idle_threshold_ms)),
                session_id: session_enabled.then(new_id),
                config,
                gate,
                registry,
                error_grouping_keys: BTreeSet::new(),
                error_context: BTreeMap::new(),
                diagnostic_sampling: DiagnosticSampling::default(),
                queue,
                consent_epoch: 0,
                screens: BTreeMap::new(),
                workflows: BTreeMap::new(),
                origin: now,
                diagnostics: Diagnostics {
                    dropped: invalid.len() as u64,
                    ..Diagnostics::default()
                },
                aggregates: Aggregates::default(),
                metric_windows: None,
                closing: false,
                stopped: false,
                requested: false,
                flush_deadline: None,
                next_export: NextExport::PeriodicSince(now),
                remote_settings: RemoteSettingsState::default(),
                retry_at: now,
                failures: 0,
                send_attempt: 0,
                last_permanent_error_attempt: 0,
            }),
            changed: Condvar::new(),
            upload_gate: Mutex::new(()),
            transport,
            handles: AtomicUsize::new(1),
        });
        if inner.transport.is_some() {
            worker::start(&inner)?;
        }
        Ok(Self { inner })
    }

    fn state(&self) -> Result<MutexGuard<'_, State>, Error> {
        self.inner.state.lock().map_err(|_| Error::Poisoned)
    }

    /// Applies a host-fetched upload policy to this instance. Collection and
    /// consent are separate. On expiry the original local settings apply again.
    /// Automatic exports under an active policy send one batch per interval.
    pub fn apply_remote_settings(&self, settings: RemoteSettings) -> Result<(), Error> {
        let mut state = self.state()?;
        state.open()?;
        let State {
            remote_settings,
            config,
            ..
        } = &mut *state;
        remote_settings.apply(settings, config, Instant::now(), now_unix_ms())?;
        self.inner.changed.notify_all();
        Ok(())
    }

    pub fn set_consent(&self, category: Category, enabled: bool) -> Result<(), Error> {
        let _upload = self.inner.upload_gate.lock().map_err(|_| Error::Poisoned)?;
        let mut state = self.state()?;
        state.open()?;
        let was_enabled = state.gate.enabled(category);
        state.gate.set_consent(category, enabled);
        let is_enabled = state.gate.enabled(category);
        if was_enabled != is_enabled {
            state.consent_epoch = state.consent_epoch.wrapping_add(1);
        }
        if !is_enabled {
            match category {
                Category::Diagnostics => state.diagnostic_sampling.reset(),
                Category::UsageAggregate => {
                    state.aggregates.counters.clear();
                    if let Some(windows) = &mut state.metric_windows {
                        windows.aggregates.counters.clear();
                    }
                }
                Category::Performance => {
                    state.aggregates.spans.clear();
                    if let Some(windows) = &mut state.metric_windows {
                        windows.aggregates.spans.clear();
                    }
                }
                _ => {}
            }
        }
        if category == Category::UsageSession && was_enabled != is_enabled {
            state.session_id = is_enabled.then(new_id);
            state.screens.clear();
            state.workflows.clear();
            state.lifecycle = if is_enabled {
                Some(Lifecycle::new(state.tick(), state.config.idle_threshold_ms))
            } else {
                None
            };
        }
        let allowed = state.gate.allowed_categories();
        let before = state.queue.len();
        if state.queue.retain_categories(&allowed).is_err() {
            // A failed purge must never leave an exporter able to transmit old records.
            state.stopped = true;
            state.closing = true;
            self.inner.changed.notify_all();
            return Err(Error::Queue);
        }
        state.diagnostics.dropped = state
            .diagnostics
            .dropped
            .saturating_add(before.saturating_sub(state.queue.len()) as u64);
        self.inner.changed.notify_all();
        Ok(())
    }

    pub fn register_event(&self, definition: EventDefinition) -> Result<(), Error> {
        let mut state = self.state()?;
        state.open()?;
        state
            .registry
            .register(definition)
            .map_err(|_| Error::InvalidInput("invalid or duplicate event definition"))
    }

    /// Registers a fixed semantic identifier for this SDK instance.
    /// Up to 256 labels can be registered. Duplicate registration is harmless.
    /// Register the label on each new instance before reporting grouped errors.
    pub fn register_error_grouping_key(&self, key: &str) -> Result<(), Error> {
        let mut state = self.state()?;
        state.open()?;
        validate_id(key).map_err(|_| Error::InvalidInput("invalid error grouping key"))?;
        if state.error_grouping_keys.contains(key) {
            return Ok(());
        }
        if state.error_grouping_keys.len() >= MAX_STATE_ENTRIES {
            return Err(Error::Capacity);
        }
        state.error_grouping_keys.insert(key.to_owned());
        Ok(())
    }

    /// Registers one fixed context key and value pair on this SDK instance.
    /// Up to 256 pairs can be registered. Duplicate registration is harmless.
    pub fn register_error_context(&self, key: &str, value: &str) -> Result<(), Error> {
        let mut state = self.state()?;
        state.open()?;
        if validate_id(key).is_err() || validate_id(value).is_err() {
            return Err(Error::InvalidInput("invalid error context pair"));
        }
        if state
            .error_context
            .get(key)
            .is_some_and(|values| values.contains(value))
        {
            return Ok(());
        }
        if state
            .error_context
            .values()
            .map(BTreeSet::len)
            .sum::<usize>()
            >= MAX_STATE_ENTRIES
        {
            return Err(Error::Capacity);
        }
        state
            .error_context
            .entry(key.to_owned())
            .or_default()
            .insert(value.to_owned());
        Ok(())
    }

    pub fn event(&self, name: &str, properties: Properties) -> Result<(), Error> {
        let mut state = self.state()?;
        state.open()?;
        if name == STACK_ERROR_EVENT || name == LOG_STACK_EVENT {
            return Err(Error::InvalidInput(
                "use the structured stack reporting API",
            ));
        }
        state.emit(name, properties, None)
    }

    fn builtin(
        &self,
        category: Category,
        name: &str,
        properties: impl FnOnce() -> Properties,
    ) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(category)? {
            return Ok(());
        }
        state.emit(name, properties(), None)
    }

    pub fn action(&self, id: &str, result: ActionResult) -> Result<(), Error> {
        self.builtin(Category::UsageAggregate, "action", || {
            props([("id", json!(id)), ("result", json!(result))])
        })
    }

    pub fn capture_error(&self, code: &str, message: &str) -> Result<(), Error> {
        // Never copy raw exception content, even temporarily, into the event model.
        let _ = message;
        self.builtin(Category::Diagnostics, "error", || {
            props([("code", json!(code)), ("message", json!("[redacted]"))])
        })
    }

    /// Queues a structured error after diagnostic consent is granted.
    /// No exception text or arbitrary context is accepted.
    pub fn report_error(&self, report: ErrorReport<'_>) -> Result<(), Error> {
        self.report_structured_error(report, None, None)
    }

    /// Queue a structured error with sanitized frames after Extended Support
    /// consent. With Extended Support disabled, ordinary diagnostic consent
    /// controls reporting and the supplied stack is left untouched.
    pub fn report_error_with_stack(
        &self,
        report: ErrorReport<'_>,
        stacktrace: &str,
    ) -> Result<(), Error> {
        let mut state = self.state()?;
        state.open()?;
        if state.gate.enabled(Category::ExtendedSupport) {
            state.emit(
                STACK_ERROR_EVENT,
                stack_error_properties(report, Some(stacktrace)),
                None,
            )
        } else {
            state.emit("error", stack_error_properties(report, None), None)
        }
    }

    /// Requeue a fatal report from local recovery storage with its original
    /// event identity, timestamp, and app release. Reuse the same event ID on
    /// retry. A queue receipt alone does not confirm delivery.
    pub fn report_recovered_crash(
        &self,
        report: ErrorReport<'_>,
        stacktrace: Option<&str>,
        occurrence: RecoveredCrash<'_>,
    ) -> Result<CrashReportOutcome, Error> {
        let mut state = self.state()?;
        if occurrence.app_id != state.config.app_id {
            return Err(Error::InvalidInput(
                "crash report belongs to another application",
            ));
        }
        if !state.eligible(Category::ExtendedSupport)? {
            return Ok(CrashReportOutcome::Denied);
        }
        if report.severity != ErrorSeverity::Fatal || occurrence.occurred_at == 0 {
            return Err(Error::InvalidInput("invalid recovered crash report"));
        }
        let mut event = state.event_envelope(
            STACK_ERROR_EVENT,
            Category::ExtendedSupport,
            stack_error_properties(report, stacktrace),
            None,
            occurrence.occurred_at,
        );
        event.event_id = occurrence.event_id.to_owned();
        event.app_version = occurrence.app_version.to_owned();
        state
            .registry
            .validate(&event, &state.config.limits)
            .map_err(|_| Error::InvalidInput("recovered crash violates registry or data limits"))?;
        let queued_at = now_unix_ms();
        if !state
            .queue
            .contains_event(occurrence.event_id, queued_at)
            .map_err(|_| Error::Queue)?
        {
            state.enqueue_event(event, queued_at)?;
            if !state
                .queue
                .contains_event(occurrence.event_id, queued_at)
                .map_err(|_| Error::Queue)?
            {
                return Err(Error::Queue);
            }
        }
        Ok(CrashReportOutcome::Queued)
    }

    /// Queues a structured error with a previously registered grouping key.
    /// The diagnostic consent setting applies to this report.
    pub fn report_grouped_error(&self, report: ErrorReport<'_>, key: &str) -> Result<(), Error> {
        self.report_structured_error(report, Some(key), None)
    }

    /// Queues a structured error with an exact registered context pair.
    /// The diagnostic consent setting applies to this report.
    pub fn report_error_with_context(
        &self,
        report: ErrorReport<'_>,
        key: &str,
        value: &str,
    ) -> Result<(), Error> {
        self.report_structured_error(report, None, Some((key, value)))
    }

    fn report_structured_error(
        &self,
        report: ErrorReport<'_>,
        grouping_key: Option<&str>,
        context: Option<(&str, &str)>,
    ) -> Result<(), Error> {
        self.builtin(Category::Diagnostics, "error", || {
            let mut properties = diagnostic_properties(
                report.code,
                report.component,
                report.operation,
                report.severity,
                report.recoverability,
            );
            if let Some(key) = grouping_key {
                properties.insert("grouping_key".to_owned(), json!(key));
            }
            if let Some((key, value)) = context {
                properties.insert("context_key".to_owned(), json!(key));
                properties.insert("context_value".to_owned(), json!(value));
            }
            properties
        })
    }

    /// Queues a general log entry after diagnostic consent is granted.
    /// Log entries are not sampled. A grouping key or context pair must be
    /// registered first, as for structured errors. A supplied stack is sent
    /// only while Extended Support consent is enabled; otherwise the entry is
    /// queued without it under diagnostic consent.
    pub fn log(&self, report: LogReport<'_>) -> Result<(), Error> {
        let mut state = self.state()?;
        state.open()?;
        let with_stack =
            report.stacktrace.is_some() && state.gate.enabled(Category::ExtendedSupport);
        let (name, category) = if with_stack {
            (LOG_STACK_EVENT, Category::ExtendedSupport)
        } else {
            (LOG_EVENT, Category::Diagnostics)
        };
        if !state.eligible(category)? {
            return Ok(());
        }
        let mut properties = diagnostic_properties(
            report.code,
            report.component,
            report.operation,
            report.severity,
            report.recoverability,
        );
        if let Some(message) = report.message {
            let message =
                normalize_log_message(message).ok_or(Error::InvalidInput("invalid log message"))?;
            properties.insert(LOG_MESSAGE_PROPERTY.to_owned(), Value::String(message));
        }
        if let Some(key) = report.grouping_key {
            properties.insert("grouping_key".to_owned(), json!(key));
        }
        if let Some((key, value)) = report.context {
            properties.insert("context_key".to_owned(), json!(key));
            properties.insert("context_value".to_owned(), json!(value));
        }
        properties.extend(
            info_properties(report.info.iter().map(|(name, value)| (*name, value)))
                .ok_or(Error::InvalidInput("invalid log info field"))?,
        );
        if with_stack {
            if let Some(frames) = report.stacktrace.and_then(sanitize_stack) {
                properties.insert(STACKTRACE_PROPERTY.to_owned(), Value::String(frames));
            }
        }
        state.emit(name, properties, None)
    }

    /// Sets the period for deterministic Info and Warn sampling.
    /// The first eligible report and each Nth report after it are retained.
    /// Each period is 1 through 1,024. Defaults are 10 for Info and 2 for Warn.
    pub fn set_diagnostic_sampling(&self, info_every: u32, warn_every: u32) -> Result<(), Error> {
        let mut state = self.state()?;
        state.open()?;
        if !(1..=1_024).contains(&info_every) || !(1..=1_024).contains(&warn_every) {
            return Err(Error::InvalidInput(
                "diagnostic sampling periods must be 1..1024",
            ));
        }
        state.diagnostic_sampling.configure(info_every, warn_every);
        Ok(())
    }

    /// Records a consented, structured diagnostic. Trace and Debug increment
    /// local counters. Info and Warn are subject to the configured sampling.
    pub fn report_diagnostic(&self, report: DiagnosticReport<'_>) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::Diagnostics)? {
            return Ok(());
        }
        match report.severity {
            DiagnosticSeverity::Trace | DiagnosticSeverity::Debug => {
                for label in [report.code, report.component, report.operation] {
                    if validate_id(label).is_err()
                        || label.len() > state.config.limits.max_string_bytes
                    {
                        return Err(Error::InvalidInput("invalid local diagnostic identifier"));
                    }
                }
                state.diagnostic_sampling.count_local(report.severity);
                Ok(())
            }
            DiagnosticSeverity::Info | DiagnosticSeverity::Warn => state.emit(
                "error",
                diagnostic_properties(
                    report.code,
                    report.component,
                    report.operation,
                    report.severity,
                    report.recoverability,
                ),
                None,
            ),
        }
    }

    pub fn local_diagnostic_counts(&self) -> LocalDiagnosticCounts {
        self.state()
            .map(|state| state.diagnostic_sampling.counts)
            .unwrap_or_default()
    }

    /// Exports subsequent increments and spans as consented 60-second UTC
    /// windows. The cumulative values returned by `aggregates()` are unchanged.
    /// The open window remains in memory until its time boundary, including
    /// across explicit flushes. Calling this method again preserves the window.
    pub fn enable_windowed_metrics(&self) -> Result<(), Error> {
        let mut state = self.state()?;
        state.open()?;
        const WINDOW_EVENT_BUDGET: usize = 1024;
        if state.config.limits.max_properties < 14
            || state.config.limits.max_event_bytes < WINDOW_EVENT_BUDGET
            || state.config.queue.max_bytes < WINDOW_EVENT_BUDGET
        {
            return Err(Error::InvalidConfig(
                "event or queue limits are too small for metric windows",
            ));
        }
        if state.metric_windows.is_none() {
            state.metric_windows = Some(MetricWindows::new());
        }
        Ok(())
    }

    /// Rejects a nonfinite amount or sum before enqueueing or changing the aggregate.
    pub fn increment(&self, name: &str, amount: f64) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageAggregate)? {
            return Ok(());
        }
        if !amount.is_finite() {
            return Err(Error::InvalidInput("metric amount must be finite"));
        }
        if let Some(existing) = state.aggregates.counters.get(name) {
            if !(existing.sum + amount).is_finite() {
                return Err(Error::InvalidInput(
                    "counter aggregate exceeds numeric budget",
                ));
            }
        } else if state.aggregates.counters.len() >= MAX_STATE_ENTRIES {
            return Err(Error::Capacity);
        }
        if state.metric_windows.is_some() {
            state.validate_metric_name(name)?;
            state.close_metric_windows(Instant::now())?;
            let counters = &mut state
                .metric_windows
                .as_mut()
                .expect("windowing remains enabled")
                .aggregates
                .counters;
            let aggregate = counters.entry(name.to_owned()).or_default();
            if !(aggregate.sum + amount).is_finite() {
                return Err(Error::InvalidInput("counter window exceeds numeric budget"));
            }
            aggregate.add(amount);
        } else {
            state.emit(
                "metric.increment",
                props([("name", json!(name)), ("amount", json!(amount))]),
                None,
            )?;
        }
        state
            .aggregates
            .counters
            .entry(name.to_owned())
            .or_default()
            .add(amount);
        Ok(())
    }

    pub fn screen_enter(&self, id: &str) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageSession)? {
            return Ok(());
        }
        validate_id(id).map_err(|_| Error::InvalidInput("invalid screen identifier"))?;
        if state.screens.contains_key(id) {
            return Err(Error::InvalidInput("screen is already entered"));
        }
        if state.screens.len() >= MAX_STATE_ENTRIES {
            return Err(Error::Capacity);
        }
        let running = state.running_time();
        state.emit("screen.enter", props([("id", json!(id))]), None)?;
        state.screens.insert(id.to_owned(), running);
        Ok(())
    }

    pub fn screen_leave(&self, id: &str) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageSession)? {
            return Ok(());
        }
        let entered = *state
            .screens
            .get(id)
            .ok_or(Error::InvalidInput("screen is not entered"))?;
        let duration = state.running_time().saturating_sub(entered);
        state.emit(
            "screen.leave",
            props([("id", json!(id)), ("duration_ms", json!(duration))]),
            None,
        )?;
        state.screens.remove(id);
        Ok(())
    }

    pub fn workflow_start(&self, name: &str) -> Result<String, Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageSession)? {
            return Ok(String::new());
        }
        validate_id(name).map_err(|_| Error::InvalidInput("invalid workflow identifier"))?;
        if state.workflows.len() >= MAX_STATE_ENTRIES {
            return Err(Error::Capacity);
        }
        let id = new_id();
        state.emit(
            "workflow.start",
            props([("name", json!(name))]),
            Some(id.clone()),
        )?;
        state.workflows.insert(id.clone(), Instant::now());
        Ok(id)
    }

    pub fn workflow_step(&self, id: &str, step: &str) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageSession)? || id.is_empty() {
            return Ok(());
        }
        if !state.workflows.contains_key(id) {
            return Err(Error::InvalidInput("unknown workflow"));
        }
        state.emit(
            "workflow.step",
            props([("step", json!(step))]),
            Some(id.to_owned()),
        )
    }

    pub fn workflow_end(&self, id: &str, outcome: WorkflowOutcome) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageSession)? || id.is_empty() {
            return Ok(());
        }
        let started = state
            .workflows
            .get(id)
            .ok_or(Error::InvalidInput("unknown workflow"))?;
        let duration = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        state.emit(
            "workflow.end",
            props([
                ("outcome", json!(outcome)),
                ("duration_ms", json!(duration)),
            ]),
            Some(id.to_owned()),
        )?;
        state.workflows.remove(id);
        Ok(())
    }

    pub fn span(&self, name: &str) -> Result<Span, Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::Performance)? {
            return Ok(Span {
                sdk: None,
                name: None,
                started: None,
                epoch: 0,
            });
        }
        validate_id(name).map_err(|_| Error::InvalidInput("invalid span identifier"))?;
        Ok(Span {
            sdk: Some(self.clone()),
            name: Some(name.to_owned()),
            started: Some(Instant::now()),
            epoch: state.consent_epoch,
        })
    }

    /// Rejects a nonfinite duration or sum before enqueueing or changing any histogram field.
    pub fn record_span(&self, name: &str, duration_ms: f64) -> Result<(), Error> {
        self.state()?.record_span(name, duration_ms, None)
    }

    pub fn lifecycle(&self, window_id: &str, visible: bool, focused: bool) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageSession)? {
            return Ok(());
        }
        validate_id(window_id).map_err(|_| Error::InvalidInput("invalid window identifier"))?;
        let now = state.tick();
        if !state
            .lifecycle
            .as_mut()
            .expect("enabled session has lifecycle")
            .window(window_id, visible, focused, now)
        {
            return Err(Error::Capacity);
        }
        Ok(())
    }

    pub fn interaction(&self) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageSession)? {
            return Ok(());
        }
        let now = state.tick();
        state
            .lifecycle
            .as_mut()
            .expect("enabled session has lifecycle")
            .interaction(now);
        Ok(())
    }

    pub fn suspend(&self, suspended: bool) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageSession)? {
            return Ok(());
        }
        let now = state.tick();
        state
            .lifecycle
            .as_mut()
            .expect("enabled session has lifecycle")
            .suspend(suspended, now);
        Ok(())
    }

    pub fn checkpoint(&self) -> Result<(), Error> {
        let mut state = self.state()?;
        if !state.eligible(Category::UsageSession)? {
            return Ok(());
        }
        let now = state.tick();
        let lifecycle = state
            .lifecycle
            .as_mut()
            .expect("enabled session has lifecycle");
        lifecycle.advance(now);
        let totals = lifecycle.totals();
        state.emit(
            "lifecycle.checkpoint",
            props([
                ("running_ms", json!(totals.running_ms)),
                ("foreground_visible_ms", json!(totals.foreground_visible_ms)),
                ("focused_ms", json!(totals.focused_ms)),
                ("interaction_active_ms", json!(totals.interaction_active_ms)),
                ("idle_ms", json!(totals.idle_ms)),
            ]),
            None,
        )
    }

    pub fn flush(&self, timeout: Duration) -> Result<(), Error> {
        self.flush_inner(timeout, false)
    }

    fn flush_inner(&self, timeout: Duration, allow_closing: bool) -> Result<(), Error> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::InvalidInput("invalid flush timeout"))?;
        let mut state = self.state()?;
        if !allow_closing {
            state.open()?;
        }
        state.close_metric_windows(Instant::now())?;
        if state.queue.is_empty() {
            return Ok(());
        }
        if self.inner.transport.is_none() {
            return Err(Error::NoTransport);
        }
        let initial_attempt = state.send_attempt;
        state.requested = true;
        state.flush_deadline = Some(
            state
                .flush_deadline
                .map_or(deadline, |old| old.min(deadline)),
        );
        self.inner.changed.notify_all();
        loop {
            if state.last_permanent_error_attempt > initial_attempt {
                return Err(Error::Transport { retryable: false });
            }
            if state.queue.is_empty() {
                return Ok(());
            }
            if state.stopped {
                return Err(Error::Closed);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                if state.flush_deadline == Some(deadline) {
                    state.flush_deadline = None;
                }
                return Err(Error::DeadlineExceeded);
            }
            let (next, _) = self
                .inner
                .changed
                .wait_timeout(state, remaining)
                .map_err(|_| Error::Poisoned)?;
            state = next;
        }
    }

    pub fn shutdown(&self, timeout: Duration) -> Result<(), Error> {
        {
            let mut state = self.state()?;
            if state.stopped {
                return Ok(());
            }
            state.closing = true;
        }
        let result = self.flush_inner(timeout, true);
        let mut state = self.state()?;
        state.stopped = true;
        state.closing = true;
        self.inner.changed.notify_all();
        result
    }

    pub fn diagnostics(&self) -> Diagnostics {
        self.state()
            .map(|state| state.diagnostic_snapshot())
            .unwrap_or(Diagnostics {
                closed: true,
                ..Diagnostics::default()
            })
    }

    pub fn aggregates(&self) -> Aggregates {
        self.state()
            .map(|state| state.aggregates.clone())
            .unwrap_or_default()
    }

    pub fn capabilities(&self) -> Value {
        json!({
            "schema_version": 1,
            "sdk_version": SDK_VERSION,
            "privacy_enforcement": true,
            "memory_queue": true,
            "sqlite": cfg!(feature = "sqlite"),
            "http": cfg!(feature = "http"),
            "otlp_http_json": cfg!(feature = "http"),
            "legacy_json": cfg!(feature = "http"),
            "distributed_trace_context": false,
            "export_protocol": self.state().map(|state| state.config.export_protocol).unwrap_or_default(),
            "configured_transport": self.inner.transport.is_some(),
            "normalized_lifecycle": true,
            "automatic_platform_lifecycle": false,
            "encrypted_persistence": false,
            "native_crash_capture": false,
            "crash_session_recovery": false,
            "stack_traces": true,
            "general_log": true,
            "recovered_crash_reporting": true,
            "automatic_process_metrics": false,
            "browser_indexeddb": false
        })
    }
}

/// A span records at most once. A revoked/regranted consent epoch invalidates it.
pub struct Span {
    sdk: Option<Telemetry>,
    name: Option<String>,
    started: Option<Instant>,
    epoch: u64,
}

impl Span {
    fn emit_once(&mut self) -> Result<(), Error> {
        let Some(sdk) = self.sdk.take() else {
            return Ok(());
        };
        let Some(name) = self.name.take() else {
            return Ok(());
        };
        let Some(started) = self.started.take() else {
            return Ok(());
        };
        let mut state = sdk.state()?;
        if state.closing
            || state.stopped
            || state.consent_epoch != self.epoch
            || !state.gate.enabled(Category::Performance)
        {
            return Ok(());
        }
        state.record_span(
            &name,
            started.elapsed().as_secs_f64() * 1_000.0,
            Some(self.epoch),
        )
    }

    pub fn finish(mut self) -> Result<(), Error> {
        self.emit_once()
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        let _ = self.emit_once();
    }
}
