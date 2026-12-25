use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::mpsc;
use std::thread;

#[derive(Default)]
struct RecordingTransport {
    events: Mutex<Vec<Event>>,
    threads: Mutex<Vec<thread::ThreadId>>,
}

impl Transport for RecordingTransport {
    fn send(&self, events: &[Event], _timeout: Duration) -> Result<(), TransportError> {
        self.events.lock().unwrap().extend_from_slice(events);
        self.threads.lock().unwrap().push(thread::current().id());
        Ok(())
    }
}

fn config() -> Config {
    Config::new("example.app", "1.0.0")
}

fn enabled_config() -> Config {
    let mut config = config();
    for category in Category::ALL {
        config.consent.set(category, true);
    }
    config
}

#[test]
fn defaults_do_not_collect_state_even_for_invalid_private_values() {
    let sdk = Telemetry::init(config()).unwrap();
    sdk.action("private/path", ActionResult::Success).unwrap();
    sdk.capture_error("error", "password=secret").unwrap();
    sdk.increment("counter", f64::NAN).unwrap();
    sdk.screen_enter("private/path").unwrap();
    sdk.lifecycle("private/path", true, true).unwrap();
    assert!(sdk.workflow_start("private/path").unwrap().is_empty());
    let span = sdk.span("private/path").unwrap();
    assert!(span.sdk.is_none());
    assert!(span.name.is_none());
    let state = sdk.state().unwrap();
    assert!(state.session_id.is_none());
    assert!(state.lifecycle.is_none());
    assert!(state.screens.is_empty());
    assert!(state.workflows.is_empty());
    assert!(state.aggregates.counters.is_empty());
    assert!(state.aggregates.spans.is_empty());
    assert!(state.queue.is_empty());
}

#[test]
fn errors_are_redacted_and_upload_happens_on_worker() {
    let transport = Arc::new(RecordingTransport::default());
    let sdk = Telemetry::with_transport(enabled_config(), transport.clone()).unwrap();
    sdk.capture_error(
        "import.failed",
        "Bearer token=abc /home/alice/private https://secret.example/doc",
    )
    .unwrap();
    sdk.flush(Duration::from_secs(1)).unwrap();
    let events = transport.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].properties["message"], "[redacted]");
    assert!(events[0].session_id.is_none());
    assert!(!serde_json::to_string(&*events).unwrap().contains("alice"));
    assert_ne!(transport.threads.lock().unwrap()[0], thread::current().id());
    assert_eq!(sdk.diagnostics().queue_depth, 0);
}

fn error_report() -> ErrorReport<'static> {
    ErrorReport {
        code: "import.failed",
        component: "documents",
        operation: "import",
        severity: ErrorSeverity::Critical,
        recoverability: Recoverability::Recoverable,
    }
}

#[test]
fn structured_errors_use_diagnostic_consent_and_require_semantic_identifiers() {
    let transport = Arc::new(RecordingTransport::default());
    let sdk = Telemetry::with_transport(config(), transport.clone()).unwrap();
    let report = error_report();
    sdk.report_error(report).unwrap();
    assert_eq!(sdk.diagnostics().denied, 1);
    assert_eq!(sdk.diagnostics().queue_depth, 0);

    sdk.set_consent(Category::Diagnostics, true).unwrap();
    assert!(matches!(
        sdk.report_error(ErrorReport {
            component: "/private/path",
            ..report
        }),
        Err(Error::InvalidInput(_))
    ));
    sdk.report_error(report).unwrap();
    sdk.flush(Duration::from_secs(1)).unwrap();

    let events = transport.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    let error = &events[0];
    assert_eq!(error.event_name, "error");
    assert_eq!(error.category, Category::Diagnostics);
    assert_eq!(
        error.properties,
        props([
            ("code", json!("import.failed")),
            ("component", json!("documents")),
            ("operation", json!("import")),
            ("severity", json!("critical")),
            ("recoverability", json!("recoverable")),
        ])
    );
    assert!(error.session_id.is_none());
    assert!(error.workflow_id.is_none());
}

#[test]
fn handled_stack_reports_use_extended_support_and_remove_private_text_before_queueing() {
    let sdk = Telemetry::init(config()).unwrap();
    let stack = "TypeError: private payload\n    at importDocument (/home/alice/doc.rs:15:4)";
    sdk.report_error_with_stack(error_report(), stack).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);

    sdk.set_consent(Category::Diagnostics, true).unwrap();
    sdk.report_error_with_stack(error_report(), stack).unwrap();
    sdk.set_consent(Category::ExtendedSupport, true).unwrap();
    sdk.command(json!({
        "op": "report_error_with_stack",
        "report": {
            "code": "import.failed",
            "component": "documents",
            "operation": "import",
            "severity": "critical",
            "recoverability": "recoverable",
        },
        "stacktrace": stack,
    }))
    .unwrap();

    let queued = sdk.state().unwrap().queue.batch(10, now_unix_ms()).unwrap();
    assert_eq!(queued.len(), 2);
    let diagnostic = queued
        .iter()
        .find(|event| event.event_name == "error")
        .unwrap();
    assert!(!diagnostic.properties.contains_key(STACKTRACE_PROPERTY));
    let extended = queued
        .iter()
        .find(|event| event.event_name == STACK_ERROR_EVENT)
        .unwrap();
    assert_eq!(extended.category, Category::ExtendedSupport);
    assert_eq!(
        extended.properties[STACKTRACE_PROPERTY],
        "at importDocument (doc.rs:15:4)"
    );
    assert!(!serde_json::to_string(&queued).unwrap().contains("alice"));
    assert!(!serde_json::to_string(&queued)
        .unwrap()
        .contains("private payload"));
    assert!(sdk
        .event(STACK_ERROR_EVENT, extended.properties.clone())
        .is_err());
    sdk.set_consent(Category::ExtendedSupport, false).unwrap();
    let remaining = sdk.state().unwrap().queue.batch(10, now_unix_ms()).unwrap();
    assert_eq!(remaining.as_slice(), std::slice::from_ref(diagnostic));
}

#[test]
fn recovered_crash_command_preserves_old_release_and_deduplicates_an_accepted_receipt() {
    let sdk = Telemetry::init(config()).unwrap();
    let id = new_id();
    let occurred_at = now_unix_ms() - 7_000;
    let command = json!({
        "op": "report_recovered_crash",
        "report": {
            "code": "app.uncaught",
            "component": "app",
            "operation": "process.run",
            "severity": "fatal",
            "recoverability": "unrecoverable",
        },
        "occurrence": {"app_id": "example.app", "event_id": id, "occurred_at": occurred_at, "app_version": "0.9.9"},
    });
    assert_eq!(
        sdk.command(command.clone()).unwrap(),
        json!({"queued": false})
    );
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    sdk.set_consent(Category::ExtendedSupport, true).unwrap();
    let mut invalid = command.clone();
    invalid["report"]["severity"] = json!("error");
    assert!(sdk.command(invalid).is_err());
    let mut wrong_app = command.clone();
    wrong_app["occurrence"]["app_id"] = json!("foreign.app");
    assert_eq!(
        sdk.command(wrong_app).unwrap_err(),
        Error::InvalidInput("crash report belongs to another application")
    );
    let mut missing_app = command.clone();
    missing_app["occurrence"]
        .as_object_mut()
        .unwrap()
        .remove("app_id");
    assert!(sdk.command(missing_app).is_err());
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    assert_eq!(
        sdk.command(command.clone()).unwrap(),
        json!({"queued": true})
    );
    assert_eq!(sdk.command(command).unwrap(), json!({"queued": true}));
    assert_eq!(sdk.diagnostics().accepted, 1);
    let queued = sdk.state().unwrap().queue.batch(10, now_unix_ms()).unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].event_name, STACK_ERROR_EVENT);
    assert_eq!(queued[0].app_version, "0.9.9");
    assert_eq!(queued[0].occurred_at, occurred_at);
    assert_eq!(queued[0].event_id, id);
    assert!(!queued[0].properties.contains_key(STACKTRACE_PROPERTY));
}

fn diagnostic_report(severity: DiagnosticSeverity) -> DiagnosticReport<'static> {
    DiagnosticReport {
        code: "import.status",
        component: "documents",
        operation: "import",
        severity,
        recoverability: Recoverability::Recoverable,
    }
}

#[test]
fn lower_diagnostics_apply_consent_local_counters_and_central_sampling() {
    let sdk = Telemetry::init(config()).unwrap();
    let trace = diagnostic_report(DiagnosticSeverity::Trace);
    sdk.report_diagnostic(trace).unwrap();
    assert_eq!(sdk.diagnostics().denied, 1);
    assert_eq!(
        sdk.local_diagnostic_counts(),
        LocalDiagnosticCounts::default()
    );

    sdk.set_consent(Category::Diagnostics, true).unwrap();
    assert!(sdk.set_diagnostic_sampling(0, 2).is_err());
    assert!(sdk.set_diagnostic_sampling(3, 1_025).is_err());
    sdk.set_diagnostic_sampling(3, 2).unwrap();
    sdk.report_diagnostic(trace).unwrap();
    sdk.report_diagnostic(trace).unwrap();
    sdk.report_diagnostic(diagnostic_report(DiagnosticSeverity::Debug))
        .unwrap();
    assert!(sdk
        .report_diagnostic(DiagnosticReport {
            code: "private/path",
            ..trace
        })
        .is_err());
    assert_eq!(sdk.diagnostics().queue_depth, 0);

    let invalid_info = DiagnosticReport {
        component: "private/path",
        ..diagnostic_report(DiagnosticSeverity::Info)
    };
    assert!(sdk.report_diagnostic(invalid_info).is_err());
    for _ in 0..5 {
        sdk.report_diagnostic(diagnostic_report(DiagnosticSeverity::Info))
            .unwrap();
    }
    // Generic event capture must use the same sampling state as the typed API.
    for _ in 0..3 {
        sdk.event(
            "error",
            diagnostic_properties(
                "import.status",
                "documents",
                "import",
                DiagnosticSeverity::Warn,
                Recoverability::Recoverable,
            ),
        )
        .unwrap();
    }
    sdk.report_error(error_report()).unwrap();
    let queued = sdk.state().unwrap().queue.batch(10, now_unix_ms()).unwrap();
    assert_eq!(queued.len(), 5);
    assert_eq!(
        queued
            .iter()
            .filter(|event| event.properties["severity"] == "info")
            .count(),
        2
    );
    assert_eq!(
        queued
            .iter()
            .filter(|event| event.properties["severity"] == "warn")
            .count(),
        2
    );
    assert_eq!(
        queued
            .iter()
            .filter(|event| event.properties["severity"] == "critical")
            .count(),
        1
    );
    assert_eq!(
        sdk.local_diagnostic_counts(),
        LocalDiagnosticCounts {
            trace: 2,
            debug: 1,
            info_sampled_out: 3,
            warn_sampled_out: 1,
        }
    );
    sdk.set_consent(Category::Diagnostics, false).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    assert_eq!(
        sdk.local_diagnostic_counts(),
        LocalDiagnosticCounts::default()
    );

    sdk.set_consent(Category::Diagnostics, true).unwrap();
    sdk.report_diagnostic(diagnostic_report(DiagnosticSeverity::Info))
        .unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 1);
}

#[test]
fn small_queue_can_still_export_after_window_opt_in_is_rejected() {
    let transport = Arc::new(RecordingTransport::default());
    let mut config = enabled_config();
    config.queue.max_bytes = 512;
    let sdk = Telemetry::with_transport(config, transport.clone()).unwrap();

    assert!(matches!(
        sdk.enable_windowed_metrics(),
        Err(Error::InvalidConfig(_))
    ));
    sdk.increment("documents.imported", 1.0).unwrap();
    sdk.flush(Duration::from_secs(2)).unwrap();
    assert_eq!(
        transport.events.lock().unwrap()[0].event_name,
        "metric.increment"
    );
    assert!(!sdk.diagnostics().closed);
}

#[test]
fn enabled_metric_windows_seal_signed_deltas_and_mergeable_spans() {
    let sdk = Telemetry::init(enabled_config()).unwrap();
    // Existing raw events stay in the queue when windowing is first enabled.
    sdk.increment("documents.imported", 4.0).unwrap();
    sdk.enable_windowed_metrics().unwrap();
    let origin = Instant::now();
    let start = 1_700_000_040_000_u64;
    sdk.state().unwrap().metric_windows = Some(MetricWindows::at(origin, start));
    sdk.enable_windowed_metrics().unwrap();
    sdk.increment("documents.imported", 2.0).unwrap();
    sdk.increment("documents.imported", -3.5).unwrap();
    {
        let mut state = sdk.state().unwrap();
        state.record_span("document.ocr", 0.125, None).unwrap();
        state.record_span("document.ocr", 5.0, None).unwrap();
        assert_eq!(state.queue.len(), 1);
        state
            .close_metric_windows(origin + Duration::from_secs(60))
            .unwrap();
        // An empty window produces no synthetic counters, spans or samples.
        state
            .close_metric_windows(origin + Duration::from_secs(120))
            .unwrap();
    }
    let cumulative = sdk.aggregates();
    assert_eq!(cumulative.counters["documents.imported"].sum, 2.5);
    assert_eq!(cumulative.counters["documents.imported"].count, 3);
    assert_eq!(cumulative.spans["document.ocr"].count, 2);

    let events = sdk.state().unwrap().queue.batch(10, now_unix_ms()).unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].event_name, "metric.increment");
    let counter = &events[1];
    let span = &events[2];
    assert_eq!(counter.event_name, telemetry_schema::COUNTER_WINDOW_EVENT);
    assert_eq!(counter.occurred_at, start + 60_000);
    assert_eq!(counter.properties["sum"], -1.5);
    assert_eq!(counter.properties["count"], 2);
    assert_eq!(span.event_name, telemetry_schema::SPAN_WINDOW_EVENT);
    assert_eq!(span.properties["sum"], 5.125);
    assert_eq!(span.properties["bucket_0"], 1);
    assert_eq!(span.properties["bucket_1"], 1);
    assert_eq!(span.properties["bucket_8"], 0);
}

#[test]
fn metric_window_flush_keeps_open_window_and_withdrawal_purges_it() {
    let transport = Arc::new(RecordingTransport::default());
    let sdk = Telemetry::with_transport(enabled_config(), transport.clone()).unwrap();
    sdk.enable_windowed_metrics().unwrap();
    let origin = Instant::now();
    let start = 1_700_000_040_000_u64;
    sdk.state().unwrap().metric_windows = Some(MetricWindows::at(origin, start));
    sdk.increment("documents.imported", 1.0).unwrap();
    sdk.state()
        .unwrap()
        .record_span("document.ocr", 10.0, None)
        .unwrap();
    sdk.flush(Duration::from_secs(1)).unwrap();
    assert!(transport.events.lock().unwrap().is_empty());

    sdk.set_consent(Category::UsageAggregate, false).unwrap();
    sdk.state()
        .unwrap()
        .close_metric_windows(origin + Duration::from_secs(60))
        .unwrap();
    sdk.flush(Duration::from_secs(1)).unwrap();
    let events = transport.events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event_name, telemetry_schema::SPAN_WINDOW_EVENT);
    assert_eq!(events[0].category, Category::Performance);
}

#[test]
fn error_context_is_paired_registered_and_consent_scoped() {
    let sdk = Telemetry::init(config()).unwrap();
    let report = error_report();

    assert!(sdk.register_error_context("media", "private/path").is_err());
    sdk.register_error_context("media", "pdf").unwrap();
    sdk.register_error_context("transport", "offline").unwrap();
    sdk.report_error_with_context(report, "media", "pdf")
        .unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    assert_eq!(sdk.diagnostics().denied, 1);

    sdk.set_consent(Category::Diagnostics, true).unwrap();
    assert_eq!(
        sdk.report_error_with_context(report, "transport", "pdf"),
        Err(Error::InvalidInput("error context pair is not registered"))
    );
    let other_instance = Telemetry::init(enabled_config()).unwrap();
    assert!(other_instance
        .report_error_with_context(report, "media", "pdf")
        .is_err());
    sdk.report_error_with_context(report, "media", "pdf")
        .unwrap();

    let mut event = sdk
        .state()
        .unwrap()
        .queue
        .batch(1, now_unix_ms())
        .unwrap()
        .remove(0);
    assert_eq!(event.properties["context_key"], "media");
    assert_eq!(event.properties["context_value"], "pdf");
    event
        .properties
        .insert("context_key".into(), "transport".into());
    assert_eq!(
        sdk.event("error", event.properties.clone()),
        Err(Error::InvalidInput("error context pair is not registered"))
    );
    event.properties.remove("context_value");
    assert!(sdk.event("error", event.properties).is_err());
    sdk.report_error(report).unwrap();
    sdk.capture_error("import.failed", "private/path").unwrap();
    let queued = sdk.state().unwrap().queue.batch(10, now_unix_ms()).unwrap();
    assert_eq!(queued.len(), 3);
    assert_eq!(
        queued
            .iter()
            .filter(|event| event.properties.contains_key("context_key"))
            .count(),
        1
    );
    sdk.set_consent(Category::Diagnostics, false).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);
}

#[test]
fn registered_error_context_bounds_the_number_of_exact_pairs() {
    let sdk = Telemetry::init(config()).unwrap();
    for index in 0..MAX_STATE_ENTRIES {
        sdk.register_error_context("media", &format!("kind.{index}"))
            .unwrap();
    }
    sdk.register_error_context("media", "kind.0").unwrap();
    assert_eq!(
        sdk.register_error_context("media", "overflow"),
        Err(Error::Capacity)
    );
    assert_eq!(
        sdk.register_error_context("another", "kind.0"),
        Err(Error::Capacity)
    );
}

#[test]
fn grouping_keys_apply_to_all_error_ingress_after_diagnostic_consent() {
    let sdk = Telemetry::init(config()).unwrap();
    let report = error_report();
    let key = "temporary-io";

    sdk.report_grouped_error(report, "private/path").unwrap();
    assert_eq!(sdk.diagnostics().denied, 1);
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    assert_eq!(
        sdk.register_error_grouping_key("private/path"),
        Err(Error::InvalidInput("invalid error grouping key"))
    );
    sdk.register_error_grouping_key(key).unwrap();
    sdk.report_grouped_error(report, key).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);

    sdk.set_consent(Category::Diagnostics, true).unwrap();
    assert_eq!(
        sdk.report_grouped_error(report, "other-io"),
        Err(Error::InvalidInput("error grouping key is not registered"))
    );
    let other_instance = Telemetry::init(enabled_config()).unwrap();
    assert!(other_instance.report_grouped_error(report, key).is_err());
    sdk.clone().report_grouped_error(report, key).unwrap();

    let mut event = sdk
        .state()
        .unwrap()
        .queue
        .batch(1, now_unix_ms())
        .unwrap()
        .remove(0);
    assert_eq!(event.properties["grouping_key"], key);
    event
        .properties
        .insert("grouping_key".into(), "other-io".into());
    assert_eq!(
        sdk.event("error", event.properties),
        Err(Error::InvalidInput("error grouping key is not registered"))
    );
    sdk.report_error(report).unwrap();
    sdk.capture_error("import.failed", "private/path").unwrap();
    let queued = sdk.state().unwrap().queue.batch(10, now_unix_ms()).unwrap();
    assert_eq!(queued.len(), 3);
    assert_eq!(
        queued
            .iter()
            .filter(|event| event.properties.contains_key("grouping_key"))
            .count(),
        1
    );
}

#[test]
fn grouping_key_registration_is_bounded_and_idempotent() {
    let sdk = Telemetry::init(config()).unwrap();
    for index in 0..MAX_STATE_ENTRIES {
        sdk.register_error_grouping_key(&format!("group.{index}"))
            .unwrap();
    }
    sdk.register_error_grouping_key("group.0").unwrap();
    assert_eq!(
        sdk.register_error_grouping_key("overflow"),
        Err(Error::Capacity)
    );
}

#[test]
fn withdrawal_purges_queue_and_state_and_regrant_creates_new_session() {
    let sdk = Telemetry::init(enabled_config()).unwrap();
    sdk.screen_enter("home").unwrap();
    let workflow = sdk.workflow_start("import").unwrap();
    sdk.increment("imports", 3.0).unwrap();
    let old_session = sdk.state().unwrap().session_id.clone().unwrap();
    let span = sdk.span("operation").unwrap();
    sdk.set_consent(Category::UsageSession, false).unwrap();
    {
        let state = sdk.state().unwrap();
        assert!(state.session_id.is_none());
        assert!(state.lifecycle.is_none());
        assert!(state.screens.is_empty());
        assert!(state.workflows.is_empty());
        assert_eq!(state.queue.len(), 1);
    }
    sdk.set_consent(Category::UsageSession, true).unwrap();
    assert_ne!(
        old_session,
        sdk.state().unwrap().session_id.clone().unwrap()
    );
    assert!(sdk.workflow_step(&workflow, "next").is_err());
    sdk.set_consent(Category::Performance, false).unwrap();
    sdk.set_consent(Category::Performance, true).unwrap();
    span.finish().unwrap();
    assert!(sdk.aggregates().spans.is_empty());
    sdk.set_consent(Category::UsageAggregate, false).unwrap();
    assert!(sdk.aggregates().counters.is_empty());
    assert_eq!(sdk.diagnostics().queue_depth, 0);
}

#[test]
fn custom_events_and_commands_reject_unknown_fields() {
    let sdk = Telemetry::init(enabled_config()).unwrap();
    assert_eq!(
        sdk.event("custom", Properties::new()),
        Err(Error::UnknownEvent)
    );
    sdk.register_event(EventDefinition {
        name: "custom".to_owned(),
        category: Category::UsageAggregate,
        properties: BTreeMap::from([("result".to_owned(), PropertyRule::Boolean)]),
    })
    .unwrap();
    sdk.event("custom", props([("result", json!(true))]))
        .unwrap();
    assert!(sdk
        .event("custom", props([("secret", json!("password"))]))
        .is_err());
    assert!(sdk
        .command(json!({"op":"action","id":"search","result":"success","content":"secret"}))
        .is_err());
    assert!(sdk.command(json!({"op":"unknown"})).is_err());
    for op in [
        "diagnostics",
        "capabilities",
        "aggregates",
        "interaction",
        "checkpoint",
    ] {
        assert!(sdk.command(json!({"op":op,"extra":true})).is_err());
    }
    assert!(serde_json::from_value::<Config>(
        json!({"app_id":"test","app_version":"1","unexpected":true})
    )
    .is_err());
}

#[test]
fn aggregate_maps_are_bounded_and_consent_scoped() {
    let sdk = Telemetry::init(enabled_config()).unwrap();
    sdk.increment("imports", 3.0).unwrap();
    sdk.increment("imports", -1.0).unwrap();
    sdk.record_span("ocr", 5.0).unwrap();
    sdk.record_span("ocr", 15.0).unwrap();
    let aggregates = sdk.aggregates();
    assert_eq!(aggregates.counters["imports"].sum, 2.0);
    assert_eq!(aggregates.counters["imports"].count, 2);
    assert_eq!(aggregates.spans["ocr"].count, 2);
    assert_eq!(aggregates.spans["ocr"].sum_ms, 20.0);
    assert_eq!(aggregates.spans["ocr"].buckets[1], 1);
    assert_eq!(aggregates.spans["ocr"].buckets[3], 1);
    for index in 1..256 {
        sdk.increment(&format!("metric_{index}"), 1.0).unwrap();
    }
    assert_eq!(sdk.increment("overflow", 1.0), Err(Error::Capacity));
    assert_eq!(sdk.aggregates().counters.len(), 256);
    sdk.set_consent(Category::Performance, false).unwrap();
    assert!(sdk.aggregates().spans.is_empty());
    assert_eq!(sdk.aggregates().counters.len(), 256);
}

#[test]
fn finite_inputs_cannot_overflow_counter_or_span_aggregates() {
    let sdk = Telemetry::init(enabled_config()).unwrap();
    sdk.increment("large_counter", f64::MAX).unwrap();
    sdk.record_span("large_span", f64::MAX).unwrap();
    let before = sdk.diagnostics();

    assert_eq!(
        sdk.increment("large_counter", f64::MAX),
        Err(Error::InvalidInput(
            "counter aggregate exceeds numeric budget"
        ))
    );
    assert_eq!(
        sdk.record_span("large_span", f64::MAX),
        Err(Error::InvalidInput("span aggregate exceeds numeric budget"))
    );

    let aggregates = sdk.aggregates();
    let counter = &aggregates.counters["large_counter"];
    assert_eq!(counter.count, 1);
    assert_eq!(counter.sum, f64::MAX);
    let span = &aggregates.spans["large_span"];
    assert_eq!(span.count, 1);
    assert_eq!(span.sum_ms, f64::MAX);
    assert_eq!(span.min_ms, f64::MAX);
    assert_eq!(span.max_ms, f64::MAX);
    assert_eq!(span.buckets, [0, 0, 0, 0, 0, 0, 0, 0, 1]);
    assert_eq!(span.buckets.iter().sum::<u64>(), span.count);
    let after = sdk.diagnostics();
    assert_eq!(after.accepted, before.accepted);
    assert_eq!(after.queue_depth, before.queue_depth);
    assert_eq!(after.queued_bytes, before.queued_bytes);
    assert!(!serde_json::to_string(&aggregates).unwrap().contains("null"));

    sdk.increment("negative_counter", -f64::MAX).unwrap();
    assert!(sdk.increment("negative_counter", -f64::MAX).is_err());
    assert_eq!(sdk.aggregates().counters["negative_counter"].sum, -f64::MAX);
    assert_eq!(sdk.aggregates().counters["negative_counter"].count, 1);
}

#[test]
fn adapter_span_epoch_prevents_cross_consent_collection() {
    let sdk = Telemetry::init(enabled_config()).unwrap();
    let epoch = sdk.diagnostics().consent_epoch;
    sdk.set_consent(Category::Performance, false).unwrap();
    sdk.set_consent(Category::Performance, true).unwrap();
    sdk.command(json!({"op":"span","name":"ocr","duration_ms":10,"consent_epoch":epoch}))
        .unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    sdk.command(json!({"op":"span","name":"ocr","duration_ms":10,"consent_epoch":sdk.diagnostics().consent_epoch})).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 1);
}

#[test]
fn no_transport_and_shutdown_keep_pending_queue_and_close_collection() {
    let sdk = Telemetry::init(enabled_config()).unwrap();
    sdk.action("search", ActionResult::Success).unwrap();
    assert_eq!(sdk.flush(Duration::from_millis(1)), Err(Error::NoTransport));
    assert_eq!(
        sdk.shutdown(Duration::from_millis(1)),
        Err(Error::NoTransport)
    );
    assert_eq!(sdk.diagnostics().queue_depth, 1);
    assert_eq!(
        sdk.action("search", ActionResult::Success),
        Err(Error::Closed)
    );
    sdk.shutdown(Duration::ZERO).unwrap();
}

struct FailingTransport {
    calls: AtomicUsize,
    retryable: bool,
}

impl Transport for FailingTransport {
    fn send(&self, _events: &[Event], _timeout: Duration) -> Result<(), TransportError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(TransportError {
            message: "do not expose body".to_owned(),
            retryable: self.retryable,
            retry_after: Some(Duration::from_secs(60)),
        })
    }
}

fn wait_for_first_failed_export(sdk: &Telemetry) {
    let mut state = sdk.state().unwrap();
    state.requested = true;
    sdk.inner.changed.notify_all();
    let (state, _) = sdk
        .inner
        .changed
        .wait_timeout_while(state, Duration::from_secs(2), |state| {
            state.diagnostics.exporter_failures == 0
        })
        .unwrap();
    assert_eq!(state.diagnostics.exporter_failures, 1);
}

#[test]
fn retry_after_and_flush_deadline_keep_payload_for_later() {
    let transport = Arc::new(FailingTransport {
        calls: AtomicUsize::new(0),
        retryable: true,
    });
    let sdk = Telemetry::with_transport(enabled_config(), transport.clone()).unwrap();
    sdk.action("search", ActionResult::Success).unwrap();
    wait_for_first_failed_export(&sdk);
    let started = Instant::now();
    assert_eq!(
        sdk.flush(Duration::from_millis(30)),
        Err(Error::DeadlineExceeded)
    );
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
    assert_eq!(sdk.diagnostics().queue_depth, 1);
    assert_eq!(sdk.diagnostics().exporter_failures, 1);
    sdk.set_consent(Category::UsageAggregate, false).unwrap();
    sdk.flush(Duration::ZERO).unwrap();
}

#[test]
fn permanent_export_failure_returns_without_losing_batch() {
    let transport = Arc::new(FailingTransport {
        calls: AtomicUsize::new(0),
        retryable: false,
    });
    let sdk = Telemetry::with_transport(enabled_config(), transport).unwrap();
    sdk.action("search", ActionResult::Success).unwrap();
    assert_eq!(
        sdk.flush(Duration::from_secs(1)),
        Err(Error::Transport { retryable: false })
    );
    assert_eq!(sdk.diagnostics().queue_depth, 1);
}

struct ControlledTransport {
    started: mpsc::SyncSender<()>,
    release: Arc<(Mutex<bool>, Condvar)>,
    calls: AtomicUsize,
}

impl Transport for ControlledTransport {
    fn send(&self, _events: &[Event], timeout: Duration) -> Result<(), TransportError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.send(()).unwrap();
        let (lock, changed) = &*self.release;
        let guard = lock.lock().unwrap();
        let _ = changed
            .wait_timeout_while(guard, timeout, |released| !*released)
            .unwrap();
        Ok(())
    }
}

#[test]
fn withdrawal_waits_for_inflight_send_while_collection_remains_responsive() {
    let (tx, rx) = mpsc::sync_channel(1);
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let transport = Arc::new(ControlledTransport {
        started: tx,
        release: release.clone(),
        calls: AtomicUsize::new(0),
    });
    let sdk = Telemetry::with_transport(enabled_config(), transport.clone()).unwrap();
    sdk.action("first", ActionResult::Success).unwrap();
    let flush_sdk = sdk.clone();
    let flush = thread::spawn(move || flush_sdk.flush(Duration::from_secs(2)));
    rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let revoked = Arc::new(AtomicBool::new(false));
    let revoke_sdk = sdk.clone();
    let revoke_flag = revoked.clone();
    let revoke = thread::spawn(move || {
        revoke_sdk
            .set_consent(Category::UsageAggregate, false)
            .unwrap();
        revoke_flag.store(true, Ordering::SeqCst);
    });
    let before = Instant::now();
    sdk.action("second", ActionResult::Success).unwrap();
    assert!(before.elapsed() < Duration::from_millis(100));
    assert!(!revoked.load(Ordering::SeqCst));
    // Removing consent must run before any subsequent export. Queue stays under
    // the same upload mutex, so whichever contender wins still uses current consent.
    *release.0.lock().unwrap() = true;
    release.1.notify_all();
    revoke.join().unwrap();
    flush.join().unwrap().unwrap();
    sdk.action("third", ActionResult::Success).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    assert!(transport.calls.load(Ordering::SeqCst) <= 2);
}

#[test]
fn config_debug_never_exposes_token_or_storage_path() {
    let mut config = config();
    config.ingestion_token = Some("VERY_SECRET_TOKEN".to_owned());
    config.sqlite_path = Some("/home/private/location".to_owned());
    config.otlp_headers.insert(
        "authorization".to_owned(),
        "VERY_SECRET_CLICKSTACK_KEY".to_owned(),
    );
    let debug = format!("{config:?}");
    assert!(!debug.contains("VERY_SECRET_TOKEN"));
    assert!(!debug.contains("/home/private/location"));
    assert!(!debug.contains("VERY_SECRET_CLICKSTACK_KEY"));
    assert!(!debug.contains("authorization"));
    assert!(debug.contains("[redacted]"));
}

#[test]
fn otlp_is_default_and_configuration_round_trips() {
    let default = config();
    assert_eq!(default.export_protocol, ExportProtocol::OtlpHttpJson);
    assert!(!default.allow_insecure_loopback);
    assert!(default.otlp_headers.is_empty());
    let parsed: Config = serde_json::from_value(json!({
        "app_id":"example.app", "app_version":"1.0",
        "export_protocol":"otlp_http_json", "allow_insecure_loopback":true,
        "otlp_headers":{"authorization":"public-test-ingestion-key"}
    }))
    .unwrap();
    assert_eq!(parsed.export_protocol, ExportProtocol::OtlpHttpJson);
    assert!(parsed.allow_insecure_loopback);
    assert_eq!(
        parsed.otlp_headers["authorization"],
        "public-test-ingestion-key"
    );
    let encoded = serde_json::to_value(parsed).unwrap();
    assert_eq!(encoded["export_protocol"], "otlp_http_json");
    assert!(serde_json::from_value::<Config>(json!({"export_protocol":"otlp_grpc"})).is_err());
}

fn remote_policy(revision: u64) -> RemoteSettings {
    RemoteSettings {
        schema_version: telemetry_schema::REMOTE_SETTINGS_SCHEMA_VERSION,
        app_id: "example.app".to_owned(),
        revision,
        expires_at_unix_ms: now_unix_ms() + 60_000,
        upload_interval_ms: 120_000,
        batch_size: 64,
    }
}

#[test]
fn remote_settings_preserve_local_limits_and_fall_back_after_expiry() {
    let sdk = Telemetry::init(config()).unwrap();
    let local_export = sdk.state().unwrap().next_export_at();
    let policy = remote_policy(3);
    for invalid in [
        RemoteSettings {
            app_id: "other.app".to_owned(),
            ..policy.clone()
        },
        RemoteSettings {
            expires_at_unix_ms: 1,
            ..policy.clone()
        },
        RemoteSettings {
            batch_size: 257,
            ..policy.clone()
        },
        RemoteSettings {
            upload_interval_ms: 59_999,
            ..policy.clone()
        },
    ] {
        assert!(matches!(
            sdk.apply_remote_settings(invalid),
            Err(Error::InvalidInput(_))
        ));
    }
    assert_eq!(sdk.state().unwrap().effective_batch_size(), 256);
    sdk.apply_remote_settings(policy.clone()).unwrap();
    sdk.apply_remote_settings(policy.clone()).unwrap();
    {
        let state = sdk.state().unwrap();
        assert_eq!(state.effective_batch_size(), 64);
        assert_eq!(
            state.next_export_at(),
            local_export + Duration::from_secs(60)
        );
        assert_eq!(state.config.batch_size, 256);
        assert_eq!(state.config.flush_interval_ms, 60_000);
    }
    sdk.capture_error("import.failed", "private/path").unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    assert!(!sdk.diagnostics().consent[&Category::Diagnostics]);

    let stale = RemoteSettings {
        revision: 2,
        ..policy.clone()
    };
    let altered = RemoteSettings {
        batch_size: 63,
        ..policy.clone()
    };
    assert!(sdk.apply_remote_settings(stale.clone()).is_err());
    assert!(sdk.apply_remote_settings(altered).is_err());
    {
        let mut state = sdk.state().unwrap();
        let expiry = state.remote_settings.deadline().unwrap();
        // An intervening backwards wall clock cannot extend the monotonic expiry.
        state.remote_settings.expire(expiry, 0);
        assert_eq!(state.effective_batch_size(), 256);
        assert_eq!(state.next_export_at(), local_export);
    }
    assert!(sdk.apply_remote_settings(stale).is_err());
    assert!(sdk.apply_remote_settings(policy).is_err());
    sdk.apply_remote_settings(remote_policy(4)).unwrap();
    assert_eq!(sdk.state().unwrap().effective_batch_size(), 64);
}

#[test]
fn remote_policy_limits_periodic_batches_and_preserves_explicit_flush() {
    struct BatchTransport(mpsc::Sender<usize>);
    impl Transport for BatchTransport {
        fn send(&self, events: &[Event], _: Duration) -> Result<(), TransportError> {
            self.0.send(events.len()).unwrap();
            Ok(())
        }
    }

    let (batches, sent) = mpsc::channel();
    let sdk =
        Telemetry::with_transport(enabled_config(), Arc::new(BatchTransport(batches))).unwrap();
    sdk.apply_remote_settings(RemoteSettings {
        batch_size: 1,
        ..remote_policy(1)
    })
    .unwrap();
    for _ in 0..3 {
        sdk.action("search", ActionResult::Success).unwrap();
    }
    sdk.state().unwrap().next_export = NextExport::At(Instant::now());
    sdk.inner.changed.notify_all();
    assert_eq!(sent.recv_timeout(Duration::from_secs(1)).unwrap(), 1);
    // Automatic export must not drain a backlog through many small requests.
    assert_eq!(
        sent.recv_timeout(Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    assert_eq!(sdk.diagnostics().queue_depth, 2);

    sdk.flush(Duration::from_secs(1)).unwrap();
    assert_eq!(sent.recv_timeout(Duration::from_secs(1)).unwrap(), 1);
    assert_eq!(sent.recv_timeout(Duration::from_secs(1)).unwrap(), 1);
    assert_eq!(sdk.diagnostics().queue_depth, 0);
}

#[test]
fn export_defaults_apply_only_to_omitted_settings() {
    let defaults = config();
    assert_eq!(defaults.batch_size, 256);
    assert_eq!(defaults.flush_interval_ms, 60_000);
    assert_eq!(defaults.queue.max_bytes, 4 * 1024 * 1024);
    assert_eq!(defaults.queue.ttl_ms, 86_400_000);

    let omitted: Config = serde_json::from_value(json!({
        "app_id": "example.app",
        "app_version": "1.0"
    }))
    .unwrap();
    assert_eq!(omitted.batch_size, defaults.batch_size);
    assert_eq!(omitted.flush_interval_ms, defaults.flush_interval_ms);

    let explicit: Config = serde_json::from_value(json!({
        "app_id": "example.app",
        "app_version": "1.0",
        "batch_size": 100,
        "flush_interval_ms": 30_000
    }))
    .unwrap();
    let encoded = serde_json::to_value(explicit).unwrap();
    assert_eq!(encoded["batch_size"], 100);
    assert_eq!(encoded["flush_interval_ms"], 30_000);
}

#[test]
fn legacy_protocol_is_explicit_and_rejects_otlp_options() {
    let mut legacy = config();
    legacy.export_protocol = ExportProtocol::LegacyJson;
    let encoded = serde_json::to_value(&legacy).unwrap();
    assert_eq!(encoded["export_protocol"], "legacy_json");
    Telemetry::init(legacy.clone()).unwrap();
    legacy.allow_insecure_loopback = true;
    assert!(matches!(
        Telemetry::init(legacy.clone()),
        Err(Error::InvalidConfig(_))
    ));
    legacy.allow_insecure_loopback = false;
    legacy
        .otlp_headers
        .insert("authorization".to_owned(), "public-test-key".to_owned());
    assert!(matches!(
        Telemetry::init(legacy),
        Err(Error::InvalidConfig(_))
    ));
}

#[cfg(feature = "http")]
#[test]
fn configured_exporters_select_protocol_and_discard_header_secrets() {
    let mut otlp = config();
    otlp.endpoint = Some("https://collector.example.com".to_owned());
    otlp.otlp_headers
        .insert("authorization".to_owned(), "public-test-key".to_owned());
    let sdk = Telemetry::init(otlp).unwrap();
    assert!(sdk.state().unwrap().config.otlp_headers.is_empty());
    assert_eq!(sdk.capabilities()["export_protocol"], "otlp_http_json");
    assert_eq!(sdk.capabilities()["otlp_http_json"], true);
    let mut legacy = config();
    legacy.endpoint = Some("https://collector.example.com/v1/telemetry/batches".to_owned());
    legacy.export_protocol = ExportProtocol::LegacyJson;
    let sdk = Telemetry::init(legacy).unwrap();
    assert_eq!(sdk.capabilities()["export_protocol"], "legacy_json");
}

struct PartialDeliveryTransport {
    batches: Mutex<Vec<Vec<String>>>,
}

impl Transport for PartialDeliveryTransport {
    fn send(&self, _: &[Event], _: Duration) -> Result<(), TransportError> {
        panic!("the worker must use send_report")
    }

    fn send_report(&self, events: &[Event], _: Duration) -> DeliveryReport {
        let mut batches = self.batches.lock().unwrap();
        batches.push(events.iter().map(|event| event.event_id.clone()).collect());
        if batches.len() == 1 {
            DeliveryReport {
                consumed: vec![events[0].event_id.clone()],
                rejected: 0,
                error: Some(TransportError {
                    message: "later signal temporarily unavailable".to_owned(),
                    retryable: true,
                    retry_after: Some(Duration::from_secs(60)),
                }),
            }
        } else {
            DeliveryReport {
                consumed: events.iter().map(|event| event.event_id.clone()).collect(),
                ..DeliveryReport::default()
            }
        }
    }
}

#[test]
fn successful_signal_is_not_replayed_after_a_later_signal_fails() {
    let transport = Arc::new(PartialDeliveryTransport {
        batches: Mutex::new(Vec::new()),
    });
    let sdk = Telemetry::with_transport(enabled_config(), transport.clone()).unwrap();
    sdk.action("first", ActionResult::Success).unwrap();
    sdk.increment("second", 1.0).unwrap();
    wait_for_first_failed_export(&sdk);
    assert_eq!(
        sdk.flush(Duration::from_millis(30)),
        Err(Error::DeadlineExceeded)
    );
    assert_eq!(sdk.diagnostics().queue_depth, 1);
    assert_eq!(sdk.diagnostics().dropped, 0);
    // Advance retry eligibility rather than sleeping through production backoff.
    sdk.state().unwrap().retry_at = Instant::now();
    sdk.flush(Duration::from_secs(1)).unwrap();
    let batches = transport.batches.lock().unwrap();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].len(), 2);
    assert_eq!(batches[1], vec![batches[0][1].clone()]);
    assert_eq!(sdk.diagnostics().queue_depth, 0);
}

struct RejectedDeliveryTransport {
    calls: AtomicUsize,
}

impl Transport for RejectedDeliveryTransport {
    fn send(&self, _: &[Event], _: Duration) -> Result<(), TransportError> {
        panic!("the worker must use send_report")
    }

    fn send_report(&self, events: &[Event], _: Duration) -> DeliveryReport {
        let first = self.calls.fetch_add(1, Ordering::SeqCst) == 0;
        DeliveryReport {
            consumed: events.iter().map(|event| event.event_id.clone()).collect(),
            rejected: usize::from(first),
            // A transport cannot suppress rejection by omitting the error.
            error: None,
        }
    }
}

#[test]
fn partial_rejection_is_consumed_without_replay_but_flush_reports_failure() {
    let transport = Arc::new(RejectedDeliveryTransport {
        calls: AtomicUsize::new(0),
    });
    let sdk = Telemetry::with_transport(enabled_config(), transport.clone()).unwrap();
    sdk.action("first", ActionResult::Success).unwrap();
    sdk.increment("second", 1.0).unwrap();
    assert_eq!(
        sdk.flush(Duration::from_secs(1)),
        Err(Error::Transport { retryable: false })
    );
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    assert_eq!(sdk.diagnostics().dropped, 1);
    assert_eq!(sdk.diagnostics().exporter_failures, 1);
    sdk.flush(Duration::ZERO).unwrap();
    assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
    sdk.action("unrelated", ActionResult::Success).unwrap();
    sdk.flush(Duration::from_millis(100)).unwrap();
    assert_eq!(transport.calls.load(Ordering::SeqCst), 2);
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    // Successful later flushes must not erase rejection history before an
    // earlier concurrent flush waiter has had a chance to observe it.
    assert_eq!(sdk.state().unwrap().last_permanent_error_attempt, 1);
    assert_eq!(sdk.state().unwrap().send_attempt, 2);
}

struct InvalidDeliveryTransport {
    mode: u8,
    calls: AtomicUsize,
}

impl Transport for InvalidDeliveryTransport {
    fn send(&self, _: &[Event], _: Duration) -> Result<(), TransportError> {
        panic!("the worker must use send_report")
    }

    fn send_report(&self, events: &[Event], _: Duration) -> DeliveryReport {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            0 => DeliveryReport {
                consumed: vec!["unrelated-record".to_owned()],
                ..DeliveryReport::default()
            },
            1 => DeliveryReport {
                consumed: vec![events[0].event_id.clone(); 2],
                ..DeliveryReport::default()
            },
            2 => DeliveryReport {
                consumed: vec![events[0].event_id.clone()],
                rejected: 2,
                error: None,
            },
            _ => DeliveryReport::default(),
        }
    }
}

#[test]
fn malformed_delivery_reports_cannot_remove_rows_or_spin_the_exporter() {
    for mode in 0..4 {
        let transport = Arc::new(InvalidDeliveryTransport {
            mode,
            calls: AtomicUsize::new(0),
        });
        let sdk = Telemetry::with_transport(enabled_config(), transport.clone()).unwrap();
        sdk.action("kept", ActionResult::Success).unwrap();
        assert_eq!(
            sdk.flush(Duration::from_secs(1)),
            Err(Error::Transport { retryable: false })
        );
        assert_eq!(sdk.diagnostics().queue_depth, 1);
        assert_eq!(sdk.diagnostics().dropped, 0);
        assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn persisted_queue_is_purged_when_app_identity_or_consent_changes() {
    let path = std::env::temp_dir().join(format!("telemetry-core-{}.sqlite", new_id()));
    let mut first = enabled_config();
    first.sqlite_path = Some(path.to_string_lossy().into_owned());
    let sdk = Telemetry::init(first).unwrap();
    sdk.action("search", ActionResult::Success).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 1);
    drop(sdk);
    let mut second = enabled_config();
    second.app_id = "different.app".to_owned();
    second.sqlite_path = Some(path.to_string_lossy().into_owned());
    let sdk = Telemetry::init(second).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    sdk.action("new", ActionResult::Success).unwrap();
    drop(sdk);
    let mut denied = config();
    denied.app_id = "different.app".to_owned();
    denied.sqlite_path = Some(path.to_string_lossy().into_owned());
    let sdk = Telemetry::init(denied).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);
    drop(sdk);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

#[cfg(feature = "sqlite")]
#[test]
fn grouped_and_legacy_errors_restore_without_persisting_registration() {
    let path = std::env::temp_dir().join(format!("telemetry-core-grouping-{}.sqlite", new_id()));
    let mut config = enabled_config();
    config.sqlite_path = Some(path.to_string_lossy().into_owned());

    let first = Telemetry::init(config.clone()).unwrap();
    first
        .capture_error("import.failed", "private/path")
        .unwrap();
    first.register_error_grouping_key("temporary-io").unwrap();
    first
        .report_grouped_error(error_report(), "temporary-io")
        .unwrap();
    drop(first);

    let restored = Telemetry::init(config).unwrap();
    assert!(restored
        .report_grouped_error(error_report(), "temporary-io")
        .is_err());
    let queued = restored
        .state()
        .unwrap()
        .queue
        .batch(10, now_unix_ms())
        .unwrap();
    assert_eq!(queued.len(), 2);
    assert!(queued
        .iter()
        .any(|event| event.properties.get("grouping_key") == Some(&json!("temporary-io"))));
    assert!(queued
        .iter()
        .any(|event| event.properties.get("message") == Some(&json!("[redacted]"))));

    restored.set_consent(Category::Diagnostics, false).unwrap();
    assert_eq!(restored.diagnostics().queue_depth, 0);
    drop(restored);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

fn log_report() -> LogReport<'static> {
    LogReport {
        code: "question.reported",
        component: "quiz",
        operation: "report",
        severity: LogSeverity::Info,
        recoverability: Recoverability::Unknown,
        message: None,
        grouping_key: None,
        context: None,
        info: &[],
        stacktrace: None,
    }
}

#[test]
fn general_log_uses_diagnostic_consent_and_keeps_a_bounded_message() {
    let transport = Arc::new(RecordingTransport::default());
    let sdk = Telemetry::with_transport(config(), transport.clone()).unwrap();
    let report = LogReport {
        message: Some("  The answer key is wrong.\r\nSee question 12.  "),
        ..log_report()
    };
    // Without consent nothing is queued, and the message is not even inspected.
    sdk.log(LogReport {
        message: Some("bell\u{7}"),
        ..report
    })
    .unwrap();
    assert_eq!(sdk.diagnostics().denied, 1);
    assert_eq!(sdk.diagnostics().queue_depth, 0);

    sdk.set_consent(Category::Diagnostics, true).unwrap();
    let longest = "ä".repeat(500);
    for invalid in ["", " \n ", "bell\u{7}", &format!("{longest}ä")] {
        assert_eq!(
            sdk.log(LogReport {
                message: Some(invalid),
                ..report
            }),
            Err(Error::InvalidInput("invalid log message"))
        );
    }
    assert!(matches!(
        sdk.log(LogReport {
            component: "/private/path",
            ..report
        }),
        Err(Error::InvalidInput(_))
    ));
    // The longest message fits the default string and event limits.
    sdk.log(LogReport {
        message: Some(&longest),
        ..report
    })
    .unwrap();
    sdk.log(report).unwrap();
    sdk.log(log_report()).unwrap();
    // Every log entry is kept: the Info and Warn sampling applies to errors only.
    for _ in 0..5 {
        sdk.log(log_report()).unwrap();
    }
    sdk.flush(Duration::from_secs(1)).unwrap();

    let events = transport.events.lock().unwrap();
    assert_eq!(events.len(), 8);
    assert_eq!(events[0].properties["message"], json!(longest));
    let log = &events[1];
    assert_eq!(log.event_name, "log");
    assert_eq!(log.category, Category::Diagnostics);
    assert_eq!(
        log.properties,
        props([
            ("code", json!("question.reported")),
            ("component", json!("quiz")),
            ("operation", json!("report")),
            ("severity", json!("info")),
            ("recoverability", json!("unknown")),
            (
                "message",
                json!("The answer key is wrong.\nSee question 12.")
            ),
        ])
    );
    assert!(!events[2].properties.contains_key("message"));
}

#[test]
fn general_log_grouping_and_context_must_be_registered() {
    let sdk = Telemetry::init(enabled_config()).unwrap();
    let grouped = LogReport {
        grouping_key: Some("wrong-answer"),
        ..log_report()
    };
    let contextual = LogReport {
        context: Some(("media", "pdf")),
        ..log_report()
    };
    assert_eq!(
        sdk.log(grouped),
        Err(Error::InvalidInput("error grouping key is not registered"))
    );
    assert_eq!(
        sdk.log(contextual),
        Err(Error::InvalidInput("error context pair is not registered"))
    );
    sdk.register_error_grouping_key("wrong-answer").unwrap();
    sdk.register_error_context("media", "pdf").unwrap();
    sdk.log(grouped).unwrap();
    sdk.log(contextual).unwrap();
    sdk.command(json!({
        "op": "log",
        "report": {
            "code": "question.reported",
            "component": "quiz",
            "operation": "report",
            "severity": "warn",
            "recoverability": "recoverable"
        },
        "message": " Typo in the second option. ",
        "grouping_key": "wrong-answer",
        "context_key": "media",
        "context_value": "pdf"
    }))
    .unwrap();
    assert!(sdk
        .command(json!({
            "op": "log",
            "report": {
                "code": "question.reported",
                "component": "quiz",
                "operation": "report",
                "severity": "info",
                "recoverability": "unknown"
            },
            "context_key": "media"
        }))
        .is_err());
    // Trace and Debug stay local-only diagnostics; they are not log levels.
    assert!(sdk
        .command(json!({
            "op": "log",
            "report": {
                "code": "question.reported",
                "component": "quiz",
                "operation": "report",
                "severity": "debug",
                "recoverability": "unknown"
            }
        }))
        .is_err());

    let queued = sdk.state().unwrap().queue.batch(10, now_unix_ms()).unwrap();
    assert_eq!(queued.len(), 3);
    assert_eq!(queued[2].properties["severity"], "warn");
    assert_eq!(
        queued[2].properties["message"],
        "Typo in the second option."
    );
    assert_eq!(queued[2].properties["grouping_key"], "wrong-answer");
    assert_eq!(queued[2].properties["context_value"], "pdf");

    // The generic event entry point applies the same rules and does not
    // normalize: it rejects a message that is not already in final form.
    let mut properties = queued[2].properties.clone();
    properties.insert("message".into(), " padded ".into());
    assert!(sdk.event("log", properties.clone()).is_err());
    properties.insert("message".into(), "final".into());
    properties.remove("severity");
    assert!(sdk.event("log", properties).is_err());
}

#[test]
fn free_text_cannot_be_registered_on_application_events() {
    let sdk = Telemetry::init(enabled_config()).unwrap();
    assert!(sdk
        .register_event(EventDefinition {
            name: "feedback.sent".into(),
            category: Category::Diagnostics,
            properties: BTreeMap::from([("message".to_owned(), PropertyRule::Text)]),
        })
        .is_err());
}

#[test]
fn general_log_carries_info_fields_and_a_stack_with_extended_support() {
    let sdk = Telemetry::init(config()).unwrap();
    let info = [
        ("cursor_position", json!(" 120,340 ")),
        ("system_usage", json!(0.42)),
        ("focused", json!(true)),
    ];
    let stack = "Error: private payload\n    at moveCursor (/home/alice/editor.js:15:4)";
    let report = LogReport {
        message: Some("Cursor jumped"),
        info: &info,
        stacktrace: Some(stack),
        ..log_report()
    };
    // No consent: nothing is queued.
    sdk.log(report).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 0);

    // Diagnostics only: the entry is queued without the stack.
    sdk.set_consent(Category::Diagnostics, true).unwrap();
    sdk.log(report).unwrap();
    // Extended support: the stack is sanitized and sent with the entry.
    sdk.set_consent(Category::ExtendedSupport, true).unwrap();
    sdk.log(report).unwrap();
    sdk.command(json!({
        "op": "log",
        "report": {
            "code": "question.reported",
            "component": "quiz",
            "operation": "report",
            "severity": "error",
            "recoverability": "unknown"
        },
        "info": {"cursor_position": "1,2", "system_usage": 0.9},
        "stacktrace": stack
    }))
    .unwrap();

    for invalid in [json!(null), json!([1, 2]), json!({"x": 1}), json!("")] {
        assert_eq!(
            sdk.log(LogReport {
                info: &[("cursor_position", invalid)],
                ..log_report()
            }),
            Err(Error::InvalidInput("invalid log info field"))
        );
    }
    assert!(sdk
        .log(LogReport {
            info: &[("cursor position", json!(1))],
            ..log_report()
        })
        .is_err());
    let many: Vec<(String, Value)> = (0..17).map(|i| (format!("f{i}"), json!(i))).collect();
    let many: Vec<(&str, Value)> = many.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
    assert!(sdk
        .log(LogReport {
            info: &many,
            ..log_report()
        })
        .is_err());
    sdk.log(LogReport {
        info: &many[..16],
        ..log_report()
    })
    .unwrap();

    let queued = sdk.state().unwrap().queue.batch(10, now_unix_ms()).unwrap();
    assert_eq!(queued.len(), 4);
    let plain = queued
        .iter()
        .find(|e| e.event_name == "log" && e.properties.contains_key("message"))
        .unwrap();
    assert_eq!(plain.category, Category::Diagnostics);
    assert!(!plain.properties.contains_key("stacktrace"));
    assert_eq!(plain.properties["info.cursor_position"], "120,340");
    assert_eq!(plain.properties["info.system_usage"], 0.42);
    assert_eq!(plain.properties["info.focused"], true);
    let stacked: Vec<_> = queued
        .iter()
        .filter(|e| e.event_name == "log.stack")
        .collect();
    assert_eq!(stacked.len(), 2);
    for entry in &stacked {
        assert_eq!(entry.category, Category::ExtendedSupport);
        assert_eq!(
            entry.properties["stacktrace"],
            "at moveCursor (editor.js:15:4)"
        );
    }
    assert_eq!(stacked[1].properties["info.system_usage"], 0.9);

    // The generic entry point cannot send the stack variant, and info fields
    // exist only on log entries.
    assert!(sdk
        .event("log.stack", stacked[0].properties.clone())
        .is_err());
    assert!(sdk
        .event(
            "error",
            props([("code", json!("a.b")), ("info.x", json!(1))])
        )
        .is_err());

    // Withdrawing extended support removes the entries that carry a stack.
    sdk.set_consent(Category::ExtendedSupport, false).unwrap();
    assert_eq!(sdk.diagnostics().queue_depth, 2);
}
