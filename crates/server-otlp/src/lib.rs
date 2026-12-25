//! Decoder for the telemetry SDK's supported OTLP/HTTP subset.
//!
//! The caller supplies the authenticated application ID. Unsupported envelope,
//! resource and scope layouts fail the request. Invalid individual
//! records are counted and excluded. Errors never contain request data.

use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use std::collections::BTreeMap;
use std::fmt;
use telemetry_schema::{
    diagnostic_otlp_severity,
    log::{LOG_EVENT, LOG_STACK_EVENT},
    stack::{OTLP_STACKTRACE_ATTRIBUTE, STACKTRACE_PROPERTY, STACK_ERROR_EVENT},
    valid_metric_window, valid_span_histogram, validate_id, Category, Event, Limits, Properties,
    Registry, COUNTER_WINDOW_EVENT, SCHEMA_VERSION, SPAN_HISTOGRAM_BOUNDS_MS, SPAN_WINDOW_EVENT,
};
use uuid::Uuid;

mod policy;
#[cfg(feature = "protobuf")]
mod protobuf;

#[cfg(feature = "protobuf")]
pub use protobuf::{
    decode_protobuf_registered, encode_protobuf_response, encode_protobuf_status,
    MAX_PROTOBUF_BODY_BYTES,
};

pub use policy::{IdentifierPolicy, IdentifierPolicyError, IdentifierVocabulary};

pub const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_RECORDS: usize = 1024;
const MAX_JSON_DEPTH: usize = 16;
const NANOS_PER_MILLISECOND: u64 = 1_000_000;
const SDK_NAME: &str = "telemetry-cargo";
const SDK_LANGUAGE: &str = "rust";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Signal {
    Logs,
    Metrics,
    Traces,
}

#[derive(Default)]
pub struct Decoded {
    pub records: Vec<DecodedRecord>,
    pub rejected: usize,
}

pub struct DecodedRecord {
    pub payload: String,
    pub delivery_key: Option<Vec<u8>>,
}

impl fmt::Debug for Decoded {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Decoded")
            .field("accepted", &self.records.len())
            .field("rejected", &self.rejected)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecodeError {
    TooLarge,
    TooManyRecords,
    InvalidRequest,
    AppMismatch,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TooLarge => "OTLP JSON body exceeds size limit",
            Self::TooManyRecords => "OTLP JSON request exceeds record limit",
            Self::InvalidRequest => "invalid or unsupported OTLP JSON request",
            Self::AppMismatch => "OTLP service.name does not match the authenticated app",
        })
    }
}

impl std::error::Error for DecodeError {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct LogsRequest<'a> {
    #[serde(borrow, default)]
    resource_logs: Vec<LogResource<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct MetricsRequest<'a> {
    #[serde(borrow, default)]
    resource_metrics: Vec<MetricResource<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct TracesRequest<'a> {
    #[serde(borrow, default)]
    resource_spans: Vec<SpanResource<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct LogResource<'a> {
    resource: ResourceAttributes,
    #[serde(borrow)]
    scope_logs: Vec<LogScope<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct MetricResource<'a> {
    resource: ResourceAttributes,
    #[serde(borrow)]
    scope_metrics: Vec<MetricScope<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SpanResource<'a> {
    resource: ResourceAttributes,
    #[serde(borrow)]
    scope_spans: Vec<SpanScope<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResourceAttributes {
    attributes: Vec<Attribute>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Attribute {
    key: String,
    value: AnyValue,
}

#[derive(Deserialize)]
enum AnyValue {
    #[serde(rename = "stringValue")]
    String(String),
    #[serde(rename = "boolValue")]
    Bool(bool),
    #[serde(rename = "intValue")]
    Int(String),
    #[serde(rename = "doubleValue")]
    Double(f64),
}

impl AnyValue {
    fn into_json(self) -> Option<Value> {
        Some(match self {
            Self::String(value) => Value::String(value),
            Self::Bool(value) => Value::Bool(value),
            Self::Int(value) => Value::from(value.parse::<i64>().ok()?),
            Self::Double(value) => Value::from(serde_json::Number::from_f64(value)?),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scope {
    name: String,
    version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct LogScope<'a> {
    scope: Scope,
    #[serde(borrow)]
    log_records: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MetricScope<'a> {
    scope: Scope,
    #[serde(borrow)]
    metrics: Vec<Metric<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SpanScope<'a> {
    scope: Scope,
    #[serde(borrow)]
    spans: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Log {
    time_unix_nano: String,
    severity_number: u8,
    severity_text: String,
    body: AnyValue,
    attributes: Vec<Attribute>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Metric<'a> {
    name: String,
    unit: Option<String>,
    #[serde(borrow)]
    sum: Option<Sum<'a>>,
    #[serde(borrow)]
    histogram: Option<Histogram<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Histogram<'a> {
    aggregation_temporality: u8,
    #[serde(borrow)]
    data_points: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Sum<'a> {
    aggregation_temporality: u8,
    is_monotonic: bool,
    #[serde(borrow)]
    data_points: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Point {
    start_time_unix_nano: Option<String>,
    time_unix_nano: String,
    as_double: f64,
    attributes: Vec<Attribute>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct HistogramPoint {
    start_time_unix_nano: String,
    time_unix_nano: String,
    count: String,
    sum: f64,
    explicit_bounds: [f64; 8],
    bucket_counts: [String; 9],
    attributes: Vec<Attribute>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Span {
    trace_id: String,
    span_id: String,
    name: String,
    kind: u8,
    start_time_unix_nano: String,
    end_time_unix_nano: String,
    attributes: Vec<Attribute>,
}

#[derive(Serialize)]
struct Metadata {
    app_id: String,
    app_version: String,
    platform: String,
    sdk_version: String,
}

impl Metadata {
    fn from_attributes(app_id: &str, resource: ResourceAttributes) -> Result<Self, DecodeError> {
        let invalid = DecodeError::InvalidRequest;
        let mut attributes = attributes(resource.attributes).ok_or(invalid)?;
        match attributes.remove("service.name") {
            Some(Value::String(name)) if name == app_id => {}
            Some(Value::String(_)) => return Err(DecodeError::AppMismatch),
            _ => return Err(invalid),
        }
        let app_version = take_string(&mut attributes, "service.version").ok_or(invalid)?;
        let platform = take_string(&mut attributes, "telemetry.platform").ok_or(invalid)?;
        let sdk_version = take_string(&mut attributes, "telemetry.sdk.version").ok_or(invalid)?;
        if take_string(&mut attributes, "telemetry.sdk.name").as_deref() != Some(SDK_NAME)
            || take_string(&mut attributes, "telemetry.sdk.language").as_deref()
                != Some(SDK_LANGUAGE)
            || validate_id(&platform).is_err()
            || !valid_version(&app_version)
            || !valid_version(&sdk_version)
            || !attributes.is_empty()
        {
            return Err(invalid);
        }
        Ok(Self {
            app_id: app_id.to_owned(),
            app_version,
            platform,
            sdk_version,
        })
    }

    fn check_scope(&self, scope: &Scope) -> Result<(), DecodeError> {
        if scope.name == SDK_NAME && scope.version == self.sdk_version {
            Ok(())
        } else {
            Err(DecodeError::InvalidRequest)
        }
    }
}

#[derive(Serialize)]
struct Normalized<'a> {
    #[serde(flatten)]
    resource: &'a Metadata,
    schema_version: u32,
    category: Category,
    event_type: &'a str,
    occurred_at_unix_nano: u64,
    #[serde(flatten)]
    detail: Detail<'a>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Detail<'a> {
    Log {
        #[serde(flatten)]
        identity: Identity,
        severity_number: u8,
        properties: Properties,
    },
    Metric {
        metric: MetricValue<'a>,
    },
    Histogram {
        metric: HistogramValue<'a>,
    },
    Span {
        #[serde(flatten)]
        identity: Identity,
        span: SpanValue<'a>,
    },
}

#[derive(Serialize)]
struct Identity {
    event_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    workflow_id: Option<Uuid>,
}

#[derive(Serialize)]
struct MetricValue<'a> {
    name: &'a str,
    amount: f64,
    aggregation_temporality: &'static str,
    is_monotonic: bool,
    #[serde(flatten)]
    window: Option<MetricWindowTime>,
}

#[derive(Serialize)]
struct MetricWindowTime {
    window_start_unix_nano: u64,
    window_end_unix_nano: u64,
    sample_count: u64,
}

#[derive(Serialize)]
struct HistogramValue<'a> {
    name: &'a str,
    unit: &'static str,
    aggregation_temporality: &'static str,
    sum_ms: f64,
    explicit_bounds_ms: [f64; 8],
    bucket_counts: [u64; 9],
    #[serde(flatten)]
    window: MetricWindowTime,
}

#[derive(Serialize)]
struct SpanValue<'a> {
    trace_id: &'a str,
    span_id: &'a str,
    name: &'a str,
    start_time_unix_nano: u64,
    end_time_unix_nano: u64,
    kind: u8,
}

struct Common {
    category: Category,
    identity: Identity,
    properties: Properties,
}

/// Decode a trusted local fixture with the SDK's built-in schema checks.
/// Use [decode_registered] for untrusted network input.
pub fn decode(signal: Signal, app_id: &str, body: &[u8]) -> Result<Decoded, DecodeError> {
    decode_with_policy(signal, app_id, body, None)
}

/// Decode one signal using the authenticated app's configured vocabulary.
/// Body size applies to the decoded HTTP entity, even when compression is used.
pub fn decode_registered(
    signal: Signal,
    app_id: &str,
    body: &[u8],
    policy: &IdentifierPolicy,
) -> Result<Decoded, DecodeError> {
    decode_with_policy(signal, app_id, body, Some(policy))
}

fn decode_with_policy(
    signal: Signal,
    app_id: &str,
    body: &[u8],
    policy: Option<&IdentifierPolicy>,
) -> Result<Decoded, DecodeError> {
    if body.len() > MAX_BODY_BYTES {
        return Err(DecodeError::TooLarge);
    }
    validate_id(app_id).map_err(|_| DecodeError::InvalidRequest)?;
    check_json_depth(body)?;

    let mut result = Decoded::default();
    match signal {
        Signal::Logs => {
            let request: LogsRequest<'_> = parse_request(body)?;
            let registry = Registry::default();
            for resource in request.resource_logs {
                let metadata = Metadata::from_attributes(app_id, resource.resource)?;
                let resource_allowed =
                    policy.is_none_or(|policy| policy.allows_resource(&metadata));
                for scope in resource.scope_logs {
                    metadata.check_scope(&scope.scope)?;
                    result.add(scope.log_records.into_iter(), resource_allowed, |record| {
                        let log = serde_json::from_str(record.get()).ok()?;
                        normalize_log(&metadata, &registry, log, policy)
                    })?;
                }
            }
        }
        Signal::Metrics => {
            let request: MetricsRequest<'_> = parse_request(body)?;
            for resource in request.resource_metrics {
                let metadata = Metadata::from_attributes(app_id, resource.resource)?;
                let resource_allowed =
                    policy.is_none_or(|policy| policy.allows_resource(&metadata));
                for scope in resource.scope_metrics {
                    metadata.check_scope(&scope.scope)?;
                    for metric in scope.metrics {
                        match (metric.sum, metric.histogram, metric.unit.as_deref()) {
                            (Some(sum), None, None) => {
                                let name = sdk_metric_name(
                                    &metric.name,
                                    sum.aggregation_temporality,
                                    sum.is_monotonic,
                                    policy,
                                );
                                result.add(
                                    sum.data_points.into_iter(),
                                    resource_allowed,
                                    |record| {
                                        let point = serde_json::from_str(record.get()).ok()?;
                                        normalize_point(&metadata, name?, point)
                                    },
                                )?;
                            }
                            (None, Some(histogram), Some("ms")) => {
                                let name = sdk_histogram_name(
                                    &metric.name,
                                    histogram.aggregation_temporality,
                                    policy,
                                );
                                result.add(
                                    histogram.data_points.into_iter(),
                                    resource_allowed,
                                    |record| {
                                        let point = serde_json::from_str(record.get()).ok()?;
                                        normalize_histogram(&metadata, name?, point)
                                    },
                                )?;
                            }
                            _ => return Err(DecodeError::InvalidRequest),
                        }
                    }
                }
            }
        }
        Signal::Traces => {
            let request: TracesRequest<'_> = parse_request(body)?;
            for resource in request.resource_spans {
                let metadata = Metadata::from_attributes(app_id, resource.resource)?;
                let resource_allowed =
                    policy.is_none_or(|policy| policy.allows_resource(&metadata));
                for scope in resource.scope_spans {
                    metadata.check_scope(&scope.scope)?;
                    result.add(scope.spans.into_iter(), resource_allowed, |record| {
                        let span = serde_json::from_str(record.get()).ok()?;
                        normalize_span(&metadata, span, policy)
                    })?;
                }
            }
        }
    }
    Ok(result)
}

impl Decoded {
    fn add<T>(
        &mut self,
        records: impl ExactSizeIterator<Item = T>,
        resource_allowed: bool,
        mut normalize: impl FnMut(T) -> Option<DecodedRecord>,
    ) -> Result<(), DecodeError> {
        if self.records.len() + self.rejected + records.len() > MAX_RECORDS {
            return Err(DecodeError::TooManyRecords);
        }
        if !resource_allowed {
            self.rejected += records.len();
            return Ok(());
        }
        for record in records {
            match normalize(record) {
                Some(record) => self.records.push(record),
                None => self.rejected += 1,
            }
        }
        Ok(())
    }
}

// RawValue skips typed deserialization of an individual record. Bound its
// structural nesting before the main parser sees it. The main parser still
// validates delimiters, escaping, Unicode and all other JSON syntax.
fn check_json_depth(body: &[u8]) -> Result<(), DecodeError> {
    let mut depth = 0usize;
    let mut quoted = false;
    let mut escaped = false;
    for byte in body {
        if quoted {
            if escaped {
                escaped = false;
            } else if *byte == b'\\' {
                escaped = true;
            } else if *byte == b'"' {
                quoted = false;
            }
            continue;
        }
        match byte {
            b'"' => quoted = true,
            b'{' | b'[' => {
                depth += 1;
                if depth > MAX_JSON_DEPTH {
                    return Err(DecodeError::InvalidRequest);
                }
            }
            b'}' | b']' => depth = depth.checked_sub(1).ok_or(DecodeError::InvalidRequest)?,
            _ => {}
        }
    }
    Ok(())
}

fn parse_request<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T, DecodeError> {
    serde_json::from_slice(body).map_err(|_| DecodeError::InvalidRequest)
}

fn normalize_log(
    metadata: &Metadata,
    registry: &Registry,
    log: Log,
    policy: Option<&IdentifierPolicy>,
) -> Option<DecodedRecord> {
    let AnyValue::String(event_type) = log.body else {
        return None;
    };
    let timestamp = timestamp(&log.time_unix_nano)?;
    let common = Common::from_attributes(
        log.attributes,
        matches!(event_type.as_str(), STACK_ERROR_EVENT | LOG_STACK_EVENT),
    )?;
    let expected_severity = match event_type.as_str() {
        "error" | STACK_ERROR_EVENT | LOG_EVENT | LOG_STACK_EVENT => {
            diagnostic_otlp_severity(&common.properties).ok()?
        }
        "span" | "metric.increment" | COUNTER_WINDOW_EVENT | SPAN_WINDOW_EVENT => return None,
        _ => (9, "INFO"),
    };
    if (log.severity_number, log.severity_text.as_str()) != expected_severity {
        return None;
    }
    let event = Event {
        schema_version: SCHEMA_VERSION,
        event_id: common.identity.event_id.to_string(),
        app_id: metadata.app_id.clone(),
        app_version: metadata.app_version.clone(),
        platform: metadata.platform.clone(),
        sdk_version: metadata.sdk_version.clone(),
        category: common.category,
        event_name: event_type.clone(),
        occurred_at: timestamp / NANOS_PER_MILLISECOND,
        properties: common.properties,
        session_id: common.identity.session_id.map(|uuid| uuid.to_string()),
        workflow_id: common.identity.workflow_id.map(|uuid| uuid.to_string()),
    };
    let limits = Limits {
        max_properties: 128,
        max_string_bytes: 4096,
        max_event_bytes: 1024 * 1024,
    };
    registry.validate(&event, &limits).ok()?;
    if policy.is_some_and(|policy| !policy.allows_log(&event, registry)) {
        return None;
    }
    let delivery_key = Some(common.identity.event_id.as_bytes().to_vec());
    let normalized_type = match event_type.as_str() {
        "error" if matches!(log.severity_number, 9 | 13) => "diagnostic",
        STACK_ERROR_EVENT => "error",
        LOG_STACK_EVENT => LOG_EVENT,
        _ => &event_type,
    };
    normalized(
        metadata,
        common.category,
        normalized_type,
        timestamp,
        Detail::Log {
            identity: common.identity,
            severity_number: log.severity_number,
            properties: event.properties,
        },
        delivery_key,
    )
}

fn sdk_metric_name<'a>(
    qualified_name: &'a str,
    aggregation_temporality: u8,
    is_monotonic: bool,
    policy: Option<&IdentifierPolicy>,
) -> Option<&'a str> {
    let name = qualified_name.strip_prefix("telemetry.")?;
    (aggregation_temporality == 1
        && !is_monotonic
        && validate_id(name).is_ok()
        && policy.is_none_or(|policy| policy.allows_metric(name)))
    .then_some(name)
}

fn sdk_histogram_name<'a>(
    qualified_name: &'a str,
    aggregation_temporality: u8,
    policy: Option<&IdentifierPolicy>,
) -> Option<&'a str> {
    let name = qualified_name.strip_prefix("telemetry.span.")?;
    (aggregation_temporality == 1
        && validate_id(name).is_ok()
        && policy.is_none_or(|policy| policy.allows_span(name)))
    .then_some(name)
}

fn normalize_point(metadata: &Metadata, name: &str, point: Point) -> Option<DecodedRecord> {
    let mut attributes = attributes(point.attributes)?;
    let category = take_category(&mut attributes)?;
    let delivery_key = take_optional_uuid(&mut attributes, "telemetry.delivery_id")?
        .map(|uuid| uuid.as_bytes().to_vec());
    let end = timestamp(&point.time_unix_nano)?;
    let window = match point.start_time_unix_nano {
        Some(start) => {
            let count = attributes.remove("telemetry.sample_count")?.as_u64()?;
            Some(window_time(timestamp(&start)?, end, count)?)
        }
        None => None,
    };
    if category != Category::UsageAggregate
        || !attributes.is_empty()
        || !point.as_double.is_finite()
    {
        return None;
    }
    let event_type = if window.is_some() {
        COUNTER_WINDOW_EVENT
    } else {
        "metric.increment"
    };
    normalized(
        metadata,
        category,
        event_type,
        end,
        Detail::Metric {
            metric: MetricValue {
                name,
                amount: point.as_double,
                aggregation_temporality: "delta",
                is_monotonic: false,
                window,
            },
        },
        delivery_key,
    )
}

fn normalize_histogram(
    metadata: &Metadata,
    name: &str,
    point: HistogramPoint,
) -> Option<DecodedRecord> {
    let mut attributes = attributes(point.attributes)?;
    let category = take_category(&mut attributes)?;
    let delivery_key = take_optional_uuid(&mut attributes, "telemetry.delivery_id")?
        .map(|uuid| uuid.as_bytes().to_vec());
    if category != Category::Performance
        || !attributes.is_empty()
        || point.explicit_bounds != SPAN_HISTOGRAM_BOUNDS_MS
    {
        return None;
    }
    let count = timestamp(&point.count)?;
    let end = timestamp(&point.time_unix_nano)?;
    let window = window_time(timestamp(&point.start_time_unix_nano)?, end, count)?;
    let mut buckets = [0; 9];
    for (count, output) in point.bucket_counts.iter().zip(&mut buckets) {
        *output = timestamp(count)?;
    }
    if !valid_span_histogram(count, point.sum, &buckets) {
        return None;
    }
    normalized(
        metadata,
        category,
        SPAN_WINDOW_EVENT,
        end,
        Detail::Histogram {
            metric: HistogramValue {
                name,
                unit: "ms",
                aggregation_temporality: "delta",
                sum_ms: point.sum,
                explicit_bounds_ms: point.explicit_bounds,
                bucket_counts: buckets,
                window,
            },
        },
        delivery_key,
    )
}

fn window_time(start: u64, end: u64, count: u64) -> Option<MetricWindowTime> {
    (start.is_multiple_of(NANOS_PER_MILLISECOND)
        && end.is_multiple_of(NANOS_PER_MILLISECOND)
        && valid_metric_window(
            start / NANOS_PER_MILLISECOND,
            end / NANOS_PER_MILLISECOND,
            count,
        ))
    .then_some(MetricWindowTime {
        window_start_unix_nano: start,
        window_end_unix_nano: end,
        sample_count: count,
    })
}

fn normalize_span(
    metadata: &Metadata,
    span: Span,
    policy: Option<&IdentifierPolicy>,
) -> Option<DecodedRecord> {
    let start = timestamp(&span.start_time_unix_nano)?;
    let end = timestamp(&span.end_time_unix_nano)?;
    let trace_id = decode_hex::<16>(&span.trace_id)?;
    let span_id = decode_hex::<8>(&span.span_id)?;
    let common = Common::from_attributes(span.attributes, false)?;
    if span.kind != 1
        || start > end
        || validate_id(&span.name).is_err()
        || policy.is_some_and(|policy| !policy.allows_span(&span.name))
        || trace_id != *common.identity.event_id.as_bytes()
        || span_id != trace_id[8..]
        || common.category != Category::Performance
        || !common.properties.is_empty()
    {
        return None;
    }

    let mut delivery_key = trace_id.to_vec();
    delivery_key.extend(span_id);
    normalized(
        metadata,
        common.category,
        "span",
        end,
        Detail::Span {
            identity: common.identity,
            span: SpanValue {
                trace_id: &span.trace_id,
                span_id: &span.span_id,
                name: &span.name,
                start_time_unix_nano: start,
                end_time_unix_nano: end,
                kind: span.kind,
            },
        },
        Some(delivery_key),
    )
}

fn normalized(
    resource: &Metadata,
    category: Category,
    event_type: &str,
    occurred_at_unix_nano: u64,
    detail: Detail<'_>,
    delivery_key: Option<Vec<u8>>,
) -> Option<DecodedRecord> {
    let payload = serde_json::to_string(&Normalized {
        resource,
        schema_version: SCHEMA_VERSION,
        category,
        event_type,
        occurred_at_unix_nano,
        detail,
    })
    .ok()?;
    Some(DecodedRecord {
        payload,
        delivery_key,
    })
}

impl Common {
    fn from_attributes(input: Vec<Attribute>, stack_error: bool) -> Option<Self> {
        let mut attributes = attributes(input)?;
        let category = take_category(&mut attributes)?;
        let event_id = take_uuid(&mut attributes, "telemetry.event_id")?;
        if attributes.remove("telemetry.schema_version")?.as_u64()? != u64::from(SCHEMA_VERSION) {
            return None;
        }
        let session_id = take_optional_uuid(&mut attributes, "telemetry.session_id")?;
        let workflow_id = take_optional_uuid(&mut attributes, "telemetry.workflow_id")?;
        if category != Category::UsageSession && (session_id.is_some() || workflow_id.is_some()) {
            return None;
        }
        let stacktrace = if stack_error {
            attributes.remove(OTLP_STACKTRACE_ATTRIBUTE)
        } else {
            None
        };
        let mut properties = attributes
            .into_iter()
            .map(|(key, value)| Some((key.strip_prefix("telemetry.property.")?.to_owned(), value)))
            .collect::<Option<Properties>>()?;
        if stack_error && properties.contains_key(STACKTRACE_PROPERTY) {
            return None;
        }
        if let Some(value) = stacktrace {
            properties.insert(STACKTRACE_PROPERTY.to_owned(), value);
        }

        Some(Self {
            category,
            identity: Identity {
                event_id,
                session_id,
                workflow_id,
            },
            properties,
        })
    }
}

fn attributes(input: Vec<Attribute>) -> Option<BTreeMap<String, Value>> {
    let mut attributes = BTreeMap::new();
    for attribute in input {
        if attributes
            .insert(attribute.key, attribute.value.into_json()?)
            .is_some()
        {
            return None;
        }
    }
    Some(attributes)
}

fn take_string(attributes: &mut BTreeMap<String, Value>, key: &str) -> Option<String> {
    match attributes.remove(key)? {
        Value::String(value) => Some(value),
        _ => None,
    }
}

fn take_category(attributes: &mut BTreeMap<String, Value>) -> Option<Category> {
    serde_json::from_value(attributes.remove("telemetry.category")?).ok()
}

fn take_uuid(attributes: &mut BTreeMap<String, Value>, key: &str) -> Option<Uuid> {
    let value = take_string(attributes, key)?;
    let id = Uuid::parse_str(&value).ok()?;
    (id.get_version() == Some(uuid::Version::Random)
        && id.get_variant() == uuid::Variant::RFC4122
        && id
            .hyphenated()
            .encode_lower(&mut Uuid::encode_buffer())
            .eq_ignore_ascii_case(&value))
    .then_some(id)
}

fn take_optional_uuid(attributes: &mut BTreeMap<String, Value>, key: &str) -> Option<Option<Uuid>> {
    if attributes.contains_key(key) {
        take_uuid(attributes, key).map(Some)
    } else {
        Some(None)
    }
}

fn timestamp(value: &str) -> Option<u64> {
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

fn valid_version(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 4096
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'+'))
}

fn decode_hex<const N: usize>(value: &str) -> Option<[u8; N]> {
    if value.len() != N * 2 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0; N];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[index * 2..index * 2 + 2], 16).ok()?;
    }
    (bytes != [0; N]).then_some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const APP: &str = "example.app";
    const TIME: &str = "1700000000123000000";
    const EVENT_ID: &str = "00112233-4455-4677-8899-aabbccddeeff";

    fn string_attribute(key: &str, value: &str) -> Value {
        json!({"key": key, "value": {"stringValue": value}})
    }

    fn resource(app_id: &str) -> Value {
        json!({"attributes": [
            string_attribute("service.name", app_id),
            string_attribute("service.version", "1.0.0"),
            string_attribute("telemetry.platform", "linux"),
            string_attribute("telemetry.sdk.version", "0.1.0"),
            string_attribute("telemetry.sdk.name", SDK_NAME),
            string_attribute("telemetry.sdk.language", SDK_LANGUAGE)
        ]})
    }

    fn common(category: &str) -> Vec<Value> {
        vec![
            string_attribute("telemetry.event_id", EVENT_ID),
            string_attribute("telemetry.category", category),
            json!({"key": "telemetry.schema_version", "value": {"intValue": "1"}}),
        ]
    }

    fn scope() -> Value {
        json!({"name": SDK_NAME, "version": "0.1.0"})
    }

    fn error_log(message: &str) -> Value {
        let mut attributes = common("diagnostics");
        attributes.extend([
            string_attribute("telemetry.property.code", "import.failed"),
            string_attribute("telemetry.property.message", message),
        ]);
        json!({
            "timeUnixNano": TIME,
            "severityNumber": 17,
            "severityText": "ERROR",
            "body": {"stringValue": "error"},
            "attributes": attributes,
        })
    }

    fn log_resource(app: &str, records: Vec<Value>) -> Value {
        json!({
            "resource": resource(app),
            "scopeLogs": [{"scope": scope(), "logRecords": records}],
        })
    }

    fn decode_json(signal: Signal, body: Value) -> Result<Decoded, DecodeError> {
        decode(signal, APP, &serde_json::to_vec(&body).unwrap())
    }

    fn payload(decoded: &Decoded) -> Value {
        serde_json::from_str(&decoded.records[0].payload).unwrap()
    }

    #[test]
    fn normalizes_sdk_error_and_reports_invalid_records() {
        let body = json!({"resourceLogs": [
            log_resource(APP, vec![error_log("[redacted]"), error_log("raw text")]),
        ]});
        let decoded = decode_json(Signal::Logs, body).unwrap();
        assert_eq!(decoded.rejected, 1);
        assert_eq!(decoded.records.len(), 1);
        let id = Uuid::parse_str(EVENT_ID).unwrap();
        assert_eq!(
            decoded.records[0].delivery_key.as_deref(),
            Some(id.as_bytes().as_slice())
        );
        assert_eq!(
            payload(&decoded),
            json!({
                "app_id": APP,
                "app_version": "1.0.0",
                "platform": "linux",
                "sdk_version": "0.1.0",
                "schema_version": 1,
                "category": "diagnostics",
                "event_type": "error",
                "occurred_at_unix_nano": 1_700_000_000_123_000_000_u64,
                "event_id": EVENT_ID,
                "severity_number": 17,
                "properties": {"code": "import.failed", "message": "[redacted]"},
            })
        );
    }

    #[test]
    fn validates_typed_error_reports_and_matches_otlp_severity() {
        let typed_report = |severity, number, text| {
            let mut attributes = common("diagnostics");
            attributes.extend([
                string_attribute("telemetry.property.code", "import.failed"),
                string_attribute("telemetry.property.component", "search"),
                string_attribute("telemetry.property.operation", "import"),
                string_attribute("telemetry.property.severity", severity),
                string_attribute("telemetry.property.recoverability", "recoverable"),
            ]);
            json!({
                "timeUnixNano": TIME,
                "severityNumber": number,
                "severityText": text,
                "body": {"stringValue": "error"},
                "attributes": attributes,
            })
        };
        let mut missing = typed_report("critical", 21, "CRITICAL");
        missing["attributes"].as_array_mut().unwrap().pop();
        let mismatched = typed_report("critical", 17, "ERROR");
        let body = json!({"resourceLogs": [
            log_resource(APP, vec![
                typed_report("error", 17, "ERROR"),
                typed_report("critical", 21, "CRITICAL"),
                typed_report("fatal", 24, "FATAL"),
                missing,
                mismatched,
            ]),
        ]});
        let decoded = decode_json(Signal::Logs, body).unwrap();
        assert_eq!(decoded.rejected, 2);
        let severities: Vec<_> = decoded
            .records
            .iter()
            .map(|record| {
                let payload: Value = serde_json::from_str(&record.payload).unwrap();
                assert_eq!(payload["event_type"], "error");
                assert_eq!(payload["properties"]["code"], "import.failed");
                payload["severity_number"].as_u64().unwrap()
            })
            .collect();
        assert_eq!(severities, [17, 21, 24]);
    }

    #[test]
    fn rejects_spoofed_app_across_all_resources() {
        let body = json!({"resourceLogs": [
            log_resource(APP, vec![error_log("[redacted]")]),
            log_resource("other.app", vec![error_log("[redacted]")]),
        ]});
        assert_eq!(
            decode_json(Signal::Logs, body).unwrap_err(),
            DecodeError::AppMismatch
        );

        let mut duplicate = log_resource(APP, vec![error_log("[redacted]")]);
        duplicate["resource"]["attributes"]
            .as_array_mut()
            .unwrap()
            .push(string_attribute("service.name", APP));
        assert_eq!(
            decode_json(Signal::Logs, json!({"resourceLogs": [duplicate]})).unwrap_err(),
            DecodeError::InvalidRequest
        );
    }

    #[test]
    fn preserves_signed_delta_without_delivery_key_and_rejects_unknown_labels() {
        let point = json!({
            "timeUnixNano": TIME,
            "asDouble": -1.5,
            "attributes": [string_attribute("telemetry.category", "usage_aggregate")],
        });
        let mut unsupported = point.clone();
        unsupported["attributes"]
            .as_array_mut()
            .unwrap()
            .push(string_attribute("telemetry.event_id", EVENT_ID));
        let body = json!({"resourceMetrics": [{
            "resource": resource(APP),
            "scopeMetrics": [{"scope": scope(), "metrics": [{
                "name": "telemetry.documents.imported",
                "sum": {"aggregationTemporality": 1, "isMonotonic": false, "dataPoints": [point, unsupported]},
            }]}],
        }]});
        let decoded = decode_json(Signal::Metrics, body).unwrap();
        assert_eq!(decoded.rejected, 1);
        assert_eq!(decoded.records.len(), 1);
        assert_eq!(decoded.records[0].delivery_key, None);
        assert_eq!(
            payload(&decoded)["metric"],
            json!({
                "name": "documents.imported",
                "amount": -1.5,
                "aggregation_temporality": "delta",
                "is_monotonic": false,
            })
        );
    }

    #[test]
    fn metric_windows_validate_timing_consent_category_and_bucket_counts() {
        let wire: Value = serde_json::from_str(include_str!(
            "../../../schemas/fixtures/otlp-window-v1.json"
        ))
        .unwrap();
        let policy = IdentifierPolicy::new(IdentifierVocabulary {
            releases: vec!["1.0.0".to_owned()],
            platforms: vec!["linux".to_owned()],
            sdk_versions: vec!["0.1.0".to_owned()],
            metrics: vec!["documents.imported".to_owned()],
            spans: vec!["document.ocr".to_owned()],
            ..IdentifierVocabulary::default()
        })
        .unwrap();
        let decoded =
            decode_registered(Signal::Metrics, APP, wire.to_string().as_bytes(), &policy).unwrap();
        assert_eq!(decoded.rejected, 0);
        assert_eq!(decoded.records.len(), 2);

        let counter = payload(&decoded);
        assert_eq!(counter["event_type"], COUNTER_WINDOW_EVENT);
        assert_eq!(counter["category"], "usage_aggregate");
        assert_eq!(counter["metric"]["amount"], -1.5);
        assert_eq!(counter["metric"]["sample_count"], 2);
        assert_eq!(
            counter["metric"]["window_start_unix_nano"],
            1_700_000_040_000_000_000_u64
        );
        assert_eq!(
            counter["metric"]["window_end_unix_nano"],
            1_700_000_100_000_000_000_u64
        );
        let span: Value = serde_json::from_str(&decoded.records[1].payload).unwrap();
        assert_eq!(span["event_type"], SPAN_WINDOW_EVENT);
        assert_eq!(span["category"], "performance");
        assert_eq!(span["metric"]["sum_ms"], 5.125);
        assert_eq!(
            span["metric"]["bucket_counts"],
            json!([1, 1, 0, 0, 0, 0, 0, 0, 0])
        );

        let mut invalid = wire.clone();
        let instruments = invalid["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
            .as_array_mut()
            .unwrap();
        instruments[0]["sum"]["dataPoints"][0]["startTimeUnixNano"] = json!("2");
        instruments[1]["histogram"]["dataPoints"][0]["bucketCounts"][0] = json!("2");
        let bad = decode_registered(
            Signal::Metrics,
            APP,
            invalid.to_string().as_bytes(),
            &policy,
        )
        .unwrap();
        assert_eq!(bad.rejected, 2);
        assert!(bad.records.is_empty());
    }

    #[test]
    fn metric_delivery_ids_are_private_dedup_keys_and_reject_malformed_attributes() {
        let mut body: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/otlp-sdk-v1.json")).unwrap();
        let metrics = &mut body["/v1/metrics"];
        let points = metrics["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]["sum"]
            ["dataPoints"]
            .as_array_mut()
            .unwrap();

        let mut point = points[0].clone();
        let attributes = point["attributes"].as_array_mut().unwrap();
        attributes.push(string_attribute("telemetry.delivery_id", EVENT_ID));
        let mut duplicate_attribute = point.clone();
        duplicate_attribute["attributes"]
            .as_array_mut()
            .unwrap()
            .push(string_attribute("telemetry.delivery_id", EVENT_ID));
        points.extend([point.clone(), point.clone(), duplicate_attribute]);

        for invalid in [
            json!({"stringValue": "123"}),
            json!({"stringValue": "00112233-4455-1677-8899-aabbccddeeff"}),
            json!({"boolValue": true}),
        ] {
            let mut point = point.clone();
            point["attributes"][1]["value"] = invalid;
            points.push(point);
        }

        let decoded = decode_json(Signal::Metrics, metrics.clone()).unwrap();
        assert_eq!(decoded.rejected, 4);
        assert_eq!(decoded.records.len(), 3);
        assert!(decoded.records[0].delivery_key.is_none());
        let id = Uuid::parse_str(EVENT_ID).unwrap();
        for record in &decoded.records[1..] {
            assert_eq!(
                record.delivery_key.as_deref(),
                Some(id.as_bytes().as_slice())
            );
            assert_eq!(record.payload, decoded.records[0].payload);
            assert!(!record.payload.contains(EVENT_ID));
            assert!(!record.payload.contains("telemetry.delivery_id"));
        }
    }

    #[test]
    fn preserves_span_timing_and_both_identity_parts() {
        let span = json!({
            "traceId": "00112233445546778899aabbccddeeff",
            "spanId": "8899aabbccddeeff",
            "name": "document.ocr",
            "startTimeUnixNano": "1700000000122875000",
            "endTimeUnixNano": TIME,
            "kind": 1,
            "attributes": common("performance"),
        });
        let mut invalid = span.clone();
        invalid["spanId"] = json!("0000000000000000");
        let body = json!({"resourceSpans": [{
            "resource": resource(APP),
            "scopeSpans": [{"scope": scope(), "spans": [span, invalid]}],
        }]});
        let decoded = decode_json(Signal::Traces, body).unwrap();
        assert_eq!(decoded.rejected, 1);
        assert_eq!(decoded.records.len(), 1);
        let key = decoded.records[0].delivery_key.as_ref().unwrap();
        assert_eq!(key.len(), 24);
        assert_eq!(&key[..16], Uuid::parse_str(EVENT_ID).unwrap().as_bytes());
        assert_eq!(&key[16..], &key[8..16]);
        assert_eq!(
            payload(&decoded)["span"]["start_time_unix_nano"],
            1_700_000_000_122_875_000_u64
        );
        assert_eq!(
            payload(&decoded)["span"]["end_time_unix_nano"],
            1_700_000_000_123_000_000_u64
        );
    }

    #[test]
    fn accepts_the_sdk_golden_fixture_for_each_signal() {
        let wire: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/otlp-sdk-v1.json")).unwrap();
        for (signal, path, delivery_key_length) in [
            (Signal::Logs, "/v1/logs", Some(16)),
            (Signal::Metrics, "/v1/metrics", None),
            (Signal::Traces, "/v1/traces", Some(24)),
        ] {
            let decoded = decode_json(signal, wire[path].clone()).unwrap();
            assert_eq!(decoded.rejected, 0, "{path}");
            assert_eq!(decoded.records.len(), 1, "{path}");
            assert_eq!(payload(&decoded)["app_id"], APP);
            assert_eq!(
                decoded.records[0].delivery_key.as_ref().map(Vec::len),
                delivery_key_length
            );
        }
    }

    #[test]
    fn enforces_registered_labels_per_signal_and_application() {
        let wire: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/otlp-sdk-v1.json")).unwrap();
        let policy = IdentifierPolicy::new(IdentifierVocabulary {
            releases: vec!["1.0.0".to_owned()],
            platforms: vec!["linux".to_owned()],
            sdk_versions: vec!["0.1.0".to_owned()],
            properties: BTreeMap::from([(
                "error".to_owned(),
                BTreeMap::from([("code".to_owned(), vec!["import.failed".to_owned()])]),
            )]),
            metrics: vec!["documents.imported".to_owned()],
            spans: vec!["document.ocr".to_owned()],
            ..IdentifierVocabulary::default()
        })
        .unwrap();

        for (signal, path, label) in [
            (Signal::Logs, "/v1/logs", "import.failed"),
            (Signal::Metrics, "/v1/metrics", "documents.imported"),
            (Signal::Traces, "/v1/traces", "document.ocr"),
        ] {
            let body = wire[path].to_string();
            let decoded = decode_registered(signal, APP, body.as_bytes(), &policy).unwrap();
            assert_eq!(decoded.records.len(), 1);
            assert_eq!(decoded.rejected, 0);
            for unregistered in [
                body.replace(label, "unregistered.identifier"),
                body.replace("1.0.0", "2.0.0"),
                body.replace("linux", "other.platform"),
                body.replace("0.1.0", "0.2.0"),
            ] {
                let decoded =
                    decode_registered(signal, APP, unregistered.as_bytes(), &policy).unwrap();
                assert!(decoded.records.is_empty());
                assert_eq!(decoded.rejected, 1);
            }
            assert_eq!(
                decode_registered(signal, "other.app", body.as_bytes(), &policy).unwrap_err(),
                DecodeError::AppMismatch
            );
        }
    }

    #[test]
    fn normalizes_only_registered_typed_lower_diagnostics() {
        let diagnostic = |severity, number, text, code| {
            let mut attributes = common("diagnostics");
            attributes.extend([
                string_attribute("telemetry.property.code", code),
                string_attribute("telemetry.property.component", "documents"),
                string_attribute("telemetry.property.operation", "import"),
                string_attribute("telemetry.property.severity", severity),
                string_attribute("telemetry.property.recoverability", "recoverable"),
            ]);
            json!({
                "timeUnixNano": TIME,
                "severityNumber": number,
                "severityText": text,
                "body": {"stringValue": "error"},
                "attributes": attributes,
            })
        };
        let mut incomplete = diagnostic("warn", 13, "WARN", "import.status");
        incomplete["attributes"].as_array_mut().unwrap().pop();
        let logs = vec![
            diagnostic("info", 9, "INFO", "import.status"),
            diagnostic("warn", 13, "WARN", "import.status"),
            diagnostic("debug", 5, "DEBUG", "import.status"),
            diagnostic("trace", 1, "TRACE", "import.status"),
            diagnostic("warn", 9, "INFO", "import.status"),
            diagnostic("warn", 13, "WARN", "unregistered.code"),
            incomplete,
        ];
        let body = json!({"resourceLogs": [log_resource(APP, logs)]});
        let policy = IdentifierPolicy::new(IdentifierVocabulary {
            releases: vec!["1.0.0".to_owned()],
            platforms: vec!["linux".to_owned()],
            sdk_versions: vec!["0.1.0".to_owned()],
            properties: BTreeMap::from([(
                "error".to_owned(),
                BTreeMap::from([
                    ("code".to_owned(), vec!["import.status".to_owned()]),
                    ("component".to_owned(), vec!["documents".to_owned()]),
                    ("operation".to_owned(), vec!["import".to_owned()]),
                ]),
            )]),
            ..IdentifierVocabulary::default()
        })
        .unwrap();
        let decoded =
            decode_registered(Signal::Logs, APP, body.to_string().as_bytes(), &policy).unwrap();
        assert_eq!(decoded.rejected, 5);
        assert_eq!(decoded.records.len(), 2);
        for (record, severity) in decoded.records.iter().zip([9, 13]) {
            let value: Value = serde_json::from_str(&record.payload).unwrap();
            assert_eq!(value["event_type"], "diagnostic");
            assert_eq!(value["category"], "diagnostics");
            assert_eq!(value["severity_number"], severity);
        }
    }

    #[test]
    fn typed_context_requires_the_exact_pair_in_the_app_vocabulary() {
        let diagnostic = |key, value| {
            let mut attributes = common("diagnostics");
            attributes.extend([
                string_attribute("telemetry.property.code", "import.failed"),
                string_attribute("telemetry.property.component", "documents"),
                string_attribute("telemetry.property.operation", "import"),
                string_attribute("telemetry.property.severity", "critical"),
                string_attribute("telemetry.property.recoverability", "recoverable"),
                string_attribute("telemetry.property.context_key", key),
                string_attribute("telemetry.property.context_value", value),
            ]);
            json!({
                "timeUnixNano": TIME,
                "severityNumber": 21,
                "severityText": "CRITICAL",
                "body": {"stringValue": "error"},
                "attributes": attributes,
            })
        };
        let mut incomplete = diagnostic("media", "pdf");
        incomplete["attributes"].as_array_mut().unwrap().pop();
        let request = json!({"resourceLogs": [log_resource(APP, vec![
            diagnostic("media", "pdf"),
            diagnostic("transport", "offline"),
            diagnostic("transport", "pdf"),
            incomplete,
        ])]})
        .to_string();
        let vocabulary = |error_context| IdentifierVocabulary {
            releases: vec!["1.0.0".to_owned()],
            platforms: vec!["linux".to_owned()],
            sdk_versions: vec!["0.1.0".to_owned()],
            properties: BTreeMap::from([(
                "error".to_owned(),
                BTreeMap::from([
                    ("code".to_owned(), vec!["import.failed".to_owned()]),
                    ("component".to_owned(), vec!["documents".to_owned()]),
                    ("operation".to_owned(), vec!["import".to_owned()]),
                ]),
            )]),
            error_context,
            ..IdentifierVocabulary::default()
        };
        let empty = IdentifierPolicy::new(vocabulary(BTreeMap::new())).unwrap();
        let denied = decode_registered(Signal::Logs, APP, request.as_bytes(), &empty).unwrap();
        assert_eq!(denied.rejected, 4);
        let allowed = IdentifierPolicy::new(vocabulary(BTreeMap::from([
            ("media".to_owned(), vec!["pdf".to_owned()]),
            ("transport".to_owned(), vec!["offline".to_owned()]),
        ])))
        .unwrap();
        let decoded = decode_registered(Signal::Logs, APP, request.as_bytes(), &allowed).unwrap();
        assert_eq!(decoded.rejected, 2);
        assert_eq!(decoded.records.len(), 2);
        let value = payload(&decoded);
        assert_eq!(value["event_type"], "error");
        assert_eq!(value["properties"]["context_key"], "media");
        assert_eq!(value["properties"]["context_value"], "pdf");

        let mut misplaced = vocabulary(BTreeMap::new());
        misplaced
            .properties
            .get_mut("error")
            .unwrap()
            .insert("context_key".to_owned(), vec!["media".to_owned()]);
        assert_eq!(
            IdentifierPolicy::new(misplaced).err(),
            Some(IdentifierPolicyError::UnknownIdentifierProperty)
        );
    }

    #[test]
    fn extended_error_stack_is_validated_scoped_and_normalized() {
        let stack = "at importDocument (import.js:12:8)";
        let mut attributes = common("extended_support");
        attributes.extend([
            string_attribute("telemetry.property.code", "import.failed"),
            string_attribute("telemetry.property.component", "documents"),
            string_attribute("telemetry.property.operation", "import"),
            string_attribute("telemetry.property.severity", "fatal"),
            string_attribute("telemetry.property.recoverability", "unrecoverable"),
            string_attribute(OTLP_STACKTRACE_ATTRIBUTE, stack),
        ]);
        let stack_error = json!({
            "timeUnixNano": TIME,
            "severityNumber": 24,
            "severityText": "FATAL",
            "body": {"stringValue": STACK_ERROR_EVENT},
            "attributes": attributes,
        });
        let mut unsafe_stack = stack_error.clone();
        let attributes = unsafe_stack["attributes"].as_array_mut().unwrap();
        attributes.pop();
        attributes.push(string_attribute(
            OTLP_STACKTRACE_ATTRIBUTE,
            "at f (/home/name/f.js:1)",
        ));
        let mut ordinary_error = stack_error.clone();
        ordinary_error["body"]["stringValue"] = json!("error");
        ordinary_error["attributes"][1] = string_attribute("telemetry.category", "diagnostics");
        let mut wrong_label = stack_error.clone();
        wrong_label["attributes"][3] =
            string_attribute("telemetry.property.code", "different.code");
        let mut prefixed_stack = stack_error.clone();
        prefixed_stack["attributes"]
            .as_array_mut()
            .unwrap()
            .push(string_attribute("telemetry.property.stacktrace", stack));
        let mut no_stack = stack_error.clone();
        no_stack["attributes"].as_array_mut().unwrap().pop();
        let body = json!({
            "resourceLogs": [log_resource(APP, vec![
                stack_error, unsafe_stack, ordinary_error, wrong_label, prefixed_stack, no_stack,
            ])]
        });
        let policy = IdentifierPolicy::new(IdentifierVocabulary {
            releases: vec!["1.0.0".to_owned()],
            platforms: vec!["linux".to_owned()],
            sdk_versions: vec!["0.1.0".to_owned()],
            properties: BTreeMap::from([(
                "error".to_owned(),
                BTreeMap::from([
                    ("code".to_owned(), vec!["import.failed".to_owned()]),
                    ("component".to_owned(), vec!["documents".to_owned()]),
                    ("operation".to_owned(), vec!["import".to_owned()]),
                ]),
            )]),
            ..IdentifierVocabulary::default()
        })
        .unwrap();
        let decoded =
            decode_registered(Signal::Logs, APP, body.to_string().as_bytes(), &policy).unwrap();
        assert_eq!(decoded.rejected, 4);
        assert_eq!(decoded.records.len(), 2);
        let document = payload(&decoded);
        assert_eq!(document["event_type"], "error");
        assert_eq!(document["category"], "extended_support");
        assert_eq!(document["properties"]["stacktrace"], stack);
        assert!(!decoded.records[1].payload.contains("stacktrace"));
    }

    #[test]
    fn typed_grouping_keys_require_exact_app_vocabulary() {
        let mut attributes = common("diagnostics");
        attributes.extend([
            string_attribute("telemetry.property.code", "import.failed"),
            string_attribute("telemetry.property.component", "documents"),
            string_attribute("telemetry.property.operation", "import"),
            string_attribute("telemetry.property.severity", "critical"),
            string_attribute("telemetry.property.recoverability", "recoverable"),
            string_attribute("telemetry.property.grouping_key", "temporary-io"),
        ]);
        let grouped = json!({
            "timeUnixNano": TIME,
            "severityNumber": 21,
            "severityText": "CRITICAL",
            "body": {"stringValue": "error"},
            "attributes": attributes,
        });
        let mut ungrouped = grouped.clone();
        ungrouped["attributes"].as_array_mut().unwrap().pop();
        let body = json!({"resourceLogs": [
            log_resource(APP, vec![grouped, ungrouped]),
        ]})
        .to_string();
        let mut identifiers = BTreeMap::from([
            ("code".to_owned(), vec!["import.failed".to_owned()]),
            ("component".to_owned(), vec!["documents".to_owned()]),
            ("operation".to_owned(), vec!["import".to_owned()]),
        ]);
        let policy = |identifiers| {
            IdentifierPolicy::new(IdentifierVocabulary {
                releases: vec!["1.0.0".to_owned()],
                platforms: vec!["linux".to_owned()],
                sdk_versions: vec!["0.1.0".to_owned()],
                properties: BTreeMap::from([("error".to_owned(), identifiers)]),
                ..IdentifierVocabulary::default()
            })
            .unwrap()
        };
        let omitted = decode_registered(
            Signal::Logs,
            APP,
            body.as_bytes(),
            &policy(identifiers.clone()),
        )
        .unwrap();
        assert_eq!(omitted.rejected, 1);
        assert_eq!(omitted.records.len(), 1);
        assert!(payload(&omitted)["properties"]
            .get("grouping_key")
            .is_none());

        identifiers.insert("grouping_key".to_owned(), vec!["different-io".to_owned()]);
        let mismatch = decode_registered(
            Signal::Logs,
            APP,
            body.as_bytes(),
            &policy(identifiers.clone()),
        )
        .unwrap();
        assert_eq!(mismatch.rejected, 1);

        identifiers.insert("grouping_key".to_owned(), vec!["temporary-io".to_owned()]);
        let accepted =
            decode_registered(Signal::Logs, APP, body.as_bytes(), &policy(identifiers)).unwrap();
        assert_eq!(accepted.rejected, 0);
        assert_eq!(accepted.records.len(), 2);
        assert_eq!(
            payload(&accepted)["properties"]["grouping_key"],
            "temporary-io"
        );
    }

    #[test]
    fn bounds_registered_vocabulary_and_validates_property_rules() {
        for (vocabulary, expected_error) in [
            (
                IdentifierVocabulary {
                    releases: vec!["1.0.0".to_owned(); 1025],
                    ..IdentifierVocabulary::default()
                },
                IdentifierPolicyError::TooManyValues,
            ),
            (
                IdentifierVocabulary {
                    platforms: vec!["linux".to_owned(), "linux".to_owned()],
                    ..IdentifierVocabulary::default()
                },
                IdentifierPolicyError::DuplicateValue,
            ),
            (
                IdentifierVocabulary {
                    spans: vec!["some/path".to_owned()],
                    ..IdentifierVocabulary::default()
                },
                IdentifierPolicyError::InvalidValue,
            ),
            (
                IdentifierVocabulary {
                    properties: BTreeMap::from([(
                        "error".to_owned(),
                        BTreeMap::from([("message".to_owned(), vec!["text".to_owned()])]),
                    )]),
                    ..IdentifierVocabulary::default()
                },
                IdentifierPolicyError::UnknownIdentifierProperty,
            ),
        ] {
            assert_eq!(
                IdentifierPolicy::new(vocabulary).err(),
                Some(expected_error)
            );
        }
    }

    #[test]
    fn rejects_deep_raw_records_without_counting_brackets_in_strings() {
        let start = "[".repeat(MAX_JSON_DEPTH * 2);
        let end = "]".repeat(MAX_JSON_DEPTH * 2);
        let body = json!({"resourceLogs": [log_resource(APP, vec![Value::Null])]});
        let nested = body
            .to_string()
            .replacen("null", &format!("{start}null{end}"), 1);
        assert_eq!(
            decode(Signal::Logs, APP, nested.as_bytes()).unwrap_err(),
            DecodeError::InvalidRequest
        );
        let quoted = serde_json::to_string(&format!(r#""\\{start}"#)).unwrap();
        assert_eq!(check_json_depth(quoted.as_bytes()), Ok(()));
    }

    #[test]
    fn bounds_requests_and_keeps_parser_errors_input_free() {
        assert_eq!(
            decode(Signal::Logs, APP, &vec![b' '; MAX_BODY_BYTES + 1]).unwrap_err(),
            DecodeError::TooLarge
        );
        let body = json!({"resourceLogs": [
            log_resource(APP, vec![Value::Null; MAX_RECORDS]),
            log_resource(APP, vec![Value::Null]),
        ]});
        assert_eq!(
            decode_json(Signal::Logs, body).unwrap_err(),
            DecodeError::TooManyRecords
        );
        assert_eq!(
            decode(Signal::Logs, APP, br#"{"unsupported":"raw text"}"#)
                .unwrap_err()
                .to_string(),
            "invalid or unsupported OTLP JSON request"
        );
        let decoded = decode(Signal::Logs, APP, b"{}").unwrap();
        assert!(decoded.records.is_empty());
        assert_eq!(decoded.rejected, 0);
    }

    #[test]
    fn general_log_keeps_its_message_and_follows_the_application_vocabulary() {
        let message = "The answer key is wrong.\nSee question 12.";
        let entry = |code: &str, message: Option<&str>| {
            let mut attributes = common("diagnostics");
            attributes.extend([
                string_attribute("telemetry.property.code", code),
                string_attribute("telemetry.property.component", "quiz"),
                string_attribute("telemetry.property.operation", "report"),
                string_attribute("telemetry.property.severity", "warn"),
                string_attribute("telemetry.property.recoverability", "unknown"),
            ]);
            if let Some(message) = message {
                attributes.push(string_attribute("telemetry.property.message", message));
            }
            json!({
                "timeUnixNano": TIME,
                "severityNumber": 13,
                "severityText": "WARN",
                "body": {"stringValue": LOG_EVENT},
                "attributes": attributes,
            })
        };
        let mut wrong_severity = entry("question.reported", Some(message));
        wrong_severity["severityNumber"] = json!(9);
        wrong_severity["severityText"] = json!("INFO");
        let too_long = "x".repeat(501);
        let body = json!({
            "resourceLogs": [log_resource(APP, vec![
                entry("question.reported", Some(message)),
                entry("question.reported", None),
                entry("unregistered.code", Some(message)),
                entry("question.reported", Some(" padded ")),
                entry("question.reported", Some(&too_long)),
                wrong_severity,
            ])]
        });
        let policy = IdentifierPolicy::new(IdentifierVocabulary {
            releases: vec!["1.0.0".to_owned()],
            platforms: vec!["linux".to_owned()],
            sdk_versions: vec!["0.1.0".to_owned()],
            properties: BTreeMap::from([(
                "log".to_owned(),
                BTreeMap::from([
                    ("code".to_owned(), vec!["question.reported".to_owned()]),
                    ("component".to_owned(), vec!["quiz".to_owned()]),
                    ("operation".to_owned(), vec!["report".to_owned()]),
                ]),
            )]),
            ..IdentifierVocabulary::default()
        })
        .unwrap();
        let decoded =
            decode_registered(Signal::Logs, APP, body.to_string().as_bytes(), &policy).unwrap();
        assert_eq!(decoded.rejected, 4);
        assert_eq!(decoded.records.len(), 2);
        let value: Value = serde_json::from_str(&decoded.records[0].payload).unwrap();
        assert_eq!(value["event_type"], "log");
        assert_eq!(value["severity_number"], 13);
        assert_eq!(value["properties"]["message"], message);
        assert_eq!(value["properties"]["code"], "question.reported");
        let value: Value = serde_json::from_str(&decoded.records[1].payload).unwrap();
        assert!(value["properties"].get("message").is_none());

        // The message is free text, so it cannot be listed in a vocabulary.
        let mut listed = IdentifierVocabulary::default();
        listed.properties.insert(
            "log".to_owned(),
            BTreeMap::from([("message".to_owned(), vec!["anything".to_owned()])]),
        );
        assert_eq!(
            IdentifierPolicy::new(listed).err(),
            Some(IdentifierPolicyError::UnknownIdentifierProperty)
        );
    }

    #[test]
    fn log_with_stack_and_info_fields_is_stored_as_a_log_entry() {
        let stack = "at moveCursor (editor.js:12:8)";
        let entry = |event: &str, category: &str, stack: Option<&str>| {
            let mut attributes = common(category);
            attributes.extend([
                string_attribute("telemetry.property.code", "question.reported"),
                string_attribute("telemetry.property.component", "quiz"),
                string_attribute("telemetry.property.operation", "report"),
                string_attribute("telemetry.property.severity", "warn"),
                string_attribute("telemetry.property.recoverability", "unknown"),
                string_attribute("telemetry.property.info.cursor_position", "120,340"),
                json!({"key": "telemetry.property.info.system_usage", "value": {"doubleValue": 0.42}}),
                json!({"key": "telemetry.property.info.focused", "value": {"boolValue": true}}),
            ]);
            if let Some(stack) = stack {
                attributes.push(string_attribute(OTLP_STACKTRACE_ATTRIBUTE, stack));
            }
            json!({
                "timeUnixNano": TIME,
                "severityNumber": 13,
                "severityText": "WARN",
                "body": {"stringValue": event},
                "attributes": attributes,
            })
        };
        let mut padded_info = entry(LOG_EVENT, "diagnostics", None);
        padded_info["attributes"]
            .as_array_mut()
            .unwrap()
            .push(string_attribute(
                "telemetry.property.info.window",
                " padded ",
            ));
        let mut unknown_field = entry(LOG_EVENT, "diagnostics", None);
        unknown_field["attributes"]
            .as_array_mut()
            .unwrap()
            .push(string_attribute(
                "telemetry.property.cursor_position",
                "1,2",
            ));
        let body = json!({
            "resourceLogs": [log_resource(APP, vec![
                entry(LOG_STACK_EVENT, "extended_support", Some(stack)),
                entry(LOG_EVENT, "diagnostics", None),
                entry(LOG_STACK_EVENT, "extended_support", Some("at f (/home/name/f.js:1)")),
                entry(LOG_EVENT, "diagnostics", Some(stack)),
                padded_info,
                unknown_field,
            ])]
        });
        let policy = IdentifierPolicy::new(IdentifierVocabulary {
            releases: vec!["1.0.0".to_owned()],
            platforms: vec!["linux".to_owned()],
            sdk_versions: vec!["0.1.0".to_owned()],
            properties: BTreeMap::from([(
                "log".to_owned(),
                BTreeMap::from([
                    ("code".to_owned(), vec!["question.reported".to_owned()]),
                    ("component".to_owned(), vec!["quiz".to_owned()]),
                    ("operation".to_owned(), vec!["report".to_owned()]),
                ]),
            )]),
            ..IdentifierVocabulary::default()
        })
        .unwrap();
        let decoded =
            decode_registered(Signal::Logs, APP, body.to_string().as_bytes(), &policy).unwrap();
        assert_eq!(decoded.rejected, 4);
        assert_eq!(decoded.records.len(), 2);
        let value: Value = serde_json::from_str(&decoded.records[0].payload).unwrap();
        assert_eq!(value["event_type"], "log");
        assert_eq!(value["category"], "extended_support");
        assert_eq!(value["properties"]["stacktrace"], stack);
        assert_eq!(value["properties"]["info.cursor_position"], "120,340");
        assert_eq!(value["properties"]["info.system_usage"], 0.42);
        assert_eq!(value["properties"]["info.focused"], true);
        let value: Value = serde_json::from_str(&decoded.records[1].payload).unwrap();
        assert_eq!(value["event_type"], "log");
        assert!(value["properties"].get("stacktrace").is_none());

        // The stack variant has no vocabulary of its own.
        let mut listed = IdentifierVocabulary::default();
        listed
            .properties
            .insert(LOG_STACK_EVENT.to_owned(), BTreeMap::new());
        assert_eq!(
            IdentifierPolicy::new(listed).err(),
            Some(IdentifierPolicyError::UnknownIdentifierProperty)
        );
    }
}
