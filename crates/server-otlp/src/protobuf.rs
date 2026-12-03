//! OTLP binary messages from the official OpenTelemetry Protobuf crate.
//!
//! Prost skips future unknown wire fields according to Protobuf semantics.
//! Known optional fields outside the SDK subset must be empty or at their
//! Proto3 default. Unsupported containers and instrument types fail a request;
//! unsupported individual logs, datapoints and spans count as rejections.

use opentelemetry_proto::tonic::{
    collector::{
        logs::v1::{ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse},
        metrics::v1::{
            ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
        },
        trace::v1::{
            ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
        },
    },
    common::v1::{any_value, AnyValue as ProtoAnyValue, InstrumentationScope, KeyValue},
    logs::v1::LogRecord,
    metrics::v1::{
        metric, number_data_point, HistogramDataPoint, Metric as ProtoMetric, NumberDataPoint,
    },
    resource::v1::Resource,
    trace::v1::Span as ProtoSpan,
};
use prost::Message;

use super::{
    normalize_histogram, normalize_log, normalize_point, normalize_span, sdk_histogram_name,
    sdk_metric_name, validate_id, AnyValue, Attribute, DecodeError, Decoded, HistogramPoint,
    IdentifierPolicy, Log, Metadata, Point, Registry, ResourceAttributes, Scope, Signal, Span,
};

/// Bound the generated decoder's intermediate message allocations before
/// applying the shared record and identifier limits to normalized records.
pub const MAX_PROTOBUF_BODY_BYTES: usize = 512 * 1024;

/// Decode binary OTLP with the same vocabulary and privacy rules as SDK JSON.
pub fn decode_protobuf_registered(
    signal: Signal,
    app_id: &str,
    body: &[u8],
    policy: &IdentifierPolicy,
) -> Result<Decoded, DecodeError> {
    if body.len() > MAX_PROTOBUF_BODY_BYTES {
        return Err(DecodeError::TooLarge);
    }
    validate_id(app_id).map_err(|_| DecodeError::InvalidRequest)?;

    let mut result = Decoded::default();
    match signal {
        Signal::Logs => {
            let request: ExportLogsServiceRequest = request(body)?;
            let registry = Registry::default();
            for resource in request.resource_logs {
                let metadata = metadata(app_id, resource.resource, &resource.schema_url)?;
                let allowed = policy.allows_resource(&metadata);
                for scope in resource.scope_logs {
                    check_scope(&metadata, scope.scope, &scope.schema_url)?;
                    result.add(scope.log_records.into_iter(), allowed, |record| {
                        normalize_log(&metadata, &registry, log(record)?, Some(policy))
                    })?;
                }
            }
        }
        Signal::Metrics => {
            let request: ExportMetricsServiceRequest = request(body)?;
            for resource in request.resource_metrics {
                let metadata = metadata(app_id, resource.resource, &resource.schema_url)?;
                let allowed = policy.allows_resource(&metadata);
                for scope in resource.scope_metrics {
                    check_scope(&metadata, scope.scope, &scope.schema_url)?;
                    for instrument in scope.metrics {
                        let ProtoMetric {
                            name,
                            description,
                            unit,
                            metadata: instrument_metadata,
                            data,
                        } = instrument;
                        if !description.is_empty() || !instrument_metadata.is_empty() {
                            return Err(DecodeError::InvalidRequest);
                        }
                        match data {
                            Some(metric::Data::Sum(sum)) if unit.is_empty() => {
                                let name = u8::try_from(sum.aggregation_temporality).ok().and_then(
                                    |temporality| {
                                        sdk_metric_name(
                                            &name,
                                            temporality,
                                            sum.is_monotonic,
                                            Some(policy),
                                        )
                                    },
                                );
                                result.add(sum.data_points.into_iter(), allowed, |record| {
                                    normalize_point(&metadata, name?, point(record)?)
                                })?;
                            }
                            Some(metric::Data::Histogram(histogram)) if unit == "ms" => {
                                let name = u8::try_from(histogram.aggregation_temporality)
                                    .ok()
                                    .and_then(|temporality| {
                                        sdk_histogram_name(&name, temporality, Some(policy))
                                    });
                                result.add(
                                    histogram.data_points.into_iter(),
                                    allowed,
                                    |record| {
                                        normalize_histogram(
                                            &metadata,
                                            name?,
                                            histogram_point(record)?,
                                        )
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
            let request: ExportTraceServiceRequest = request(body)?;
            for resource in request.resource_spans {
                let metadata = metadata(app_id, resource.resource, &resource.schema_url)?;
                let allowed = policy.allows_resource(&metadata);
                for scope in resource.scope_spans {
                    check_scope(&metadata, scope.scope, &scope.schema_url)?;
                    result.add(scope.spans.into_iter(), allowed, |record| {
                        normalize_span(&metadata, span(record)?, Some(policy))
                    })?;
                }
            }
        }
    }
    Ok(result)
}

fn request<T: Message + Default>(body: &[u8]) -> Result<T, DecodeError> {
    T::decode(body).map_err(|_| DecodeError::InvalidRequest)
}

fn metadata(
    app_id: &str,
    resource: Option<Resource>,
    schema_url: &str,
) -> Result<Metadata, DecodeError> {
    let Resource {
        attributes: values,
        dropped_attributes_count,
        entity_refs,
    } = resource.ok_or(DecodeError::InvalidRequest)?;
    if !schema_url.is_empty() || dropped_attributes_count != 0 || !entity_refs.is_empty() {
        return Err(DecodeError::InvalidRequest);
    }
    let attributes = attributes(values).ok_or(DecodeError::InvalidRequest)?;
    Metadata::from_attributes(app_id, ResourceAttributes { attributes })
}

fn check_scope(
    metadata: &Metadata,
    scope: Option<InstrumentationScope>,
    schema_url: &str,
) -> Result<(), DecodeError> {
    let InstrumentationScope {
        name,
        version,
        attributes,
        dropped_attributes_count,
    } = scope.ok_or(DecodeError::InvalidRequest)?;
    if !schema_url.is_empty() || !attributes.is_empty() || dropped_attributes_count != 0 {
        return Err(DecodeError::InvalidRequest);
    }
    metadata.check_scope(&Scope { name, version })
}

fn log(record: LogRecord) -> Option<Log> {
    let LogRecord {
        time_unix_nano,
        observed_time_unix_nano,
        severity_number,
        severity_text,
        body,
        attributes: values,
        dropped_attributes_count,
        flags,
        trace_id,
        span_id,
        event_name,
    } = record;
    if observed_time_unix_nano != 0
        || dropped_attributes_count != 0
        || flags != 0
        || !trace_id.is_empty()
        || !span_id.is_empty()
        || !event_name.is_empty()
    {
        return None;
    }
    Some(Log {
        time_unix_nano: time_unix_nano.to_string(),
        severity_number: u8::try_from(severity_number).ok()?,
        severity_text,
        body: any_value(body?)?,
        attributes: attributes(values)?,
    })
}

fn point(record: NumberDataPoint) -> Option<Point> {
    let NumberDataPoint {
        attributes: values,
        start_time_unix_nano,
        time_unix_nano,
        exemplars,
        flags,
        value,
    } = record;
    if !exemplars.is_empty() || flags != 0 {
        return None;
    }
    let number_data_point::Value::AsDouble(as_double) = value? else {
        return None;
    };
    let has_window = start_time_unix_nano != 0
        || values
            .iter()
            .any(|attribute| attribute.key == "telemetry.sample_count");
    Some(Point {
        start_time_unix_nano: has_window.then(|| start_time_unix_nano.to_string()),
        time_unix_nano: time_unix_nano.to_string(),
        as_double,
        attributes: attributes(values)?,
    })
}

fn histogram_point(record: HistogramDataPoint) -> Option<HistogramPoint> {
    let HistogramDataPoint {
        attributes: values,
        start_time_unix_nano,
        time_unix_nano,
        count,
        sum,
        bucket_counts,
        explicit_bounds,
        exemplars,
        flags,
        min,
        max,
    } = record;
    if !exemplars.is_empty() || flags != 0 || min.is_some() || max.is_some() {
        return None;
    }
    let counts: [u64; 9] = bucket_counts.try_into().ok()?;
    Some(HistogramPoint {
        start_time_unix_nano: start_time_unix_nano.to_string(),
        time_unix_nano: time_unix_nano.to_string(),
        count: count.to_string(),
        sum: sum?,
        explicit_bounds: explicit_bounds.try_into().ok()?,
        bucket_counts: counts.map(|count| count.to_string()),
        attributes: attributes(values)?,
    })
}

fn span(record: ProtoSpan) -> Option<Span> {
    let ProtoSpan {
        trace_id,
        span_id,
        trace_state,
        parent_span_id,
        flags,
        name,
        kind,
        start_time_unix_nano,
        end_time_unix_nano,
        attributes: values,
        dropped_attributes_count,
        events,
        dropped_events_count,
        links,
        dropped_links_count,
        status,
    } = record;
    if trace_id.len() != 16
        || span_id.len() != 8
        || !trace_state.is_empty()
        || !parent_span_id.is_empty()
        || flags != 0
        || dropped_attributes_count != 0
        || !events.is_empty()
        || dropped_events_count != 0
        || !links.is_empty()
        || dropped_links_count != 0
        || status.is_some()
    {
        return None;
    }
    Some(Span {
        trace_id: hex(&trace_id),
        span_id: hex(&span_id),
        name,
        kind: u8::try_from(kind).ok()?,
        start_time_unix_nano: start_time_unix_nano.to_string(),
        end_time_unix_nano: end_time_unix_nano.to_string(),
        attributes: attributes(values)?,
    })
}

fn attributes(values: Vec<KeyValue>) -> Option<Vec<Attribute>> {
    values.into_iter().map(attribute).collect()
}

fn attribute(value: KeyValue) -> Option<Attribute> {
    let KeyValue {
        key,
        value,
        key_strindex,
    } = value;
    if key_strindex != 0 {
        return None;
    }
    Some(Attribute {
        key,
        value: any_value(value?)?,
    })
}

fn any_value(value: ProtoAnyValue) -> Option<AnyValue> {
    use any_value::Value;
    match value.value? {
        Value::StringValue(value) => Some(AnyValue::String(value)),
        Value::BoolValue(value) => Some(AnyValue::Bool(value)),
        Value::IntValue(value) => Some(AnyValue::Int(value.to_string())),
        Value::DoubleValue(value) => Some(AnyValue::Double(value)),
        Value::ArrayValue(_)
        | Value::KvlistValue(_)
        | Value::BytesValue(_)
        | Value::StringValueStrindex(_) => None,
    }
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    output
}

/// Encode a full or partial OTLP Export response in the request's binary format.
pub fn encode_protobuf_response(signal: Signal, rejected: usize) -> Vec<u8> {
    let rejected = i64::try_from(rejected).unwrap_or(i64::MAX);
    let error_message = || "unsupported or invalid records were rejected".to_owned();
    match signal {
        Signal::Logs => ExportLogsServiceResponse {
            partial_success: (rejected != 0).then(|| ExportLogsPartialSuccess {
                rejected_log_records: rejected,
                error_message: error_message(),
            }),
        }
        .encode_to_vec(),
        Signal::Metrics => ExportMetricsServiceResponse {
            partial_success: (rejected != 0).then(|| ExportMetricsPartialSuccess {
                rejected_data_points: rejected,
                error_message: error_message(),
            }),
        }
        .encode_to_vec(),
        Signal::Traces => ExportTraceServiceResponse {
            partial_success: (rejected != 0).then(|| ExportTracePartialSuccess {
                rejected_spans: rejected,
                error_message: error_message(),
            }),
        }
        .encode_to_vec(),
    }
}

/// The code and message fields of google.rpc.Status. Optional details are
/// omitted because failures never echo submitted data.
#[derive(Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

pub fn encode_protobuf_status(code: i32, message: &'static str) -> Vec<u8> {
    RpcStatus {
        code,
        message: message.to_owned(),
    }
    .encode_to_vec()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use opentelemetry_proto::tonic::{
        logs::v1::{ResourceLogs, ScopeLogs},
        metrics::v1::{Gauge, ResourceMetrics, ScopeMetrics, Sum},
        trace::v1::{ResourceSpans, ScopeSpans},
    };
    use serde_json::Value;

    use super::*;
    use crate::{decode_hex, decode_registered, IdentifierVocabulary, MAX_RECORDS};

    const APP: &str = "example.app";
    const TIME: u64 = 1_700_000_000_123_000_000;
    const LOG_ID: &str = "00112233-4455-4677-8899-aabbccddee01";
    const SPAN_EVENT_ID: &str = "00112233-4455-4677-8899-aabbccddee03";
    const TRACE_ID: &str = "00112233445546778899aabbccddee03";
    const SPAN_ID: &str = "8899aabbccddee03";

    fn policy() -> IdentifierPolicy {
        IdentifierPolicy::new(IdentifierVocabulary {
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
        .unwrap()
    }

    fn key_value(key: &str, value: any_value::Value) -> KeyValue {
        KeyValue {
            key: key.to_owned(),
            value: Some(ProtoAnyValue { value: Some(value) }),
            ..KeyValue::default()
        }
    }

    fn string_attribute(key: &str, value: &str) -> KeyValue {
        key_value(key, any_value::Value::StringValue(value.to_owned()))
    }

    fn resource(app_id: &str) -> Option<Resource> {
        Some(Resource {
            attributes: vec![
                string_attribute("service.name", app_id),
                string_attribute("service.version", "1.0.0"),
                string_attribute("telemetry.sdk.name", "telemetry-cargo"),
                string_attribute("telemetry.sdk.language", "rust"),
                string_attribute("telemetry.sdk.version", "0.1.0"),
                string_attribute("telemetry.platform", "linux"),
            ],
            ..Resource::default()
        })
    }

    fn scope() -> Option<InstrumentationScope> {
        Some(InstrumentationScope {
            name: "telemetry-cargo".to_owned(),
            version: "0.1.0".to_owned(),
            ..InstrumentationScope::default()
        })
    }

    fn common(category: &str, event_id: &str) -> Vec<KeyValue> {
        vec![
            string_attribute("telemetry.category", category),
            string_attribute("telemetry.event_id", event_id),
            key_value("telemetry.schema_version", any_value::Value::IntValue(1)),
        ]
    }

    fn log_record(message: &str) -> LogRecord {
        let mut attributes = common("diagnostics", LOG_ID);
        attributes.extend([
            string_attribute("telemetry.property.code", "import.failed"),
            string_attribute("telemetry.property.message", message),
        ]);
        LogRecord {
            time_unix_nano: TIME,
            severity_number: 17,
            severity_text: "ERROR".to_owned(),
            body: Some(ProtoAnyValue {
                value: Some(any_value::Value::StringValue("error".to_owned())),
            }),
            attributes,
            ..LogRecord::default()
        }
    }

    fn logs(app_id: &str, log_records: Vec<LogRecord>) -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: resource(app_id),
                scope_logs: vec![ScopeLogs {
                    scope: scope(),
                    log_records,
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            }],
        }
    }

    fn data_point() -> NumberDataPoint {
        NumberDataPoint {
            time_unix_nano: TIME,
            attributes: vec![string_attribute("telemetry.category", "usage_aggregate")],
            value: Some(number_data_point::Value::AsDouble(-1.5)),
            ..NumberDataPoint::default()
        }
    }

    fn metrics(data: metric::Data) -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: resource(APP),
                scope_metrics: vec![ScopeMetrics {
                    scope: scope(),
                    metrics: vec![ProtoMetric {
                        name: "telemetry.documents.imported".to_owned(),
                        data: Some(data),
                        ..ProtoMetric::default()
                    }],
                    ..ScopeMetrics::default()
                }],
                ..ResourceMetrics::default()
            }],
        }
    }

    fn span_record() -> ProtoSpan {
        ProtoSpan {
            trace_id: decode_hex::<16>(TRACE_ID).unwrap().to_vec(),
            span_id: decode_hex::<8>(SPAN_ID).unwrap().to_vec(),
            name: "document.ocr".to_owned(),
            kind: 1,
            start_time_unix_nano: TIME - 125_000,
            end_time_unix_nano: TIME,
            attributes: common("performance", SPAN_EVENT_ID),
            ..ProtoSpan::default()
        }
    }

    fn traces(spans: Vec<ProtoSpan>) -> ExportTraceServiceRequest {
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: resource(APP),
                scope_spans: vec![ScopeSpans {
                    scope: scope(),
                    spans,
                    ..ScopeSpans::default()
                }],
                ..ResourceSpans::default()
            }],
        }
    }

    fn assert_sdk_json_parity(signal: Signal, path: &str, binary: &[u8]) -> Decoded {
        let json: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/otlp-sdk-v1.json")).unwrap();
        let policy = policy();
        let json =
            decode_registered(signal, APP, json[path].to_string().as_bytes(), &policy).unwrap();
        let binary = decode_protobuf_registered(signal, APP, binary, &policy).unwrap();
        assert_eq!(json.records.len(), 1);
        assert_eq!(binary.records.len(), 1);
        assert_eq!(binary.records[0].payload, json.records[0].payload);
        assert_eq!(binary.records[0].delivery_key, json.records[0].delivery_key);
        binary
    }

    #[test]
    fn protobuf_logs_preserve_redaction_and_tolerate_unknown_wire_fields() {
        let mut body = logs(
            APP,
            vec![log_record("[redacted]"), log_record("unredacted")],
        )
        .encode_to_vec();
        // An unknown top-level field is ignored by the official Proto3 parser.
        body.extend([0x48, 0x01]);
        let result = assert_sdk_json_parity(Signal::Logs, "/v1/logs", &body);
        assert_eq!(result.rejected, 1);
        let response = encode_protobuf_response(Signal::Logs, result.rejected);
        assert_eq!(
            ExportLogsServiceResponse::decode(response.as_slice())
                .unwrap()
                .partial_success
                .unwrap()
                .rejected_log_records,
            result.rejected as i64
        );
    }

    #[test]
    fn protobuf_preserves_only_an_authorized_error_context_pair() {
        let report = |key, value| {
            let mut attributes = common("diagnostics", LOG_ID);
            attributes.extend([
                string_attribute("telemetry.property.code", "import.failed"),
                string_attribute("telemetry.property.component", "documents"),
                string_attribute("telemetry.property.operation", "import"),
                string_attribute("telemetry.property.severity", "critical"),
                string_attribute("telemetry.property.recoverability", "recoverable"),
                string_attribute("telemetry.property.context_key", key),
                string_attribute("telemetry.property.context_value", value),
            ]);
            LogRecord {
                severity_number: 21,
                severity_text: "CRITICAL".to_owned(),
                attributes,
                ..log_record("[redacted]")
            }
        };
        let request = logs(
            APP,
            vec![report("media", "pdf"), report("media", "offline")],
        )
        .encode_to_vec();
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
            error_context: BTreeMap::from([
                ("media".to_owned(), vec!["pdf".to_owned()]),
                ("transport".to_owned(), vec!["offline".to_owned()]),
            ]),
            ..IdentifierVocabulary::default()
        })
        .unwrap();
        let decoded = decode_protobuf_registered(Signal::Logs, APP, &request, &policy).unwrap();
        assert_eq!(decoded.rejected, 1);
        assert_eq!(decoded.records.len(), 1);
        let document: Value = serde_json::from_str(&decoded.records[0].payload).unwrap();
        assert_eq!(document["properties"]["context_key"], "media");
        assert_eq!(document["properties"]["context_value"], "pdf");
    }

    #[test]
    fn protobuf_marks_warning_reports_as_diagnostics() {
        let mut attributes = common("diagnostics", LOG_ID);
        attributes.extend([
            string_attribute("telemetry.property.code", "import.failed"),
            string_attribute("telemetry.property.component", "documents"),
            string_attribute("telemetry.property.operation", "import"),
            string_attribute("telemetry.property.severity", "warn"),
            string_attribute("telemetry.property.recoverability", "recoverable"),
        ]);
        let record = LogRecord {
            severity_number: 13,
            severity_text: "WARN".to_owned(),
            attributes,
            ..log_record("[redacted]")
        };
        let request = logs(APP, vec![record]).encode_to_vec();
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
        let decoded = decode_protobuf_registered(Signal::Logs, APP, &request, &policy).unwrap();
        assert_eq!(decoded.rejected, 0);
        let document: Value = serde_json::from_str(&decoded.records[0].payload).unwrap();
        assert_eq!(document["event_type"], "diagnostic");
        assert_eq!(document["severity_number"], 13);
        assert_eq!(document["properties"]["severity"], "warn");
    }

    #[test]
    fn protobuf_applies_the_same_grouping_vocabulary() {
        let mut attributes = common("diagnostics", LOG_ID);
        attributes.extend([
            string_attribute("telemetry.property.code", "import.failed"),
            string_attribute("telemetry.property.component", "documents"),
            string_attribute("telemetry.property.operation", "import"),
            string_attribute("telemetry.property.severity", "critical"),
            string_attribute("telemetry.property.recoverability", "recoverable"),
            string_attribute("telemetry.property.grouping_key", "temporary-io"),
        ]);
        let record = LogRecord {
            severity_number: 21,
            severity_text: "CRITICAL".to_owned(),
            attributes,
            ..log_record("[redacted]")
        };
        let request = logs(APP, vec![record]).encode_to_vec();
        let policy = |group| {
            IdentifierPolicy::new(IdentifierVocabulary {
                releases: vec!["1.0.0".to_owned()],
                platforms: vec!["linux".to_owned()],
                sdk_versions: vec!["0.1.0".to_owned()],
                properties: BTreeMap::from([(
                    "error".to_owned(),
                    BTreeMap::from([
                        ("code".to_owned(), vec!["import.failed".to_owned()]),
                        ("component".to_owned(), vec!["documents".to_owned()]),
                        ("operation".to_owned(), vec!["import".to_owned()]),
                        ("grouping_key".to_owned(), vec![String::from(group)]),
                    ]),
                )]),
                ..IdentifierVocabulary::default()
            })
            .unwrap()
        };
        let rejected =
            decode_protobuf_registered(Signal::Logs, APP, &request, &policy("different-io"))
                .unwrap();
        assert_eq!(rejected.rejected, 1);
        assert!(rejected.records.is_empty());
        let accepted =
            decode_protobuf_registered(Signal::Logs, APP, &request, &policy("temporary-io"))
                .unwrap();
        assert_eq!(accepted.rejected, 0);
        assert_eq!(accepted.records.len(), 1);
        let payload: Value = serde_json::from_str(&accepted.records[0].payload).unwrap();
        assert_eq!(payload["properties"]["grouping_key"], "temporary-io");
    }

    #[test]
    fn protobuf_metrics_preserve_signed_delta_and_reject_known_unsupported_values() {
        let mut unsupported = data_point();
        unsupported.start_time_unix_nano = TIME - 1;
        let body = metrics(metric::Data::Sum(Sum {
            data_points: vec![data_point(), unsupported],
            aggregation_temporality: 1,
            is_monotonic: false,
        }))
        .encode_to_vec();
        let result = assert_sdk_json_parity(Signal::Metrics, "/v1/metrics", &body);
        assert_eq!(result.rejected, 1);
        let response = encode_protobuf_response(Signal::Metrics, result.rejected);
        assert_eq!(
            ExportMetricsServiceResponse::decode(response.as_slice())
                .unwrap()
                .partial_success
                .unwrap()
                .rejected_data_points,
            result.rejected as i64
        );
        let body = metrics(metric::Data::Gauge(Gauge {
            data_points: vec![data_point()],
        }))
        .encode_to_vec();
        assert_eq!(
            decode_protobuf_registered(Signal::Metrics, APP, &body, &policy()).unwrap_err(),
            DecodeError::InvalidRequest
        );
    }

    #[test]
    fn protobuf_metric_delivery_id_is_used_only_for_deduplication() {
        let mut with_id = data_point();
        let id = string_attribute("telemetry.delivery_id", LOG_ID);
        with_id.attributes.push(id.clone());
        let mut duplicate_attribute = with_id.clone();
        duplicate_attribute.attributes.push(id);
        let mut malformed = data_point();
        malformed
            .attributes
            .push(string_attribute("telemetry.delivery_id", "not-a-uuid"));
        let body = metrics(metric::Data::Sum(Sum {
            data_points: vec![
                data_point(),
                with_id.clone(),
                with_id,
                duplicate_attribute,
                malformed,
            ],
            aggregation_temporality: 1,
            is_monotonic: false,
        }))
        .encode_to_vec();
        let decoded = decode_protobuf_registered(Signal::Metrics, APP, &body, &policy()).unwrap();
        assert_eq!(decoded.rejected, 2);
        assert_eq!(decoded.records.len(), 3);
        assert!(decoded.records[0].delivery_key.is_none());
        let id: uuid::Uuid = LOG_ID.parse().unwrap();
        for record in &decoded.records[1..] {
            assert_eq!(
                record.delivery_key.as_deref(),
                Some(id.as_bytes().as_slice())
            );
            assert_eq!(record.payload, decoded.records[0].payload);
            assert!(!record.payload.contains(LOG_ID));
        }
    }

    #[test]
    fn decodes_native_protobuf_counter_and_histogram_windows() {
        const START: u64 = 1_700_000_040_000_000_000;
        const END: u64 = 1_700_000_100_000_000_000;
        let mut counter = data_point();
        counter.start_time_unix_nano = START;
        counter.time_unix_nano = END;
        counter.attributes.push(key_value(
            "telemetry.sample_count",
            any_value::Value::IntValue(2),
        ));
        let mut request = metrics(metric::Data::Sum(Sum {
            data_points: vec![counter],
            aggregation_temporality: 1,
            is_monotonic: false,
        }));

        let histogram = HistogramDataPoint {
            attributes: vec![string_attribute("telemetry.category", "performance")],
            start_time_unix_nano: START,
            time_unix_nano: END,
            count: 2,
            sum: Some(5.125),
            explicit_bounds: telemetry_schema::SPAN_HISTOGRAM_BOUNDS_MS.to_vec(),
            bucket_counts: vec![1, 1, 0, 0, 0, 0, 0, 0, 0],
            ..HistogramDataPoint::default()
        };
        request.resource_metrics[0].scope_metrics[0]
            .metrics
            .push(ProtoMetric {
                name: "telemetry.span.document.ocr".to_owned(),
                unit: "ms".to_owned(),
                data: Some(metric::Data::Histogram(
                    opentelemetry_proto::tonic::metrics::v1::Histogram {
                        aggregation_temporality: 1,
                        data_points: vec![histogram],
                    },
                )),
                ..ProtoMetric::default()
            });
        let binary = request.encode_to_vec();
        let decoded = decode_protobuf_registered(Signal::Metrics, APP, &binary, &policy()).unwrap();
        assert_eq!(decoded.rejected, 0);
        assert_eq!(decoded.records.len(), 2);

        let json = include_bytes!("../../../schemas/fixtures/otlp-window-v1.json");
        let json = decode_registered(Signal::Metrics, APP, json, &policy()).unwrap();
        for (protobuf, json) in decoded.records.iter().zip(json.records) {
            assert_eq!(protobuf.payload, json.payload);
        }
    }

    #[test]
    fn protobuf_traces_preserve_timing_and_reject_parent_context() {
        let mut unsupported = span_record();
        unsupported.parent_span_id = vec![1; 8];
        let body = traces(vec![span_record(), unsupported]).encode_to_vec();
        let result = assert_sdk_json_parity(Signal::Traces, "/v1/traces", &body);
        assert_eq!(result.rejected, 1);
        let response = encode_protobuf_response(Signal::Traces, result.rejected);
        assert_eq!(
            ExportTraceServiceResponse::decode(response.as_slice())
                .unwrap()
                .partial_success
                .unwrap()
                .rejected_spans,
            result.rejected as i64
        );
    }

    #[test]
    fn protobuf_enforces_app_vocabulary_and_request_limits() {
        let other_app = logs("other.app", vec![log_record("[redacted]")]).encode_to_vec();
        assert_eq!(
            decode_protobuf_registered(Signal::Logs, APP, &other_app, &policy()).unwrap_err(),
            DecodeError::AppMismatch
        );
        let mut unregistered = log_record("[redacted]");
        let code = unregistered
            .attributes
            .iter_mut()
            .find(|attribute| attribute.key == "telemetry.property.code")
            .unwrap();
        *code = string_attribute("telemetry.property.code", "other.code");
        let body = logs(APP, vec![unregistered]).encode_to_vec();
        let denied = decode_protobuf_registered(Signal::Logs, APP, &body, &policy()).unwrap();
        assert!(denied.records.is_empty());
        assert_eq!(denied.rejected, 1);
        let oversized = vec![0; MAX_PROTOBUF_BODY_BYTES + 1];
        assert_eq!(
            decode_protobuf_registered(Signal::Logs, APP, &oversized, &policy()).unwrap_err(),
            DecodeError::TooLarge
        );
        let body = logs(APP, vec![LogRecord::default(); MAX_RECORDS + 1]).encode_to_vec();
        assert_eq!(
            decode_protobuf_registered(Signal::Logs, APP, &body, &policy()).unwrap_err(),
            DecodeError::TooManyRecords
        );
    }

    #[test]
    fn protobuf_full_success_and_error_use_standard_message_layouts() {
        for signal in [Signal::Logs, Signal::Metrics, Signal::Traces] {
            let response = encode_protobuf_response(signal, 0);
            assert!(response.is_empty());
        }
        let status = encode_protobuf_status(3, "invalid request");
        let status = RpcStatus::decode(status.as_slice()).unwrap();
        assert_eq!(status.code, 3);
        assert_eq!(status.message, "invalid request");
    }
}
