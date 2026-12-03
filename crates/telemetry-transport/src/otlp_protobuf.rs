//! Binary OTLP conversion of the SDK's already validated canonical JSON shape.

use opentelemetry_proto::tonic::collector::{
    logs::v1::{ExportLogsServiceRequest, ExportLogsServiceResponse},
    metrics::v1::{ExportMetricsServiceRequest, ExportMetricsServiceResponse},
    trace::v1::{ExportTraceServiceRequest, ExportTraceServiceResponse},
};
use prost::Message;
use serde::Deserialize;

use crate::{OtlpRequest, OtlpSignal, TransportError};

pub(crate) const CONTENT_TYPE: &str = "application/x-protobuf";
// Match the bundled server's expanded Protobuf body limit.
pub(crate) const MAX_REQUEST_BYTES: usize = 512 * 1024;

pub(crate) fn encode(request: &OtlpRequest, limit: usize) -> Result<Vec<u8>, TransportError> {
    match request.signal {
        OtlpSignal::Logs => encode_request::<ExportLogsServiceRequest>(&request.body, limit),
        OtlpSignal::Metrics => encode_request::<ExportMetricsServiceRequest>(&request.body, limit),
        OtlpSignal::Traces => encode_request::<ExportTraceServiceRequest>(&request.body, limit),
    }
}

fn encode_request<'a, T: Deserialize<'a> + Message>(
    body: &'a serde_json::Value,
    limit: usize,
) -> Result<Vec<u8>, TransportError> {
    let request = T::deserialize(body)
        .map_err(|_| TransportError::permanent("could not encode OTLP Protobuf request"))?;
    if request.encoded_len() > limit {
        return Err(TransportError::permanent(
            "OTLP batch exceeds encoding budget",
        ));
    }
    Ok(request.encode_to_vec())
}

pub(crate) fn parse_response(
    body: &[u8],
    signal: OtlpSignal,
    submitted: usize,
) -> Result<usize, TransportError> {
    let invalid = || TransportError::permanent("invalid OTLP success response");
    let count = match signal {
        OtlpSignal::Logs => ExportLogsServiceResponse::decode(body)
            .map_err(|_| invalid())?
            .partial_success
            .map_or(0, |partial| partial.rejected_log_records),
        OtlpSignal::Metrics => ExportMetricsServiceResponse::decode(body)
            .map_err(|_| invalid())?
            .partial_success
            .map_or(0, |partial| partial.rejected_data_points),
        OtlpSignal::Traces => ExportTraceServiceResponse::decode(body)
            .map_err(|_| invalid())?
            .partial_success
            .map_or(0, |partial| partial.rejected_spans),
    };
    usize::try_from(count)
        .ok()
        .filter(|count| *count <= submitted)
        .ok_or_else(invalid)
}

#[cfg(test)]
mod tests {
    use opentelemetry_proto::tonic::{
        collector::{
            logs::v1::ExportLogsPartialSuccess, metrics::v1::ExportMetricsPartialSuccess,
            trace::v1::ExportTracePartialSuccess,
        },
        common::v1::any_value,
        metrics::v1::{metric, number_data_point},
    };

    use super::*;

    #[test]
    fn encodes_all_three_golden_sdk_requests_as_official_messages() {
        let wire: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/otlp-sdk-v1.json")).unwrap();
        let encode_fixture = |signal: OtlpSignal| {
            let path = signal.path().to_owned();
            let request = OtlpRequest {
                signal,
                body: wire[&path].clone(),
                path,
                event_ids: Vec::new(),
            };
            let encoded = encode(&request, 8_192).unwrap();
            assert!(encode(&request, encoded.len() - 1).is_err());
            encoded
        };

        let logs = encode_fixture(OtlpSignal::Logs);
        let logs = ExportLogsServiceRequest::decode(logs.as_slice()).unwrap();
        let resource = &logs.resource_logs[0];
        let attributes = &resource.resource.as_ref().unwrap().attributes;
        assert!(attributes
            .iter()
            .any(|attribute| attribute.key == "service.name"
                && attribute.value.as_ref().unwrap().value
                    == Some(any_value::Value::StringValue("example.app".into()))));
        let log = &resource.scope_logs[0].log_records[0];
        assert_eq!(log.severity_number, 17);
        assert!(log
            .attributes
            .iter()
            .any(|attribute| attribute.key == "telemetry.property.message"
                && attribute.value.as_ref().unwrap().value
                    == Some(any_value::Value::StringValue("[redacted]".into()))));
        assert_eq!(log.time_unix_nano, 1_700_000_000_123_000_000);

        let metrics = encode_fixture(OtlpSignal::Metrics);
        let metrics = ExportMetricsServiceRequest::decode(metrics.as_slice()).unwrap();
        let metric = &metrics.resource_metrics[0].scope_metrics[0].metrics[0];
        let Some(metric::Data::Sum(sum)) = &metric.data else {
            panic!("expected signed delta sum");
        };
        assert_eq!(sum.aggregation_temporality, 1);
        assert!(!sum.is_monotonic);
        let point = &sum.data_points[0];
        assert_eq!(point.value, Some(number_data_point::Value::AsDouble(-1.5)));
        assert_eq!(point.start_time_unix_nano, 0);
        assert_eq!(point.attributes.len(), 1);
        assert_eq!(point.attributes[0].key, "telemetry.category");

        let traces = encode_fixture(OtlpSignal::Traces);
        let traces = ExportTraceServiceRequest::decode(traces.as_slice()).unwrap();
        let span = &traces.resource_spans[0].scope_spans[0].spans[0];
        assert_eq!(
            span.trace_id,
            [
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x46, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0x03
            ]
        );
        assert_eq!(span.span_id, span.trace_id[8..]);
        assert_eq!(span.start_time_unix_nano, 1_700_000_000_122_875_000);
        assert_eq!(span.end_time_unix_nano, 1_700_000_000_123_000_000);
        assert!(span.parent_span_id.is_empty());
    }

    #[test]
    fn encodes_span_windows_as_native_protobuf_histograms() {
        let request = OtlpRequest {
            signal: OtlpSignal::Metrics,
            path: "/v1/metrics".to_owned(),
            event_ids: Vec::new(),
            body: serde_json::from_str(include_str!(
                "../../../schemas/fixtures/otlp-window-v1.json"
            ))
            .unwrap(),
        };
        let encoded = encode(&request, 8_192).unwrap();
        let request = ExportMetricsServiceRequest::decode(encoded.as_slice()).unwrap();
        let metrics = &request.resource_metrics[0].scope_metrics[0].metrics;
        let Some(metric::Data::Sum(sum)) = &metrics[0].data else {
            panic!("expected signed delta sum");
        };
        assert_eq!(
            sum.data_points[0].start_time_unix_nano,
            1_700_000_040_000_000_000_u64
        );
        let Some(metric::Data::Histogram(histogram)) = &metrics[1].data else {
            panic!("expected native delta histogram");
        };
        let point = &histogram.data_points[0];
        assert_eq!(histogram.aggregation_temporality, 1);
        assert_eq!(point.count, 2);
        assert_eq!(point.sum, Some(5.125));
        assert_eq!(point.bucket_counts, [1, 1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(
            point.explicit_bounds,
            telemetry_schema::SPAN_HISTOGRAM_BOUNDS_MS
        );
    }

    #[test]
    fn parses_bounded_exact_rejected_counts_for_all_three_signals() {
        for (signal, body) in [
            (
                OtlpSignal::Logs,
                ExportLogsServiceResponse {
                    partial_success: Some(ExportLogsPartialSuccess {
                        rejected_log_records: 1,
                        error_message: String::new(),
                    }),
                }
                .encode_to_vec(),
            ),
            (
                OtlpSignal::Metrics,
                ExportMetricsServiceResponse {
                    partial_success: Some(ExportMetricsPartialSuccess {
                        rejected_data_points: 1,
                        error_message: "server wording".to_owned(),
                    }),
                }
                .encode_to_vec(),
            ),
            (
                OtlpSignal::Traces,
                ExportTraceServiceResponse {
                    partial_success: Some(ExportTracePartialSuccess {
                        rejected_spans: 1,
                        error_message: String::new(),
                    }),
                }
                .encode_to_vec(),
            ),
        ] {
            assert_eq!(parse_response(&[], signal, 3).unwrap(), 0);
            assert_eq!(parse_response(&body, signal, 3).unwrap(), 1);
            assert!(parse_response(&body, signal, 0).is_err());
            assert!(parse_response(&[0x0a, 0xff], signal, 3).is_err());
        }
        let negative = ExportMetricsServiceResponse {
            partial_success: Some(ExportMetricsPartialSuccess {
                rejected_data_points: -1,
                error_message: "collector text".to_owned(),
            }),
        }
        .encode_to_vec();
        let error = parse_response(&negative, OtlpSignal::Metrics, 3).unwrap_err();
        assert_eq!(error.message, "invalid OTLP success response");
        assert!(!error.retryable);
    }
}
