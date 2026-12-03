//! Version-one consented metric window contract.

use super::{validate_id, Event, SchemaError};

pub const METRIC_WINDOW_MS: u64 = 60_000;
pub const SPAN_HISTOGRAM_BOUNDS_MS: [f64; 8] =
    [1.0, 5.0, 10.0, 50.0, 100.0, 500.0, 1_000.0, 5_000.0];
pub const SPAN_BUCKET_FIELDS: [&str; 9] = [
    "bucket_0", "bucket_1", "bucket_2", "bucket_3", "bucket_4", "bucket_5", "bucket_6", "bucket_7",
    "bucket_8",
];

pub const COUNTER_WINDOW_EVENT: &str = "metric.counter_window";
pub const SPAN_WINDOW_EVENT: &str = "metric.span_window";

/// Wire windows have explicit 60-second UTC boundaries and a positive sample
/// count. The count must also fit the OTLP signed int64 AnyValue representation.
pub fn valid_metric_window(start_ms: u64, end_ms: u64, count: u64) -> bool {
    start_ms.is_multiple_of(METRIC_WINDOW_MS)
        && end_ms.checked_sub(start_ms) == Some(METRIC_WINDOW_MS)
        && end_ms.checked_mul(1_000_000).is_some()
        && (1..=i64::MAX as u64).contains(&count)
}

pub fn valid_span_histogram(count: u64, sum_ms: f64, buckets: &[u64; 9]) -> bool {
    sum_ms >= 0.0
        && sum_ms.is_finite()
        && buckets
            .iter()
            .try_fold(0u64, |total, bucket| total.checked_add(*bucket))
            == Some(count)
}

pub struct WindowMetric<'a> {
    pub name: &'a str,
    pub start_ms: u64,
    pub end_ms: u64,
    pub count: u64,
    pub sum: f64,
    pub buckets: Option<[u64; 9]>,
}

impl<'a> WindowMetric<'a> {
    /// Converts the fixed scalar event fields to the logical metric window.
    pub fn from_event(event: &'a Event) -> Result<Self, SchemaError> {
        const INVALID: SchemaError = SchemaError("invalid metric window properties");
        let props = &event.properties;
        let name = props
            .get("name")
            .and_then(|value| value.as_str())
            .ok_or(INVALID)?;
        let start_ms = props
            .get("start_ms")
            .and_then(|value| value.as_u64())
            .ok_or(INVALID)?;
        let end_ms = props
            .get("end_ms")
            .and_then(|value| value.as_u64())
            .ok_or(INVALID)?;
        let count = props
            .get("count")
            .and_then(|value| value.as_u64())
            .ok_or(INVALID)?;
        let sum = props
            .get("sum")
            .and_then(|value| value.as_f64())
            .ok_or(INVALID)?;
        if !valid_metric_window(start_ms, end_ms, count)
            || end_ms != event.occurred_at
            || validate_id(name).is_err()
            || !sum.is_finite()
        {
            return Err(INVALID);
        }
        let buckets = match event.event_name.as_str() {
            COUNTER_WINDOW_EVENT if props.len() == 5 => None,
            SPAN_WINDOW_EVENT if props.len() == 14 => {
                let mut buckets = [0; 9];
                for (field, bucket) in SPAN_BUCKET_FIELDS.iter().zip(&mut buckets) {
                    *bucket = props
                        .get(*field)
                        .and_then(|value| value.as_u64())
                        .ok_or(INVALID)?;
                }
                if !valid_span_histogram(count, sum, &buckets) {
                    return Err(INVALID);
                }
                Some(buckets)
            }
            _ => return Err(INVALID),
        };
        Ok(Self {
            name,
            start_ms,
            end_ms,
            count,
            sum,
            buckets,
        })
    }
}
