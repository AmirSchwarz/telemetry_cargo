use super::{optional_column, ArchiveRow, SealError};
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, DataType, DoubleType, Int32Type, Int64Type,
};
use parquet::file::writer::SerializedRowGroupWriter;
use serde_json::Value;
use std::fs::File;

const MAX_IDENTIFIER_BYTES: usize = 96;
const MAX_HISTOGRAM_BUCKETS: usize = 256;

pub(super) const COLUMNS: &str = "
  OPTIONAL BINARY metric_name (UTF8);
  OPTIONAL DOUBLE metric_amount;
  OPTIONAL BINARY metric_aggregation_temporality (UTF8);
  OPTIONAL BOOLEAN metric_is_monotonic;
  OPTIONAL BINARY metric_unit (UTF8);
  OPTIONAL INT64 metric_sample_count (INTEGER(64,false));
  OPTIONAL INT64 metric_window_start_unix_nano (INTEGER(64,false));
  OPTIONAL INT64 metric_window_end_unix_nano (INTEGER(64,false));
  OPTIONAL DOUBLE metric_sum_ms;
  OPTIONAL GROUP metric_explicit_bounds_ms (LIST) {
    REPEATED GROUP list {
      REQUIRED DOUBLE element;
    }
  }
  OPTIONAL GROUP metric_bucket_counts (LIST) {
    REPEATED GROUP list {
      REQUIRED INT64 element (INTEGER(64,false));
    }
  }
  OPTIONAL BINARY span_name (UTF8);
  OPTIONAL BINARY span_trace_id (UTF8);
  OPTIONAL BINARY span_id (UTF8);
  OPTIONAL INT64 span_start_time_unix_nano (INTEGER(64,false));
  OPTIONAL INT64 span_end_time_unix_nano (INTEGER(64,false));
  OPTIONAL INT64 span_duration_nano (INTEGER(64,false));
  OPTIONAL INT32 span_kind (INTEGER(8,false));
";

#[derive(Default)]
pub(super) struct Projection {
    metric: Option<Box<Metric>>,
    span: Option<Box<Span>>,
}

struct Metric {
    name: Option<ByteArray>,
    amount: Option<f64>,
    aggregation_temporality: Option<ByteArray>,
    is_monotonic: Option<bool>,
    unit: Option<ByteArray>,
    sample_count: Option<u64>,
    window_start: Option<u64>,
    window_end: Option<u64>,
    sum_ms: Option<f64>,
    histogram: Option<Histogram>,
}

struct Histogram {
    bounds: Vec<f64>,
    /// Parquet physically stores unsigned 64-bit values as INT64 bit patterns.
    counts: Vec<i64>,
}

struct Span {
    name: Option<ByteArray>,
    trace_id: Option<ByteArray>,
    id: Option<ByteArray>,
    start: Option<u64>,
    end: Option<u64>,
    duration: Option<u64>,
    kind: Option<u8>,
}

impl Projection {
    pub(super) fn from_normalized(
        signal: &str,
        metric: Option<Value>,
        span: Option<Value>,
    ) -> Self {
        let metric = metric.filter(Value::is_object);
        let span = span.filter(Value::is_object);
        match (signal, metric, span) {
            ("metrics", Some(value), _) => Self {
                metric: Some(Box::new(Metric {
                    name: bounded_text(&value["name"]),
                    amount: value["amount"].as_f64(),
                    aggregation_temporality: bounded_text(&value["aggregation_temporality"]),
                    is_monotonic: value["is_monotonic"].as_bool(),
                    unit: bounded_text(&value["unit"]),
                    sample_count: value["sample_count"].as_u64(),
                    window_start: value["window_start_unix_nano"].as_u64(),
                    window_end: value["window_end_unix_nano"].as_u64(),
                    sum_ms: value["sum_ms"].as_f64(),
                    histogram: histogram(&value),
                })),
                span: None,
            },
            ("traces", _, Some(value)) => {
                let start = value["start_time_unix_nano"].as_u64();
                let end = value["end_time_unix_nano"].as_u64();
                Self {
                    metric: None,
                    span: Some(Box::new(Span {
                        name: bounded_text(&value["name"]),
                        trace_id: bounded_text(&value["trace_id"]),
                        id: bounded_text(&value["span_id"]),
                        start,
                        end,
                        duration: start
                            .zip(end)
                            .and_then(|(start, end)| end.checked_sub(start)),
                        kind: value["kind"]
                            .as_u64()
                            .and_then(|kind| u8::try_from(kind).ok()),
                    })),
                }
            }
            _ => Self::default(),
        }
    }

    fn metric<T>(&self, field: impl FnOnce(&Metric) -> Option<T>) -> Option<T> {
        self.metric.as_deref().and_then(field)
    }

    fn span<T>(&self, field: impl FnOnce(&Span) -> Option<T>) -> Option<T> {
        self.span.as_deref().and_then(field)
    }

    fn histogram(&self) -> Option<&Histogram> {
        self.metric.as_deref()?.histogram.as_ref()
    }
}

fn bounded_text(value: &Value) -> Option<ByteArray> {
    let value = value.as_str()?;
    (!value.is_empty() && value.len() <= MAX_IDENTIFIER_BYTES).then(|| ByteArray::from(value))
}

fn histogram(value: &Value) -> Option<Histogram> {
    let bounds = value["explicit_bounds_ms"].as_array()?;
    let counts = value["bucket_counts"].as_array()?;
    if counts.len() > MAX_HISTOGRAM_BUCKETS || counts.len() != bounds.len() + 1 {
        return None;
    }
    let bounds = bounds
        .iter()
        .map(Value::as_f64)
        .collect::<Option<Vec<_>>>()?;
    if !bounds.windows(2).all(|pair| pair[0] < pair[1]) {
        return None;
    }
    let counts = counts
        .iter()
        .map(|value| value.as_u64().map(|count| count as i64))
        .collect::<Option<Vec<_>>>()?;
    Some(Histogram { bounds, counts })
}

pub(super) fn write_columns(
    group: &mut SerializedRowGroupWriter<'_, File>,
    rows: &[ArchiveRow],
) -> Result<(), SealError> {
    optional_column::<ByteArrayType>(group, rows, |row| row.signal.metric(|m| m.name.clone()))?;
    optional_column::<DoubleType>(group, rows, |row| row.signal.metric(|m| m.amount))?;
    optional_column::<ByteArrayType>(group, rows, |row| {
        row.signal.metric(|m| m.aggregation_temporality.clone())
    })?;
    optional_column::<BoolType>(group, rows, |row| row.signal.metric(|m| m.is_monotonic))?;
    optional_column::<ByteArrayType>(group, rows, |row| row.signal.metric(|m| m.unit.clone()))?;
    optional_column::<Int64Type>(group, rows, |row| {
        row.signal
            .metric(|m| m.sample_count)
            .map(|value| value as i64)
    })?;
    optional_column::<Int64Type>(group, rows, |row| {
        row.signal
            .metric(|m| m.window_start)
            .map(|value| value as i64)
    })?;
    optional_column::<Int64Type>(group, rows, |row| {
        row.signal
            .metric(|m| m.window_end)
            .map(|value| value as i64)
    })?;
    optional_column::<DoubleType>(group, rows, |row| row.signal.metric(|m| m.sum_ms))?;
    list_column::<DoubleType>(group, rows, |row| {
        row.signal
            .histogram()
            .map(|histogram| histogram.bounds.as_slice())
    })?;
    list_column::<Int64Type>(group, rows, |row| {
        row.signal
            .histogram()
            .map(|histogram| histogram.counts.as_slice())
    })?;
    optional_column::<ByteArrayType>(group, rows, |row| row.signal.span(|span| span.name.clone()))?;
    optional_column::<ByteArrayType>(group, rows, |row| {
        row.signal.span(|span| span.trace_id.clone())
    })?;
    optional_column::<ByteArrayType>(group, rows, |row| row.signal.span(|span| span.id.clone()))?;
    optional_column::<Int64Type>(group, rows, |row| {
        row.signal.span(|span| span.start).map(|value| value as i64)
    })?;
    optional_column::<Int64Type>(group, rows, |row| {
        row.signal.span(|span| span.end).map(|value| value as i64)
    })?;
    optional_column::<Int64Type>(group, rows, |row| {
        row.signal
            .span(|span| span.duration)
            .map(|value| value as i64)
    })?;
    optional_column::<Int32Type>(group, rows, |row| {
        row.signal.span(|span| span.kind).map(i32::from)
    })?;
    Ok(())
}

fn list_column<T: DataType>(
    group: &mut SerializedRowGroupWriter<'_, File>,
    rows: &[ArchiveRow],
    field: impl Fn(&ArchiveRow) -> Option<&[T::T]>,
) -> Result<(), SealError> {
    let mut values = Vec::new();
    let mut definitions = Vec::with_capacity(rows.len());
    let mut repetitions = Vec::with_capacity(rows.len());
    for row in rows {
        match field(row) {
            None => {
                definitions.push(0);
                repetitions.push(0);
            }
            Some([]) => {
                definitions.push(1);
                repetitions.push(0);
            }
            Some(elements) => {
                for (index, element) in elements.iter().enumerate() {
                    definitions.push(2);
                    repetitions.push(i16::from(index != 0));
                    values.push(element.clone());
                }
            }
        }
    }
    let mut column = group.next_column()?.ok_or(SealError::InconsistentState)?;
    column
        .typed::<T>()
        .write_batch(&values, Some(&definitions), Some(&repetitions))?;
    column.close()?;
    Ok(())
}
