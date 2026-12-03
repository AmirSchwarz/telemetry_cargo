use std::time::Instant;

use telemetry_schema::{
    now_unix_ms, COUNTER_WINDOW_EVENT, METRIC_WINDOW_MS, SPAN_BUCKET_FIELDS, SPAN_WINDOW_EVENT,
};

use super::{json, props, Aggregates, Error, Properties};

pub(super) struct MetricWindows {
    origin: Instant,
    wall_origin_ms: u64,
    start_ms: u64,
    pub(super) aggregates: Aggregates,
}

impl MetricWindows {
    pub(super) fn new() -> Self {
        Self::at(Instant::now(), now_unix_ms())
    }

    pub(super) fn at(origin: Instant, wall_origin_ms: u64) -> Self {
        Self {
            origin,
            wall_origin_ms,
            start_ms: wall_origin_ms - wall_origin_ms % METRIC_WINDOW_MS,
            aggregates: Aggregates::default(),
        }
    }

    pub(super) fn advance(
        &mut self,
        now: Instant,
        mut enqueue: impl FnMut(&str, Properties, u64) -> Result<(), Error>,
    ) -> Result<(), Error> {
        // Anchor to UTC once. Later wall-clock adjustments cannot reopen sealed
        // windows or produce negative durations within this SDK instance.
        let elapsed_ms = u64::try_from(now.saturating_duration_since(self.origin).as_millis())
            .unwrap_or(u64::MAX);
        let wall_ms = self.wall_origin_ms.saturating_add(elapsed_ms);
        let current_start = wall_ms - wall_ms % METRIC_WINDOW_MS;
        if current_start <= self.start_ms {
            return Ok(());
        }
        let end_ms = self.start_ms + METRIC_WINDOW_MS;

        // Remove an aggregate only after its queue write succeeded. If an
        // enqueue fails, previously accepted aggregates will not be replayed.
        while let Some((name, aggregate)) = self.aggregates.counters.first_key_value() {
            enqueue(
                COUNTER_WINDOW_EVENT,
                window_properties(name, self.start_ms, end_ms, aggregate.count, aggregate.sum),
                end_ms,
            )?;
            self.aggregates.counters.pop_first();
        }
        while let Some((name, aggregate)) = self.aggregates.spans.first_key_value() {
            let mut properties = window_properties(
                name,
                self.start_ms,
                end_ms,
                aggregate.count,
                aggregate.sum_ms,
            );
            for (field, count) in SPAN_BUCKET_FIELDS.iter().zip(aggregate.buckets) {
                properties.insert((*field).to_owned(), json!(count));
            }
            enqueue(SPAN_WINDOW_EVENT, properties, end_ms)?;
            self.aggregates.spans.pop_first();
        }
        self.start_ms = current_start;
        Ok(())
    }
}

fn window_properties(name: &str, start_ms: u64, end_ms: u64, count: u64, sum: f64) -> Properties {
    props([
        ("name", json!(name)),
        ("start_ms", json!(start_ms)),
        ("end_ms", json!(end_ms)),
        ("count", json!(count)),
        ("sum", json!(sum)),
    ])
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::CounterAggregate;

    #[test]
    fn closing_a_window_retries_only_rows_that_did_not_enqueue() {
        let start = 1_700_000_040_000_u64;
        let origin = Instant::now();
        let mut windows = MetricWindows::at(origin, start);
        for name in ["first", "second"] {
            windows
                .aggregates
                .counters
                .insert(name.to_owned(), CounterAggregate { count: 1, sum: 3.0 });
        }
        let closure = origin + Duration::from_secs(60);
        let mut accepted = Vec::new();
        let interrupted = windows.advance(closure, |_, properties, end| {
            assert_eq!(end, start + METRIC_WINDOW_MS);
            if properties["name"] == "second" {
                return Err(Error::Queue);
            }
            accepted.push(properties["name"].clone());
            Ok(())
        });
        assert_eq!(interrupted, Err(Error::Queue));
        assert_eq!(windows.start_ms, start);
        windows
            .advance(closure, |_, properties, _| {
                accepted.push(properties["name"].clone());
                Ok(())
            })
            .unwrap();
        assert_eq!(accepted, [json!("first"), json!("second")]);
        assert_eq!(windows.start_ms, start + METRIC_WINDOW_MS);
    }
}
