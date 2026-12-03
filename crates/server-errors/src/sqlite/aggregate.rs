use super::{
    outbox, validate_id, DomainError, ErrorDimensions, Fingerprint, NotificationRule, Observation,
    Severity, StoreError,
};
use rusqlite::{params, Transaction};

const MIN_WINDOW_MS: u64 = 1_000;
const MAX_WINDOW_MS: u64 = 24 * 60 * 60 * 1_000;
const MAX_MINIMUM_SAMPLES: u32 = 1_000_000;
const MAX_COHORT_SAMPLES: u64 = 1_000_000_000;
const BASIS_POINTS: u16 = 10_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActionOutcome {
    Success,
    Failure,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ActionObservation<'a> {
    pub action: &'a str,
    pub platform: &'a str,
    pub release: &'a str,
    pub result: ActionOutcome,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpanObservation<'a> {
    pub name: &'a str,
    pub duration_nanos: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WindowPolicy {
    duration_ms: u64,
    min_samples: u32,
}

impl WindowPolicy {
    fn new(duration_ms: u64, min_samples: u32) -> Result<Self, StoreError> {
        if !(MIN_WINDOW_MS..=MAX_WINDOW_MS).contains(&duration_ms)
            || !(1..=MAX_MINIMUM_SAMPLES).contains(&min_samples)
        {
            return Err(StoreError::InvalidAggregatePolicy);
        }
        Ok(Self {
            duration_ms,
            min_samples,
        })
    }
}

/// A failure-rate threshold for one action in an app. Only successes and
/// failures contribute to the denominator. Threshold rates use basis points.
#[derive(Clone, Debug)]
pub struct FailureRatePolicy {
    action: String,
    window: WindowPolicy,
    failure_bps: u16,
}

impl FailureRatePolicy {
    pub fn new(
        action: &str,
        window_ms: u64,
        min_samples: u32,
        failure_bps: u16,
    ) -> Result<Self, StoreError> {
        validate_id(action).map_err(|_| StoreError::InvalidAggregatePolicy)?;
        validate_basis_points(failure_bps)?;
        Ok(Self {
            action: action.to_owned(),
            window: WindowPolicy::new(window_ms, min_samples)?,
            failure_bps,
        })
    }
}

/// Compare independent denominators for two named releases, keeping app,
/// platform, action and received-time window fixed. The threshold is an
/// absolute failure-rate increase in basis points.
#[derive(Clone, Debug)]
pub struct ReleaseRegressionPolicy {
    action: String,
    platform: String,
    baseline: String,
    current: String,
    window: WindowPolicy,
    increase_bps: u16,
}

impl ReleaseRegressionPolicy {
    pub fn new(
        action: &str,
        platform: &str,
        baseline: &str,
        current: &str,
        window_ms: u64,
        min_samples_per_release: u32,
        increase_bps: u16,
    ) -> Result<Self, StoreError> {
        validate_id(action).map_err(|_| StoreError::InvalidAggregatePolicy)?;
        ErrorDimensions::new(baseline, platform).map_err(|_| StoreError::InvalidAggregatePolicy)?;
        ErrorDimensions::new(current, platform).map_err(|_| StoreError::InvalidAggregatePolicy)?;
        validate_basis_points(increase_bps)?;
        if baseline == current {
            return Err(StoreError::InvalidAggregatePolicy);
        }
        Ok(Self {
            action: action.to_owned(),
            platform: platform.to_owned(),
            baseline: baseline.to_owned(),
            current: current.to_owned(),
            window: WindowPolicy::new(window_ms, min_samples_per_release)?,
            increase_bps,
        })
    }
}

/// Alert when a named span reaches or exceeds a duration once the window has
/// the configured minimum number of individual spans.
#[derive(Clone, Debug)]
pub struct SpanThresholdPolicy {
    span_name: String,
    window: WindowPolicy,
    duration_threshold_nanos: u64,
}

impl SpanThresholdPolicy {
    pub fn new(
        span_name: &str,
        window_ms: u64,
        min_samples: u32,
        duration_threshold_nanos: u64,
    ) -> Result<Self, StoreError> {
        validate_id(span_name).map_err(|_| StoreError::InvalidAggregatePolicy)?;
        if duration_threshold_nanos == 0 {
            return Err(StoreError::InvalidAggregatePolicy);
        }
        Ok(Self {
            span_name: span_name.to_owned(),
            window: WindowPolicy::new(window_ms, min_samples)?,
            duration_threshold_nanos,
        })
    }
}

fn validate_basis_points(bps: u16) -> Result<(), StoreError> {
    if !(1..=BASIS_POINTS).contains(&bps) {
        return Err(StoreError::InvalidAggregatePolicy);
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct Event<'a> {
    app_id: &'a str,
    sequence: i64,
    received_ms: u64,
}

impl<'a> Event<'a> {
    fn new(app_id: &'a str, sequence: i64, received_ms: u64) -> Result<Self, StoreError> {
        validate_id(app_id).map_err(|_| DomainError::InvalidIdentifier)?;
        if sequence <= 0 {
            return Err(StoreError::InvalidSequence);
        }
        Ok(Self {
            app_id,
            sequence,
            received_ms,
        })
    }
}

/// Evaluate the application's enabled action policies. Call once per journal
/// sequence in the transaction that sets its journal processing marker.
pub fn observe_action(
    transaction: &Transaction<'_>,
    app_id: &str,
    journal_sequence: i64,
    received_at_unix_ms: u64,
    observation: ActionObservation<'_>,
    failure: Option<&FailureRatePolicy>,
    regression: Option<&ReleaseRegressionPolicy>,
) -> Result<(), StoreError> {
    let event = Event::new(app_id, journal_sequence, received_at_unix_ms)?;
    if observation.result == ActionOutcome::Cancelled {
        return Ok(());
    }
    let violated = observation.result == ActionOutcome::Failure;
    if let Some(policy) = failure.filter(|policy| policy.action == observation.action) {
        let rule = Rule::new(
            event,
            NotificationRule::FailureRate,
            policy.window,
            &[&policy.action],
            policy.failure_bps.into(),
        );
        record(
            transaction,
            event,
            rule,
            Cohort::First,
            violated,
            |first, _| first.admitted(policy.window) && first.meets_rate(policy.failure_bps),
        )?;
    }
    if let Some(policy) = regression.filter(|policy| {
        policy.action == observation.action && policy.platform == observation.platform
    }) {
        let cohort = if policy.baseline == observation.release {
            Cohort::First
        } else if policy.current == observation.release {
            Cohort::Second
        } else {
            return Ok(());
        };
        let rule = Rule::new(
            event,
            NotificationRule::ReleaseRegression,
            policy.window,
            &[
                &policy.action,
                &policy.platform,
                &policy.baseline,
                &policy.current,
            ],
            policy.increase_bps.into(),
        );
        record(
            transaction,
            event,
            rule,
            cohort,
            violated,
            |baseline, current| {
                baseline.admitted(policy.window)
                    && current.admitted(policy.window)
                    && current.exceeds_rate_by(baseline, policy.increase_bps)
            },
        )?;
    }
    Ok(())
}

/// Evaluate the application's enabled span threshold. Call once per journal
/// sequence in the transaction that sets its journal processing marker.
pub fn observe_span(
    transaction: &Transaction<'_>,
    app_id: &str,
    journal_sequence: i64,
    received_at_unix_ms: u64,
    observation: SpanObservation<'_>,
    policy: &SpanThresholdPolicy,
) -> Result<(), StoreError> {
    let event = Event::new(app_id, journal_sequence, received_at_unix_ms)?;
    if policy.span_name != observation.name {
        return Ok(());
    }
    let rule = Rule::new(
        event,
        NotificationRule::PerformanceThreshold,
        policy.window,
        &[&policy.span_name],
        policy.duration_threshold_nanos,
    );
    let violated = observation.duration_nanos >= policy.duration_threshold_nanos;
    record(
        transaction,
        event,
        rule,
        Cohort::First,
        violated,
        |first, _| first.admitted(policy.window) && first.violations > 0,
    )
}

struct Rule {
    family: NotificationRule,
    fingerprint: Fingerprint,
    window: WindowPolicy,
}

impl Rule {
    fn new(
        event: Event<'_>,
        family: NotificationRule,
        window: WindowPolicy,
        labels: &[&str],
        threshold: u64,
    ) -> Self {
        let mut hash = blake3::Hasher::new();
        hash.update(b"telemetry.aggregate.alert\0\x01");
        for label in [event.app_id, family.as_str()].iter().chain(labels) {
            hash.update(&(label.len() as u16).to_be_bytes());
            hash.update(label.as_bytes());
        }
        hash.update(&window.duration_ms.to_be_bytes());
        hash.update(&window.min_samples.to_be_bytes());
        hash.update(&threshold.to_be_bytes());
        Self {
            family,
            fingerprint: Fingerprint::from_bytes(*hash.finalize().as_bytes()),
            window,
        }
    }
}

#[derive(Clone, Copy)]
enum Cohort {
    First,
    Second,
}

struct Count {
    total: u64,
    violations: u64,
}

impl Count {
    fn admitted(&self, policy: WindowPolicy) -> bool {
        self.total >= u64::from(policy.min_samples)
    }

    fn meets_rate(&self, threshold_bps: u16) -> bool {
        self.violations * u64::from(BASIS_POINTS) >= self.total * u64::from(threshold_bps)
    }

    fn exceeds_rate_by(&self, baseline: Self, increase_bps: u16) -> bool {
        let current = u128::from(self.violations) * u128::from(baseline.total);
        let previous = u128::from(baseline.violations) * u128::from(self.total);
        let denominator = u128::from(baseline.total) * u128::from(self.total);
        current.saturating_sub(previous) * u128::from(BASIS_POINTS)
            >= denominator * u128::from(increase_bps)
    }
}

/// Retain two adjacent received-time windows for one active configuration
/// per app and family. Replaced configurations start new counters.
fn record(
    transaction: &Transaction<'_>,
    event: Event<'_>,
    rule: Rule,
    cohort: Cohort,
    violated: bool,
    matches: impl FnOnce(Count, Count) -> bool,
) -> Result<(), StoreError> {
    let family = rule.family.as_str();
    let scope = rule.fingerprint.as_bytes();
    let window_start = event.received_ms - event.received_ms % rule.window.duration_ms;
    transaction.execute(
        "DELETE FROM aggregate_alert_windows
         WHERE app_id = ?1 AND family = ?2 AND scope != ?3",
        params![event.app_id, family, scope],
    )?;
    let newest: Option<u64> = transaction.query_row(
        "SELECT MAX(window_start) FROM aggregate_alert_windows WHERE app_id = ?1 AND family = ?2",
        params![event.app_id, family],
        |row| row.get(0),
    )?;
    let earliest = newest
        .unwrap_or(window_start)
        .max(window_start)
        .saturating_sub(rule.window.duration_ms);
    if window_start < earliest {
        return Ok(());
    }
    transaction.execute(
        "DELETE FROM aggregate_alert_windows WHERE app_id = ?1 AND family = ?2 AND window_start < ?3",
        params![event.app_id, family, earliest],
    )?;
    let (first, second) = match cohort {
        Cohort::First => (true, false),
        Cohort::Second => (false, true),
    };
    let (first_count, second_count, fired): (Count, Count, bool) = transaction.query_row(
        "INSERT INTO aggregate_alert_windows
             (app_id, family, scope, window_start, first_total, first_violations,
              second_total, second_violations)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT (app_id, family, window_start) DO UPDATE SET
             first_violations = first_violations + CASE WHEN first_total < ?9 THEN excluded.first_violations ELSE 0 END,
             first_total = MIN(first_total + excluded.first_total, ?9),
             second_violations = second_violations + CASE WHEN second_total < ?9 THEN excluded.second_violations ELSE 0 END,
             second_total = MIN(second_total + excluded.second_total, ?9)
         RETURNING first_total, first_violations, second_total, second_violations, fired",
        params![
            event.app_id, family, scope, window_start, first, first && violated, second,
            second && violated, MAX_COHORT_SAMPLES,
        ],
        |row| Ok((
            Count { total: row.get(0)?, violations: row.get(1)? },
            Count { total: row.get(2)?, violations: row.get(3)? },
            row.get(4)?,
        )),
    )?;
    if fired || !matches(first_count, second_count) {
        return Ok(());
    }

    let observation = Observation::new(
        rule.fingerprint,
        event.received_ms,
        event.received_ms,
        Severity::Warn,
    )?;
    outbox::enqueue(
        transaction,
        event.app_id,
        event.sequence,
        observation,
        rule.family,
    )?;
    transaction.execute(
        "UPDATE aggregate_alert_windows SET fired = 1
         WHERE app_id = ?1 AND family = ?2 AND window_start = ?3",
        params![event.app_id, family, window_start],
    )?;
    Ok(())
}
