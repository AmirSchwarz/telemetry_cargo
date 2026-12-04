//! SQLite persistence for the error state and notification outbox.
//!
//! The caller owns the transaction. Apply observations in the same transaction
//! as the journal processing marker and roll back on any error. Commit delivery
//! claims before attempting I/O. External delivery can occur more than once if
//! a worker fails after delivery and before the completion commit.

mod aggregate;
mod details;
mod heartbeat;
mod operational;
mod outbox;
mod portal;

use super::{
    validate_id, Action, Arrival, Change, DomainError, ErrorState, Fingerprint, Observation,
    Severity, Status, Summary,
};
pub use aggregate::{
    observe_action, observe_span, ActionObservation, ActionOutcome, FailureRatePolicy,
    ReleaseRegressionPolicy, SpanObservation, SpanThresholdPolicy,
};
pub use details::{list_dimensions, BurstPolicy, ErrorDimensionCount, ErrorDimensions};
pub use heartbeat::{observe_heartbeat, tick_heartbeat, HeartbeatPolicy};
pub use operational::{observe_operational_alert, OperationalAlertKind};
pub use outbox::{
    claim_notification, claim_notification_with_cooldown, complete_notification, fail_notification,
    list_notifications, retry_notification, Notification, NotificationCooldown,
    NotificationReceipt, NotificationRule, NotificationStatus,
};
pub use portal::{
    apply_observation_with_identity, error_report, list_error_reports, ErrorIdentity, ErrorReport,
    ReportCursor, ReportFilter, ReportStatus, HOUR_MS, REPORT_WINDOW_MS,
};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use std::{error::Error, fmt};

const MAX_LIST_LIMIT: usize = 200;
const MAX_PRUNE_LIMIT: usize = 200;

#[derive(Debug)]
pub enum StoreError {
    Sqlite(rusqlite::Error),
    Domain(DomainError),
    InvalidSequence,
    ReplayConflict,
    InvalidListLimit,
    InvalidNotificationCursor,
    InvalidPruneLimit,
    InvalidLease,
    InvalidNotificationCooldown,
    InvalidBurstPolicy,
    InvalidAggregatePolicy,
    InvalidHeartbeatPolicy,
}

impl fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(error) => write!(formatter, "error state database: {error}"),
            Self::Domain(error) => error.fmt(formatter),
            Self::InvalidSequence => formatter.write_str("journal sequence must be positive"),
            Self::ReplayConflict => {
                formatter.write_str("journal sequence belongs to another error")
            }
            Self::InvalidListLimit => formatter.write_str("list limit is out of range"),
            Self::InvalidNotificationCursor => {
                formatter.write_str("notification cursor must be nonnegative")
            }
            Self::InvalidPruneLimit => formatter.write_str("error expiry limit is out of range"),
            Self::InvalidLease => formatter.write_str("notification lease is out of range"),
            Self::InvalidNotificationCooldown => {
                formatter.write_str("notification cooldown is out of range")
            }
            Self::InvalidBurstPolicy => {
                formatter.write_str("burst threshold or window is out of range")
            }
            Self::InvalidAggregatePolicy => formatter.write_str("invalid aggregate alert policy"),
            Self::InvalidHeartbeatPolicy => {
                formatter.write_str("heartbeat timeout is out of range")
            }
        }
    }
}

impl Error for StoreError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Sqlite(error) => Some(error),
            Self::Domain(error) => Some(error),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

impl From<DomainError> for StoreError {
    fn from(error: DomainError) -> Self {
        Self::Domain(error)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplyOutcome {
    Duplicate,
    Applied(Change),
}

pub fn install(transaction: &Transaction<'_>) -> Result<(), StoreError> {
    outbox::install(transaction)?;
    transaction.execute_batch(include_str!("sqlite/schema.sql"))?;
    Ok(())
}

pub fn apply_observation(
    transaction: &Transaction<'_>,
    app_id: &str,
    journal_sequence: i64,
    observation: Observation,
) -> Result<ApplyOutcome, StoreError> {
    apply_observation_with_details(
        transaction,
        app_id,
        journal_sequence,
        observation,
        None,
        None,
    )
}

/// Apply one journal observation with optional release/platform counts and
/// a received-time burst threshold. Existing callers can omit both.
pub fn apply_observation_with_details(
    transaction: &Transaction<'_>,
    app_id: &str,
    journal_sequence: i64,
    observation: Observation,
    dimensions: Option<ErrorDimensions<'_>>,
    burst_policy: Option<BurstPolicy>,
) -> Result<ApplyOutcome, StoreError> {
    validate_id(app_id).map_err(|_| DomainError::InvalidIdentifier)?;
    if journal_sequence <= 0 {
        return Err(StoreError::InvalidSequence);
    }
    if let Some(dimensions) = dimensions {
        dimensions.validate()?;
    }

    let inserted = transaction.execute(
        "INSERT INTO error_processed (journal_sequence, app_id, fingerprint)
         VALUES (?1, ?2, ?3) ON CONFLICT (journal_sequence) DO NOTHING",
        params![journal_sequence, app_id, observation.fingerprint.as_bytes()],
    )?;
    if inserted == 0 {
        let matches = transaction.query_row(
            "SELECT app_id = ?2 AND fingerprint = ?3
             FROM error_processed WHERE journal_sequence = ?1",
            params![journal_sequence, app_id, observation.fingerprint.as_bytes()],
            |row| row.get::<_, bool>(0),
        )?;
        return if matches {
            Ok(ApplyOutcome::Duplicate)
        } else {
            Err(StoreError::ReplayConflict)
        };
    }

    let previous = summary(transaction, app_id, observation.fingerprint)?;
    let (state, change) = if let Some(summary) = previous {
        let mut state = ErrorState(summary);
        let change = state.observe(observation)?;
        (state, change)
    } else {
        ErrorState::first(observation)
    };
    save(transaction, app_id, state.summary())?;
    portal::record_hour(
        transaction,
        app_id,
        observation,
        previous.map(|summary| summary.last_received_at_unix_ms),
        state.summary().last_received_at_unix_ms,
    )?;
    if let Some(dimensions) = dimensions {
        details::record_dimensions(transaction, app_id, observation, dimensions)?;
    }

    if state.summary().status != Status::Ignored {
        let mut count_burst = false;
        if let Some(policy) = burst_policy {
            count_burst = details::record_burst(transaction, app_id, observation, policy)?;
        }
        let rules = [
            match change.arrival {
                Arrival::New => Some(NotificationRule::New),
                Arrival::Returning => Some(NotificationRule::Returning),
                Arrival::Repeat => None,
            },
            change
                .severity_increased
                .then_some(NotificationRule::SeverityEscalation),
            (observation.severity == Severity::Fatal).then_some(NotificationRule::Fatal),
            count_burst.then_some(NotificationRule::CountBurst),
        ];
        for rule in rules.into_iter().flatten() {
            outbox::enqueue(transaction, app_id, journal_sequence, observation, rule)?;
        }
    }

    Ok(ApplyOutcome::Applied(change))
}

pub fn summary(
    connection: &Connection,
    app_id: &str,
    fingerprint: Fingerprint,
) -> Result<Option<Summary>, StoreError> {
    connection
        .query_row(
            "SELECT fingerprint, status, status_since, first_occurred, last_occurred,
                    last_received, count, highest_severity
             FROM error_groups WHERE app_id = ?1 AND fingerprint = ?2",
            params![app_id, fingerprint.as_bytes()],
            read_summary,
        )
        .optional()
        .map_err(Into::into)
}

/// List at most 200 groups for one app, ordered by fingerprint. Pass the
/// last returned fingerprint as `after` to resume from an exclusive cursor.
pub fn list_summaries(
    connection: &Connection,
    app_id: &str,
    after: Option<Fingerprint>,
    limit: usize,
) -> Result<Vec<Summary>, StoreError> {
    if !(1..=MAX_LIST_LIMIT).contains(&limit) {
        return Err(StoreError::InvalidListLimit);
    }
    let mut statement = connection.prepare_cached(
        "SELECT fingerprint, status, status_since, first_occurred, last_occurred,
                last_received, count, highest_severity
         FROM error_groups
         WHERE app_id = ?1 AND fingerprint > ?2
         ORDER BY fingerprint LIMIT ?3",
    )?;
    let cursor = after
        .as_ref()
        .map_or(&[][..], |fingerprint| fingerprint.as_bytes());
    let rows = statement.query_map(params![app_id, cursor, limit], read_summary)?;
    rows.collect::<Result<_, _>>().map_err(Into::into)
}

/// Retire at most 200 undelivered receipts for groups past the app's
/// last-received cutoff. Live claims remain available to their workers.
/// Mark retired work failed at the actual maintenance time and end any
/// retry scheduled after that time. Rule receipts without an error group age by
/// the server timestamp that produced the alert. The caller owns the transaction.
pub fn expire_notifications(
    transaction: &Transaction<'_>,
    app_id: &str,
    received_before_unix_ms: u64,
    now_unix_ms: u64,
    limit: usize,
) -> Result<usize, StoreError> {
    validate_id(app_id).map_err(|_| DomainError::InvalidIdentifier)?;
    if !(1..=MAX_PRUNE_LIMIT).contains(&limit) {
        return Err(StoreError::InvalidPruneLimit);
    }

    let retired_groups = transaction.execute(
        "UPDATE error_notifications
             SET failed_at = ?3, ready_at = MIN(ready_at, ?3), leased_until = NULL
             WHERE id IN (
                 SELECT notices.id
                 FROM error_groups AS groups
                 JOIN error_notifications AS notices
                 ON notices.app_id = groups.app_id AND notices.fingerprint = groups.fingerprint
                 WHERE groups.app_id = ?1
                   AND groups.last_received < ?2 AND groups.last_received <= ?3
                   AND notices.delivered_at IS NULL AND notices.failed_at IS NULL
                   AND notices.grouped_into IS NULL
                   AND (notices.leased_until IS NULL OR notices.leased_until <= ?3)
                 ORDER BY groups.last_received, notices.id LIMIT ?4
             )",
        params![app_id, received_before_unix_ms, now_unix_ms, limit],
    )?;
    if retired_groups == limit {
        return Ok(retired_groups);
    }
    let retired_standalone = transaction.execute(
        "UPDATE error_notifications
         SET failed_at = ?3, ready_at = MIN(ready_at, ?3), leased_until = NULL
         WHERE id IN (
             SELECT id FROM error_notifications
             WHERE app_id = ?1 AND occurred_at < ?2 AND occurred_at <= ?3
               AND rule IN ('failure_rate', 'release_regression', 'performance_threshold', 'missing_heartbeat',
                            'storage_pressure', 'ingestion_security_failures')
               AND delivered_at IS NULL AND failed_at IS NULL AND grouped_into IS NULL
               AND (leased_until IS NULL OR leased_until <= ?3)
             ORDER BY occurred_at, id LIMIT ?4
         )",
        params![
            app_id,
            received_before_unix_ms,
            now_unix_ms,
            limit - retired_groups
        ],
    )?;
    Ok(retired_groups + retired_standalone)
}

/// Expire at most 200 groups whose latest received timestamp is strictly
/// before the cutoff. Pending notifications protect their group, including
/// delayed retries and active leases. The caller owns the transaction.
///
/// Raw journal/Parquet data and processed-sequence markers have separate
/// retention. The markers must survive until journal replay is impossible.
/// Also prune a bounded batch of old terminal receipts without an error group;
/// the return value counts expired fingerprints only.
pub fn prune_expired_errors(
    transaction: &Transaction<'_>,
    app_id: &str,
    received_before_unix_ms: u64,
    limit: usize,
) -> Result<usize, StoreError> {
    validate_id(app_id).map_err(|_| DomainError::InvalidIdentifier)?;
    if !(1..=MAX_PRUNE_LIMIT).contains(&limit) {
        return Err(StoreError::InvalidPruneLimit);
    }

    let expired = {
        let mut select = transaction.prepare_cached(
            "SELECT fingerprint FROM error_groups AS groups
             WHERE app_id = ?1 AND last_received < ?2
               AND NOT EXISTS (
                   SELECT 1 FROM error_notifications AS notices
                   WHERE notices.app_id = groups.app_id
                     AND notices.fingerprint = groups.fingerprint
                     AND notices.delivered_at IS NULL AND notices.failed_at IS NULL
                   AND notices.grouped_into IS NULL
               )
             ORDER BY last_received, fingerprint LIMIT ?3",
        )?;
        let rows = select.query_map(params![app_id, received_before_unix_ms, limit], |row| {
            row.get::<_, [u8; 32]>(0)
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    let mut delete_actions = transaction
        .prepare_cached("DELETE FROM error_actions WHERE app_id = ?1 AND fingerprint = ?2")?;
    let mut delete_notices = transaction.prepare_cached(
        "DELETE FROM error_notifications WHERE app_id = ?1 AND fingerprint = ?2
         AND (delivered_at IS NOT NULL OR failed_at IS NOT NULL OR grouped_into IS NOT NULL)",
    )?;
    let mut delete_dimensions = transaction
        .prepare_cached("DELETE FROM error_dimensions WHERE app_id = ?1 AND fingerprint = ?2")?;
    let mut delete_burst_windows = transaction
        .prepare_cached("DELETE FROM error_burst_windows WHERE app_id = ?1 AND fingerprint = ?2")?;
    let mut delete_report = transaction.prepare_cached(
        "DELETE FROM error_report_details WHERE app_id = ?1 AND fingerprint = ?2",
    )?;
    let mut delete_hours = transaction
        .prepare_cached("DELETE FROM error_report_hours WHERE app_id = ?1 AND fingerprint = ?2")?;
    let mut delete_group = transaction
        .prepare_cached("DELETE FROM error_groups WHERE app_id = ?1 AND fingerprint = ?2")?;
    for fingerprint in &expired {
        delete_actions.execute(params![app_id, fingerprint])?;
        delete_notices.execute(params![app_id, fingerprint])?;
        delete_dimensions.execute(params![app_id, fingerprint])?;
        delete_burst_windows.execute(params![app_id, fingerprint])?;
        delete_report.execute(params![app_id, fingerprint])?;
        delete_hours.execute(params![app_id, fingerprint])?;
        delete_group.execute(params![app_id, fingerprint])?;
    }
    transaction.execute(
        "DELETE FROM error_notifications WHERE id IN (
             SELECT id FROM error_notifications
             WHERE app_id = ?1 AND occurred_at < ?2
               AND rule IN ('failure_rate', 'release_regression', 'performance_threshold', 'missing_heartbeat',
                            'storage_pressure', 'ingestion_security_failures')
               AND (delivered_at IS NOT NULL OR failed_at IS NOT NULL OR grouped_into IS NOT NULL)
             ORDER BY occurred_at, id LIMIT ?3
         )",
        params![app_id, received_before_unix_ms, limit],
    )?;
    Ok(expired.len())
}

/// Return `None` if the group is absent from the provided app's scope.
/// A successful state change and its audit row share the caller's transaction.
pub fn apply_action(
    transaction: &Transaction<'_>,
    app_id: &str,
    fingerprint: Fingerprint,
    action: Action,
    at_unix_ms: u64,
) -> Result<Option<bool>, StoreError> {
    let Some(previous) = summary(transaction, app_id, fingerprint)? else {
        return Ok(None);
    };
    let mut state = ErrorState(previous);
    let changed = state.apply_action(action, at_unix_ms)?;
    if changed {
        save(transaction, app_id, state.summary())?;
        transaction.execute(
            "INSERT INTO error_actions (app_id, fingerprint, from_status, to_status, at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                app_id,
                fingerprint.as_bytes(),
                status_label(previous.status),
                status_label(state.summary().status),
                at_unix_ms,
            ],
        )?;
    }
    Ok(Some(changed))
}

fn save(transaction: &Transaction<'_>, app_id: &str, summary: &Summary) -> Result<(), StoreError> {
    let changes = transaction.execute(
        "INSERT INTO error_groups
            (fingerprint, app_id, status, status_since, first_occurred,
             last_occurred, last_received, count, highest_severity)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT (fingerprint) DO UPDATE SET
            status = excluded.status,
            status_since = excluded.status_since,
            first_occurred = excluded.first_occurred,
            last_occurred = excluded.last_occurred,
            last_received = excluded.last_received,
            count = excluded.count,
            highest_severity = excluded.highest_severity
         WHERE app_id = excluded.app_id",
        params![
            summary.fingerprint.as_bytes(),
            app_id,
            status_label(summary.status),
            summary.status_since_unix_ms,
            summary.first_occurred_at_unix_ms,
            summary.last_occurred_at_unix_ms,
            summary.last_received_at_unix_ms,
            summary.count,
            summary.highest_severity as u8,
        ],
    )?;
    if changes == 0 {
        return Err(StoreError::ReplayConflict);
    }
    Ok(())
}

fn read_summary(row: &Row<'_>) -> rusqlite::Result<Summary> {
    let status: String = row.get(1)?;
    let status = match status.as_str() {
        "new" => Status::New,
        "acknowledged" => Status::Acknowledged,
        "investigating" => Status::Investigating,
        "resolved" => Status::Resolved,
        "returning" => Status::Returning,
        "ignored" => Status::Ignored,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    Ok(Summary {
        fingerprint: Fingerprint(row.get(0)?),
        status,
        status_since_unix_ms: row.get(2)?,
        first_occurred_at_unix_ms: row.get(3)?,
        last_occurred_at_unix_ms: row.get(4)?,
        last_received_at_unix_ms: row.get(5)?,
        count: row.get(6)?,
        highest_severity: severity_from_rank(row.get(7)?)?,
    })
}

fn severity_from_rank(rank: usize) -> rusqlite::Result<Severity> {
    [
        Severity::Trace,
        Severity::Debug,
        Severity::Info,
        Severity::Warn,
        Severity::Error,
        Severity::Critical,
        Severity::Fatal,
    ]
    .get(rank)
    .copied()
    .ok_or(rusqlite::Error::InvalidQuery)
}

fn status_label(status: Status) -> &'static str {
    match status {
        Status::New => "new",
        Status::Acknowledged => "acknowledged",
        Status::Investigating => "investigating",
        Status::Resolved => "resolved",
        Status::Returning => "returning",
        Status::Ignored => "ignored",
    }
}

#[cfg(test)]
mod tests;
