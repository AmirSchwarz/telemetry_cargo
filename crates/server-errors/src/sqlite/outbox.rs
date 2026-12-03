use super::{
    severity_from_rank, validate_id, DomainError, Fingerprint, Observation, Severity, StoreError,
    MAX_LIST_LIMIT,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};

const MAX_LEASE_MS: u64 = 10 * 60 * 1_000;
const MIN_RETRY_MS: u64 = 1_000;
const MAX_RETRY_MS: u64 = 60 * 60 * 1_000;
const MIN_COOLDOWN_MS: u64 = 1_000;
const MAX_COOLDOWN_MS: u64 = 24 * 60 * 60 * 1_000;
const MAX_COOLDOWN_KEYS: usize = 4_096;
const COOLDOWN_CLEANUP_BATCH: usize = 200;
const MAX_GROUP_CHILDREN: usize = 100;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NotificationCooldown(u64);

impl NotificationCooldown {
    pub fn new(duration_ms: u64) -> Result<Self, StoreError> {
        if !(MIN_COOLDOWN_MS..=MAX_COOLDOWN_MS).contains(&duration_ms) {
            return Err(StoreError::InvalidNotificationCooldown);
        }
        Ok(Self(duration_ms))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NotificationRule {
    New,
    Returning,
    SeverityEscalation,
    Fatal,
    CountBurst,
    FailureRate,
    ReleaseRegression,
    PerformanceThreshold,
    MissingHeartbeat,
    StoragePressure,
    IngestionSecurityFailures,
}

impl NotificationRule {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::New => "new",
            Self::Returning => "returning",
            Self::SeverityEscalation => "severity_escalation",
            Self::Fatal => "fatal",
            Self::CountBurst => "count_burst",
            Self::FailureRate => "failure_rate",
            Self::ReleaseRegression => "release_regression",
            Self::PerformanceThreshold => "performance_threshold",
            Self::MissingHeartbeat => "missing_heartbeat",
            Self::StoragePressure => "storage_pressure",
            Self::IngestionSecurityFailures => "ingestion_security_failures",
        }
    }

    fn bypasses_cooldown(self) -> bool {
        matches!(
            self,
            Self::New | Self::Returning | Self::SeverityEscalation | Self::Fatal
        )
    }

    fn from_label(label: &str) -> rusqlite::Result<Self> {
        match label {
            "new" => Ok(Self::New),
            "returning" => Ok(Self::Returning),
            "severity_escalation" => Ok(Self::SeverityEscalation),
            "fatal" => Ok(Self::Fatal),
            "count_burst" => Ok(Self::CountBurst),
            "failure_rate" => Ok(Self::FailureRate),
            "release_regression" => Ok(Self::ReleaseRegression),
            "performance_threshold" => Ok(Self::PerformanceThreshold),
            "missing_heartbeat" => Ok(Self::MissingHeartbeat),
            "storage_pressure" => Ok(Self::StoragePressure),
            "ingestion_security_failures" => Ok(Self::IngestionSecurityFailures),
            _ => Err(rusqlite::Error::InvalidQuery),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NotificationStatus {
    Pending,
    /// An attempt was started and no terminal result has been recorded.
    Retrying,
    Sent,
    Failed,
    Grouped,
}

impl NotificationStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Retrying => "retrying",
            Self::Sent => "sent",
            Self::Grouped => "grouped",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NotificationReceipt {
    pub id: i64,
    pub fingerprint: Fingerprint,
    pub rule: NotificationRule,
    pub status: NotificationStatus,
    pub observed_at_unix_ms: u64,
    pub attempts: u32,
    pub terminal_at_unix_ms: Option<u64>,
    pub grouped_into: Option<i64>,
    pub grouped_count: u32,
}

/// Return app-scoped receipts in ascending ID order, excluding the cursor.
/// Use zero to start at the beginning and the last returned ID to continue.
pub fn list_notifications(
    connection: &Connection,
    app_id: &str,
    after_id: i64,
    limit: usize,
) -> Result<Vec<NotificationReceipt>, StoreError> {
    validate_id(app_id).map_err(|_| DomainError::InvalidIdentifier)?;
    if after_id < 0 {
        return Err(StoreError::InvalidNotificationCursor);
    }
    if !(1..=MAX_LIST_LIMIT).contains(&limit) {
        return Err(StoreError::InvalidListLimit);
    }

    let mut statement = connection.prepare_cached(
        "SELECT id, fingerprint, rule, occurred_at, attempts, delivered_at, failed_at,
                grouped_into, grouped_at, grouped_count
         FROM error_notifications
         WHERE app_id = ?1 AND id > ?2
         ORDER BY id LIMIT ?3",
    )?;
    let rows = statement.query_map(params![app_id, after_id, limit], |row| {
        let rule: String = row.get(2)?;
        let attempts: u32 = row.get(4)?;
        let delivered_at: Option<u64> = row.get(5)?;
        let failed_at: Option<u64> = row.get(6)?;
        let grouped_into: Option<i64> = row.get(7)?;
        let grouped_at: Option<u64> = row.get(8)?;
        let status = match (delivered_at, failed_at, grouped_at, attempts) {
            (Some(_), None, None, _) => NotificationStatus::Sent,
            (None, Some(_), None, _) => NotificationStatus::Failed,
            (None, None, Some(_), 0) => NotificationStatus::Grouped,
            (None, None, None, 0) => NotificationStatus::Pending,
            (None, None, None, _) => NotificationStatus::Retrying,
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        Ok(NotificationReceipt {
            id: row.get(0)?,
            fingerprint: Fingerprint(row.get(1)?),
            rule: NotificationRule::from_label(&rule)?,
            status,
            observed_at_unix_ms: row.get(3)?,
            attempts,
            terminal_at_unix_ms: delivered_at.or(failed_at).or(grouped_at),
            grouped_into,
            grouped_count: row.get(9)?,
        })
    })?;
    rows.collect::<Result<_, _>>().map_err(Into::into)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SourceKind {
    Journal,
    Operational,
}

impl SourceKind {
    fn from_label(label: &str) -> rusqlite::Result<Self> {
        match label {
            "journal" => Ok(Self::Journal),
            "operational" => Ok(Self::Operational),
            _ => Err(rusqlite::Error::InvalidQuery),
        }
    }

    fn key_prefix(self) -> &'static str {
        match self {
            Self::Journal => "error",
            Self::Operational => "operational",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Notification {
    id: i64,
    source_sequence: i64,
    source_kind: SourceKind,
    app_id: String,
    fingerprint: Fingerprint,
    rule: NotificationRule,
    occurred_at_unix_ms: u64,
    severity: Severity,
    attempt: u32,
    grouped_count: u32,
}

impl Notification {
    pub fn app_id(&self) -> &str {
        &self.app_id
    }

    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }

    pub fn rule(&self) -> NotificationRule {
        self.rule
    }

    pub fn occurred_at_unix_ms(&self) -> u64 {
        self.occurred_at_unix_ms
    }

    pub fn severity(&self) -> Severity {
        self.severity
    }

    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Number of additional receipts summarized in this delivery.
    pub fn grouped_count(&self) -> u32 {
        self.grouped_count
    }

    /// Stable across retries within a telemetry database.
    pub fn idempotency_key(&self) -> String {
        let group = blake3::Hash::from_bytes(*self.fingerprint.as_bytes()).to_hex();
        format!(
            "{}/v1/{group}/{}/{}",
            self.source_kind.key_prefix(),
            self.source_sequence,
            self.rule.as_str()
        )
    }
}

pub(super) fn install(transaction: &Transaction<'_>) -> Result<(), StoreError> {
    let previous: Option<String> = transaction
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 'error_notifications'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(previous) = previous.filter(|sql| {
        !sql.contains("source_kind")
            || !sql.contains("grouped_into")
            || [
                "'count_burst'",
                "'failure_rate'",
                "'release_regression'",
                "'performance_threshold'",
                "'missing_heartbeat'",
                "'storage_pressure'",
                "'ingestion_security_failures'",
            ]
            .iter()
            .any(|rule| !sql.contains(rule))
    }) {
        // Earlier tables constrained rule names. Rebuild the table
        // inside the installation transaction and preserve every receipt ID.
        transaction
            .execute_batch("ALTER TABLE error_notifications RENAME TO error_notifications_v1;")?;
        transaction.execute_batch(include_str!("outbox-schema.sql"))?;
        let source_column = if previous.contains("source_kind") {
            "source_kind"
        } else {
            "'journal'"
        };
        let grouping_columns = if previous.contains("grouped_into") {
            "grouped_into, grouped_at, grouped_count"
        } else {
            "NULL, NULL, 0"
        };
        transaction.execute_batch(&format!(
            "INSERT INTO error_notifications
                 (id, journal_sequence, source_kind, app_id, fingerprint, rule, occurred_at, severity,
                  ready_at, attempts, leased_until, delivered_at, failed_at,
                  grouped_into, grouped_at, grouped_count)
             SELECT id, journal_sequence, {source_column}, app_id, fingerprint, rule, occurred_at, severity,
                    ready_at, attempts, leased_until, delivered_at, failed_at, {grouping_columns}
             FROM error_notifications_v1;
             DROP TABLE error_notifications_v1;"
        ))?;
    } else {
        transaction.execute_batch(include_str!("outbox-schema.sql"))?;
    }
    Ok(())
}

pub(super) fn enqueue(
    transaction: &Transaction<'_>,
    app_id: &str,
    journal_sequence: i64,
    observation: Observation,
    rule: NotificationRule,
) -> Result<(), StoreError> {
    enqueue_with_source(
        transaction,
        app_id,
        Some(journal_sequence),
        observation,
        rule,
    )
}

pub(super) fn enqueue_operational(
    transaction: &Transaction<'_>,
    app_id: &str,
    observation: Observation,
    rule: NotificationRule,
) -> Result<(), StoreError> {
    enqueue_with_source(transaction, app_id, None, observation, rule)
}

fn enqueue_with_source(
    transaction: &Transaction<'_>,
    app_id: &str,
    journal_sequence: Option<i64>,
    observation: Observation,
    rule: NotificationRule,
) -> Result<(), StoreError> {
    let id: i64 = transaction.query_row(
        "UPDATE error_notification_sequence SET last_id = last_id + 1
         WHERE singleton = 1 RETURNING last_id",
        [],
        |row| row.get(0),
    )?;
    // Operational episodes have no journal entry. Use their durable receipt
    // IDs as source numbers in a separate namespace.
    let source_kind = if journal_sequence.is_some() {
        "journal"
    } else {
        "operational"
    };
    transaction.execute(
        "INSERT INTO error_notifications
            (id, journal_sequence, source_kind, app_id, fingerprint, rule, occurred_at, severity, ready_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            id,
            journal_sequence.unwrap_or(id),
            source_kind,
            app_id,
            observation.fingerprint.as_bytes(),
            rule.as_str(),
            observation.occurred_at_unix_ms,
            observation.severity as u8,
            observation.received_at_unix_ms,
        ],
    )?;
    Ok(())
}

/// Atomically lease one due item. The worker must commit its claim before
/// sending. Expired claims are available to another worker.
pub fn claim_notification(
    transaction: &Transaction<'_>,
    now_unix_ms: u64,
    lease_ms: u64,
) -> Result<Option<Notification>, StoreError> {
    claim(transaction, now_unix_ms, lease_ms, None)
}

/// Lease one item, observing the configured interval between new noisy
/// deliveries per app, rule and fingerprint. Bundle only due, unattempted
/// siblings on the first attempt so retries keep their original summary.
pub fn claim_notification_with_cooldown(
    transaction: &Transaction<'_>,
    now_unix_ms: u64,
    lease_ms: u64,
    cooldown: NotificationCooldown,
) -> Result<Option<Notification>, StoreError> {
    claim(transaction, now_unix_ms, lease_ms, Some(cooldown))
}

fn claim(
    transaction: &Transaction<'_>,
    now_unix_ms: u64,
    lease_ms: u64,
    cooldown: Option<NotificationCooldown>,
) -> Result<Option<Notification>, StoreError> {
    if !(1..=MAX_LEASE_MS).contains(&lease_ms) {
        return Err(StoreError::InvalidLease);
    }
    let leased_until = now_unix_ms
        .checked_add(lease_ms)
        .ok_or(StoreError::InvalidLease)?;
    let capacity = if cooldown.is_some() {
        cooldown_has_capacity(transaction, now_unix_ms)?
    } else {
        true
    };
    let mut notification = transaction
        .query_row(
            "UPDATE error_notifications
             SET leased_until = ?2, attempts = attempts + 1
             WHERE id = (
                 SELECT candidate.id FROM error_notifications AS candidate
                 WHERE candidate.delivered_at IS NULL AND candidate.failed_at IS NULL
                   AND candidate.grouped_into IS NULL AND candidate.ready_at <= ?1
                   AND (candidate.leased_until IS NULL OR candidate.leased_until <= ?1)
                   AND (
                       NOT ?3 OR candidate.attempts > 0
                       OR candidate.rule IN ('new', 'returning', 'severity_escalation', 'fatal')
                       OR (?4 AND NOT EXISTS (
                           SELECT 1 FROM notification_cooldowns AS cooldown
                           WHERE cooldown.app_id = candidate.app_id
                             AND cooldown.fingerprint = candidate.fingerprint
                             AND cooldown.rule = candidate.rule
                             AND cooldown.next_allowed_at > ?1
                       ))
                   )
                 ORDER BY ready_at, id LIMIT 1
             )
             RETURNING id, journal_sequence, app_id, fingerprint, rule,
                       occurred_at, severity, attempts, source_kind, grouped_count",
            params![now_unix_ms, leased_until, cooldown.is_some(), capacity],
            |row| {
                let rule: String = row.get(4)?;
                let source_kind: String = row.get(8)?;
                Ok(Notification {
                    id: row.get(0)?,
                    source_sequence: row.get(1)?,
                    source_kind: SourceKind::from_label(&source_kind)?,
                    app_id: row.get(2)?,
                    fingerprint: Fingerprint(row.get(3)?),
                    rule: NotificationRule::from_label(&rule)?,
                    occurred_at_unix_ms: row.get(5)?,
                    severity: severity_from_rank(row.get(6)?)?,
                    attempt: row.get(7)?,
                    grouped_count: row.get(9)?,
                })
            },
        )
        .optional()?;
    if let (Some(cooldown), Some(notification)) = (cooldown, &mut notification) {
        if notification.attempt == 1 && !notification.rule.bypasses_cooldown() {
            apply_cooldown(transaction, now_unix_ms, notification, cooldown)?;
        }
    }
    Ok(notification)
}

fn cooldown_has_capacity(
    transaction: &Transaction<'_>,
    now_unix_ms: u64,
) -> Result<bool, StoreError> {
    transaction.execute(
        "DELETE FROM notification_cooldowns WHERE rowid IN (
             SELECT rowid FROM notification_cooldowns WHERE next_allowed_at <= ?1
             ORDER BY next_allowed_at, rowid LIMIT ?2
         )",
        params![now_unix_ms, COOLDOWN_CLEANUP_BATCH],
    )?;
    let count: usize =
        transaction.query_row("SELECT COUNT(*) FROM notification_cooldowns", [], |row| {
            row.get(0)
        })?;
    Ok(count < MAX_COOLDOWN_KEYS)
}

fn apply_cooldown(
    transaction: &Transaction<'_>,
    now_unix_ms: u64,
    notification: &mut Notification,
    cooldown: NotificationCooldown,
) -> Result<(), StoreError> {
    let next_allowed_at = now_unix_ms
        .checked_add(cooldown.0)
        .ok_or(StoreError::InvalidNotificationCooldown)?;
    transaction.execute(
        "INSERT INTO notification_cooldowns (app_id, fingerprint, rule, next_allowed_at)
         VALUES (?1, ?2, ?3, ?4) ON CONFLICT (app_id, fingerprint, rule)
         DO UPDATE SET next_allowed_at = excluded.next_allowed_at",
        params![
            notification.app_id,
            notification.fingerprint.as_bytes(),
            notification.rule.as_str(),
            next_allowed_at,
        ],
    )?;
    let children = transaction.execute(
        "UPDATE error_notifications SET grouped_into = ?1, grouped_at = ?2
         WHERE id IN (
             SELECT id FROM error_notifications
             WHERE id != ?1 AND ready_at <= ?2 AND app_id = ?3 AND fingerprint = ?4
               AND rule = ?5 AND attempts = 0 AND leased_until IS NULL
               AND delivered_at IS NULL AND failed_at IS NULL AND grouped_into IS NULL
             ORDER BY ready_at, id LIMIT ?6
         )",
        params![
            notification.id,
            now_unix_ms,
            notification.app_id,
            notification.fingerprint.as_bytes(),
            notification.rule.as_str(),
            MAX_GROUP_CHILDREN,
        ],
    )?;
    if children > 0 {
        transaction.execute(
            "UPDATE error_notifications SET grouped_count = ?2 WHERE id = ?1",
            params![notification.id, children],
        )?;
        notification.grouped_count = children as u32;
    }
    Ok(())
}

/// Mark a delivery complete if this claim still owns the lease.
pub fn complete_notification(
    transaction: &Transaction<'_>,
    notification: &Notification,
    now_unix_ms: u64,
) -> Result<bool, StoreError> {
    finish_notification(transaction, notification, now_unix_ms, true)
}

/// Mark a permanent delivery failure if this claim still owns the lease.
/// The terminal receipt contains only the time and outcome.
pub fn fail_notification(
    transaction: &Transaction<'_>,
    notification: &Notification,
    now_unix_ms: u64,
) -> Result<bool, StoreError> {
    finish_notification(transaction, notification, now_unix_ms, false)
}

fn finish_notification(
    transaction: &Transaction<'_>,
    notification: &Notification,
    now_unix_ms: u64,
    delivered: bool,
) -> Result<bool, StoreError> {
    let count = transaction.execute(
        "UPDATE error_notifications
         SET delivered_at = ?1, failed_at = ?2, leased_until = NULL
         WHERE id = ?3 AND attempts = ?4 AND ready_at <= ?5
           AND leased_until > ?5 AND delivered_at IS NULL AND failed_at IS NULL",
        params![
            delivered.then_some(now_unix_ms),
            (!delivered).then_some(now_unix_ms),
            notification.id,
            notification.attempt,
            now_unix_ms,
        ],
    )?;
    Ok(count == 1)
}

/// Release a current claim with capped exponential retry backoff. An expired
/// claim or a claim superseded by another worker has no effect. A transport's
/// minimum delay increases the backoff up to the one-hour cap.
pub fn retry_notification(
    transaction: &Transaction<'_>,
    notification: &Notification,
    now_unix_ms: u64,
    minimum_delay_ms: u64,
) -> Result<bool, StoreError> {
    let shift = notification.attempt.saturating_sub(1).min(12);
    let delay = (MIN_RETRY_MS << shift)
        .max(minimum_delay_ms)
        .min(MAX_RETRY_MS);
    let ready_at = now_unix_ms
        .checked_add(delay)
        .ok_or(StoreError::InvalidLease)?;
    let count = transaction.execute(
        "UPDATE error_notifications SET ready_at = ?1, leased_until = NULL
         WHERE id = ?2 AND attempts = ?3 AND ready_at <= ?4
           AND leased_until > ?4 AND delivered_at IS NULL AND failed_at IS NULL",
        params![ready_at, notification.id, notification.attempt, now_unix_ms],
    )?;
    Ok(count == 1)
}
