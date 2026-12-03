use super::{
    outbox, validate_id, DomainError, Fingerprint, NotificationRule, Observation, Severity,
    StoreError,
};
use rusqlite::{params, OptionalExtension, Transaction};

const MIN_TIMEOUT_MS: u64 = 1_000;
const MAX_TIMEOUT_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeartbeatPolicy {
    timeout_ms: u64,
}

impl HeartbeatPolicy {
    pub fn new(timeout_ms: u64) -> Result<Self, StoreError> {
        if !(MIN_TIMEOUT_MS..=MAX_TIMEOUT_MS).contains(&timeout_ms) {
            return Err(StoreError::InvalidHeartbeatPolicy);
        }
        Ok(Self { timeout_ms })
    }
}

/// Record a consented lifecycle checkpoint using its server receipt time.
/// Call in the journal processing transaction. Older receipts cannot rewind
/// the watermark. An equal timestamp can update the sequence for a still
/// healthy cycle but cannot reset a reported outage.
pub fn observe_heartbeat(
    transaction: &Transaction<'_>,
    app_id: &str,
    journal_sequence: i64,
    received_at_unix_ms: u64,
) -> Result<bool, StoreError> {
    validate_id(app_id).map_err(|_| DomainError::InvalidIdentifier)?;
    if journal_sequence <= 0 {
        return Err(StoreError::InvalidSequence);
    }
    let changed = transaction.execute(
        "INSERT INTO heartbeat_watermarks (app_id, last_sequence, last_received)
         VALUES (?1, ?2, ?3)
         ON CONFLICT (app_id) DO UPDATE SET
             last_sequence = excluded.last_sequence,
             last_received = excluded.last_received,
             outage_reported = 0
         WHERE excluded.last_received > last_received
            OR (excluded.last_received = last_received AND outage_reported = 0
                AND excluded.last_sequence > last_sequence)",
        params![app_id, journal_sequence, received_at_unix_ms],
    )?;
    Ok(changed == 1)
}

/// Detect an outage once per heartbeat cycle. With no observed checkpoint,
/// there is no watermark and no alert. A backward clock correction cannot
/// cross the timeout early. Outage state and outbox receipt commit together.
pub fn tick_heartbeat(
    transaction: &Transaction<'_>,
    app_id: &str,
    now_unix_ms: u64,
    policy: HeartbeatPolicy,
) -> Result<bool, StoreError> {
    validate_id(app_id).map_err(|_| DomainError::InvalidIdentifier)?;
    let Some(cutoff) = now_unix_ms.checked_sub(policy.timeout_ms) else {
        return Ok(false);
    };
    let missing_sequence: Option<i64> = transaction
        .query_row(
            "UPDATE heartbeat_watermarks SET outage_reported = 1
             WHERE app_id = ?1 AND outage_reported = 0 AND last_received <= ?2
             RETURNING last_sequence",
            params![app_id, cutoff],
            |row| row.get(0),
        )
        .optional()?;
    let Some(sequence) = missing_sequence else {
        return Ok(false);
    };

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"telemetry.heartbeat.missing\0\x01");
    hasher.update(app_id.as_bytes());
    let fingerprint = Fingerprint::from_bytes(*hasher.finalize().as_bytes());
    let observation = Observation::new(fingerprint, now_unix_ms, now_unix_ms, Severity::Warn)?;
    outbox::enqueue(
        transaction,
        app_id,
        sequence,
        observation,
        NotificationRule::MissingHeartbeat,
    )?;
    Ok(true)
}
