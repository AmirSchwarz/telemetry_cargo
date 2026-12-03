use super::{
    outbox, validate_id, DomainError, Fingerprint, NotificationRule, Observation, Severity,
    StoreError,
};
use rusqlite::{params, OptionalExtension, Transaction};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OperationalAlertKind {
    StoragePressure,
    IngestionSecurityFailures,
}

impl OperationalAlertKind {
    fn notification_rule(self) -> NotificationRule {
        match self {
            Self::StoragePressure => NotificationRule::StoragePressure,
            Self::IngestionSecurityFailures => NotificationRule::IngestionSecurityFailures,
        }
    }
}

/// Persist a scoped operational signal once the configured caller decides
/// whether the underlying condition is active. The first active reading or
/// a low-to-high transition emits an alert. Equal and older timestamps leave
/// the state unchanged. State and outbox changes share the caller's transaction.
pub fn observe_operational_alert(
    transaction: &Transaction<'_>,
    app_id: &str,
    kind: OperationalAlertKind,
    active: bool,
    observed_at_unix_ms: u64,
) -> Result<bool, StoreError> {
    validate_id(app_id).map_err(|_| DomainError::InvalidIdentifier)?;
    let rule = kind.notification_rule();
    let previous: Option<(bool, u64)> = transaction
        .query_row(
            "SELECT active, observed_at FROM operational_alert_state
             WHERE app_id = ?1 AND kind = ?2",
            params![app_id, rule.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if previous.is_some_and(|(_, last)| observed_at_unix_ms <= last) {
        return Ok(false);
    }
    transaction.execute(
        "INSERT INTO operational_alert_state (app_id, kind, active, observed_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (app_id, kind) DO UPDATE SET
             active = excluded.active, observed_at = excluded.observed_at",
        params![app_id, rule.as_str(), active, observed_at_unix_ms],
    )?;
    if !active || previous.is_some_and(|(previously_active, _)| previously_active) {
        return Ok(false);
    }

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"telemetry.operational.alert\0\x01");
    hasher.update(rule.as_str().as_bytes());
    hasher.update(&[0]);
    hasher.update(app_id.as_bytes());
    let fingerprint = Fingerprint::from_bytes(*hasher.finalize().as_bytes());
    let observation = Observation::new(
        fingerprint,
        observed_at_unix_ms,
        observed_at_unix_ms,
        Severity::Warn,
    )?;
    outbox::enqueue_operational(transaction, app_id, observation, rule)?;
    Ok(true)
}
