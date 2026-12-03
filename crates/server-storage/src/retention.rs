use crate::Journal;
use rusqlite::{params, Connection, TransactionBehavior};
use std::num::NonZeroU64;
use std::time::Duration;

const MAX_PRUNE_ROWS: u32 = 1024;

/// Limits for a single scope. Missing app and category fields inherit from
/// the broader scope. Missing effective fields leave that limit disabled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetentionRule {
    pub max_age: Option<Duration>,
    pub quota_bytes: Option<NonZeroU64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuotaPressure {
    Healthy,
    Warn,
    EvictionEligible,
    Throttle,
}

impl RetentionRule {
    pub fn resolve(global: Self, application: Self, category: Self) -> Self {
        Self {
            max_age: category.max_age.or(application.max_age).or(global.max_age),
            quota_bytes: category
                .quota_bytes
                .or(application.quota_bytes)
                .or(global.quota_bytes),
        }
    }

    /// Expire using server-received time. Equal-to-cutoff timestamps are kept.
    pub fn is_expired(self, received_at_unix_ms: i64, now_unix_ms: i64) -> bool {
        self.max_age
            .and_then(|age| strict_cutoff(now_unix_ms, age))
            .is_some_and(|cutoff| received_at_unix_ms < cutoff)
    }

    /// Evaluate budget pressure with caller-measured stored and free bytes.
    /// EvictionEligible only permits applying a separately configured policy.
    pub fn quota_pressure(
        self,
        stored_bytes: u64,
        free_bytes: u64,
        recovery_reserve_bytes: u64,
    ) -> QuotaPressure {
        if free_bytes <= recovery_reserve_bytes {
            return QuotaPressure::Throttle;
        }
        let Some(quota) = self.quota_bytes else {
            return QuotaPressure::Healthy;
        };

        let used = u128::from(stored_bytes) * 100;
        let budget = u128::from(quota.get());
        if used >= budget * 95 {
            QuotaPressure::Throttle
        } else if used >= budget * 90 {
            QuotaPressure::EvictionEligible
        } else if used >= budget * 80 {
            QuotaPressure::Warn
        } else {
            QuotaPressure::Healthy
        }
    }
}

fn strict_cutoff(now_unix_ms: i64, age: Duration) -> Option<i64> {
    i64::try_from(i128::from(now_unix_ms) - age.as_millis() as i128).ok()
}

pub(super) fn initialize(connection: &Connection) -> rusqlite::Result<()> {
    connection.execute_batch(
        "CREATE INDEX IF NOT EXISTS ingestion_journal_expirable_delivery
         ON ingestion_journal (received_at_unix_ms, sequence)
         WHERE archive_file_id IS NOT NULL AND delivery_key IS NOT NULL;",
    )
}

impl Journal {
    /// Prune up to 1,024 delivery identities whose original server receipt is
    /// strictly older than the retry horizon. Only markers with a published
    /// archive and completed journal reclamation are eligible.
    ///
    /// Callers must cover the longest supported client retry period and
    /// provide the same wall clock used for ingestion timestamps.
    pub fn prune_delivery_markers(
        &mut self,
        now_unix_ms: i64,
        retry_horizon: Duration,
        max_rows: u32,
    ) -> rusqlite::Result<usize> {
        let limit = max_rows.min(MAX_PRUNE_ROWS);
        let Some(cutoff) = strict_cutoff(now_unix_ms, retry_horizon) else {
            return Ok(0);
        };
        if limit == 0 {
            return Ok(0);
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let deleted = transaction.execute(
            "DELETE FROM ingestion_journal WHERE sequence IN (
                 SELECT journal.sequence FROM ingestion_journal AS journal
                 JOIN ingestion_archive_files AS archive ON archive.id = journal.archive_file_id
                 WHERE journal.archive_file_id IS NOT NULL AND journal.delivery_key IS NOT NULL
                 AND archive.reclaimed = 1 AND journal.received_at_unix_ms < ?1
                 ORDER BY journal.received_at_unix_ms, journal.sequence LIMIT ?2
             )",
            params![cutoff, limit],
        )?;
        transaction.commit()?;
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_each_limit_from_global_app_and_category() {
        let global = RetentionRule {
            max_age: Some(Duration::from_secs(30 * 86_400)),
            quota_bytes: NonZeroU64::new(1_000),
        };
        let app = RetentionRule {
            max_age: None,
            quota_bytes: NonZeroU64::new(500),
        };
        let category = RetentionRule {
            max_age: Some(Duration::from_secs(7 * 86_400)),
            quota_bytes: None,
        };
        assert_eq!(
            RetentionRule::resolve(global, app, category),
            RetentionRule {
                max_age: category.max_age,
                quota_bytes: app.quota_bytes,
            }
        );
        assert_eq!(
            RetentionRule::resolve(global, RetentionRule::default(), RetentionRule::default()),
            global
        );
    }

    #[test]
    fn expiry_uses_strict_received_time_boundary_without_underflow() {
        let rule = RetentionRule {
            max_age: Some(Duration::from_millis(100)),
            quota_bytes: None,
        };
        assert!(rule.is_expired(899, 1000));
        assert!(!rule.is_expired(900, 1000));
        assert!(!rule.is_expired(1100, 1000));
        assert!(!rule.is_expired(i64::MIN, i64::MIN));
        assert!(!RetentionRule::default().is_expired(0, i64::MAX));
        assert_eq!(strict_cutoff(i64::MAX, Duration::MAX), None);
    }

    #[test]
    fn quota_thresholds_are_inclusive_and_reserve_overrides_quota() {
        let rule = RetentionRule {
            max_age: None,
            quota_bytes: NonZeroU64::new(1000),
        };
        for (used, expected) in [
            (799, QuotaPressure::Healthy),
            (800, QuotaPressure::Warn),
            (899, QuotaPressure::Warn),
            (900, QuotaPressure::EvictionEligible),
            (949, QuotaPressure::EvictionEligible),
            (950, QuotaPressure::Throttle),
            (u64::MAX, QuotaPressure::Throttle),
        ] {
            assert_eq!(rule.quota_pressure(used, 1000, 100), expected);
        }
        assert_eq!(rule.quota_pressure(0, 100, 100), QuotaPressure::Throttle);
        assert_eq!(
            RetentionRule::default().quota_pressure(u64::MAX, 101, 100),
            QuotaPressure::Healthy
        );
        assert_eq!(
            RetentionRule::default().quota_pressure(0, 99, 100),
            QuotaPressure::Throttle
        );
    }
}
