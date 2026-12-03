use super::{validate_id, DomainError, Fingerprint, Observation, StoreError};
use rusqlite::{params, Connection, Transaction};

const MAX_DIMENSIONS_PER_GROUP: usize = 32;
const MAX_VERSION_BYTES: usize = 4_096;
const MIN_WINDOW_MS: u64 = 1_000;
const MAX_WINDOW_MS: u64 = 24 * 60 * 60 * 1_000;
const MAX_THRESHOLD: u32 = 1_000_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ErrorDimensions<'a> {
    pub release: &'a str,
    pub platform: &'a str,
}

impl<'a> ErrorDimensions<'a> {
    pub fn new(release: &'a str, platform: &'a str) -> Result<Self, StoreError> {
        let dimensions = Self { release, platform };
        dimensions.validate()?;
        Ok(dimensions)
    }

    pub(super) fn validate(&self) -> Result<(), StoreError> {
        if self.release.is_empty()
            || self.release.len() > MAX_VERSION_BYTES
            || !self.release.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'+')
            })
            || validate_id(self.platform).is_err()
        {
            return Err(DomainError::InvalidIdentifier.into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErrorDimensionCount {
    pub release: String,
    pub platform: String,
    pub occurrences: u64,
    pub first_received_unix_ms: u64,
    pub last_received_unix_ms: u64,
}

/// Count each admitted observation in its UTC-aligned received-time window.
/// One threshold crossing per group and window produces a burst alert.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BurstPolicy {
    window_ms: u64,
    threshold: u32,
}

impl BurstPolicy {
    pub fn new(window_ms: u64, threshold: u32) -> Result<Self, StoreError> {
        if !(MIN_WINDOW_MS..=MAX_WINDOW_MS).contains(&window_ms)
            || !(2..=MAX_THRESHOLD).contains(&threshold)
        {
            return Err(StoreError::InvalidBurstPolicy);
        }
        Ok(Self {
            window_ms,
            threshold,
        })
    }
}

/// Return recorded release and platform pairs for a fingerprint in its app
/// scope. Counts are event occurrences. The first 32 pairs are retained.
pub fn list_dimensions(
    connection: &Connection,
    app_id: &str,
    fingerprint: Fingerprint,
) -> Result<Vec<ErrorDimensionCount>, StoreError> {
    validate_id(app_id).map_err(|_| DomainError::InvalidIdentifier)?;
    let mut query = connection.prepare_cached(
        "SELECT release, platform, occurrences, first_received, last_received
         FROM error_dimensions WHERE app_id = ?1 AND fingerprint = ?2
         ORDER BY release, platform LIMIT ?3",
    )?;
    let rows = query.query_map(
        params![app_id, fingerprint.as_bytes(), MAX_DIMENSIONS_PER_GROUP],
        |row| {
            Ok(ErrorDimensionCount {
                release: row.get(0)?,
                platform: row.get(1)?,
                occurrences: row.get(2)?,
                first_received_unix_ms: row.get(3)?,
                last_received_unix_ms: row.get(4)?,
            })
        },
    )?;
    rows.collect::<Result<_, _>>().map_err(Into::into)
}

pub(super) fn record_dimensions(
    transaction: &Transaction<'_>,
    app_id: &str,
    observation: Observation,
    dimensions: ErrorDimensions<'_>,
) -> Result<(), StoreError> {
    transaction.execute(
        "INSERT INTO error_dimensions
            (app_id, fingerprint, release, platform, occurrences, first_received, last_received)
         SELECT ?1, ?2, ?3, ?4, 1, ?5, ?5
         WHERE EXISTS (
             SELECT 1 FROM error_dimensions
             WHERE app_id = ?1 AND fingerprint = ?2 AND release = ?3 AND platform = ?4
         ) OR (
             SELECT COUNT(*) FROM error_dimensions WHERE app_id = ?1 AND fingerprint = ?2
         ) < ?6
         ON CONFLICT (app_id, fingerprint, release, platform) DO UPDATE SET
             occurrences = occurrences + 1,
             first_received = MIN(first_received, excluded.first_received),
             last_received = MAX(last_received, excluded.last_received)",
        params![
            app_id,
            observation.fingerprint.as_bytes(),
            dimensions.release,
            dimensions.platform,
            observation.received_at_unix_ms,
            MAX_DIMENSIONS_PER_GROUP
        ],
    )?;
    Ok(())
}

pub(super) fn record_burst(
    transaction: &Transaction<'_>,
    app_id: &str,
    observation: Observation,
    policy: BurstPolicy,
) -> Result<bool, StoreError> {
    let fingerprint = observation.fingerprint.as_bytes();
    let received_at = observation.received_at_unix_ms;
    let window_start = received_at - received_at % policy.window_ms;

    // Policy changes start new counters. Keep the two newest adjacent buckets
    // so an observation processed slightly out of receive order can still
    // cross the previous window's threshold once.
    transaction.execute(
        "DELETE FROM error_burst_windows WHERE app_id = ?1 AND fingerprint = ?2
         AND (window_ms != ?3 OR threshold != ?4)",
        params![app_id, fingerprint, policy.window_ms, policy.threshold],
    )?;
    let newest_start: Option<u64> = transaction.query_row(
        "SELECT MAX(window_start) FROM error_burst_windows WHERE app_id = ?1 AND fingerprint = ?2",
        params![app_id, fingerprint],
        |row| row.get(0),
    )?;
    let earliest = newest_start
        .unwrap_or(window_start)
        .max(window_start)
        .saturating_sub(policy.window_ms);
    if window_start < earliest {
        return Ok(false);
    }
    transaction.execute(
        "DELETE FROM error_burst_windows
         WHERE app_id = ?1 AND fingerprint = ?2 AND window_start < ?3",
        params![app_id, fingerprint, earliest],
    )?;
    let count: u32 = transaction.query_row(
        "INSERT INTO error_burst_windows
            (app_id, fingerprint, window_start, window_ms, threshold, observations)
         VALUES (?1, ?2, ?3, ?4, ?5, 1)
         ON CONFLICT (app_id, fingerprint, window_start) DO UPDATE
             SET observations = MIN(observations + 1, threshold + 1)
         RETURNING observations",
        params![
            app_id,
            fingerprint,
            window_start,
            policy.window_ms,
            policy.threshold
        ],
        |row| row.get(0),
    )?;
    Ok(count == policy.threshold)
}
