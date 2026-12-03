//! Durable ingestion journal for normalized server records.
//!
//! The journal retains payloads until the catalog has published their durable
//! Parquet replacement. Its limits bound logical retained data. SQLite
//! pages, indexes, WAL files, and free-disk reserves have separate budgets.

mod archive;
mod processing;
mod retention;

pub use archive::{
    ArchiveLease, ArchiveLeaseAcquire, ArchiveLeaseRead, ArchivedFile, SealError, SealLimits,
};
pub use processing::PendingRecord;
pub use retention::{QuotaPressure, RetentionRule};

use rusqlite::{params, Connection, TransactionBehavior};
use std::fmt;
use std::path::Path;
use std::time::Duration;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Signal {
    Logs,
    Metrics,
    Traces,
}

impl Signal {
    fn name(self) -> &'static str {
        match self {
            Self::Logs => "logs",
            Self::Metrics => "metrics",
            Self::Traces => "traces",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct JournalLimits {
    pub max_rows: u64,
    /// Maximum total UTF-8 bytes of retained payloads, app IDs, and keys.
    pub max_bytes: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct Record<'a> {
    /// Validated, normalized JSON produced by the ingestion decoder.
    pub payload: &'a str,
    /// Stable identity from the decoder. Absent identities are not deduplicated.
    pub delivery_key: Option<&'a [u8]>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct AppendOutcome {
    pub inserted: usize,
    pub duplicates: usize,
}

#[derive(Debug)]
pub enum JournalError {
    InvalidLimits,
    WalUnavailable,
    CapacityExceeded,
    Sqlite(rusqlite::Error),
}

impl fmt::Display for JournalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLimits => {
                formatter.write_str("journal limits exceed SQLite integer range")
            }
            Self::WalUnavailable => formatter.write_str("journal requires on-disk SQLite WAL mode"),
            Self::CapacityExceeded => formatter.write_str("journal capacity exceeded"),
            Self::Sqlite(error) => write!(formatter, "journal database: {error}"),
        }
    }
}

impl std::error::Error for JournalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite(error) => Some(error),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for JournalError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

pub struct Journal {
    connection: Connection,
    limits: JournalLimits,
}

impl Journal {
    pub fn open(path: impl AsRef<Path>, limits: JournalLimits) -> Result<Self, JournalError> {
        if i64::try_from(limits.max_rows).is_err() || i64::try_from(limits.max_bytes).is_err() {
            return Err(JournalError::InvalidLimits);
        }

        let mut connection = Connection::open(path)?;
        connection.busy_timeout(Duration::from_secs(2))?;
        let mode: String =
            connection.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(JournalError::WalUnavailable);
        }
        connection.pragma_update(None, "synchronous", "FULL")?;
        connection.pragma_update(None, "foreign_keys", "ON")?;

        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute_batch(include_str!("journal.sql"))?;
        processing::initialize(&transaction)?;
        archive::initialize(&transaction)?;
        retention::initialize(&transaction)?;
        transaction.commit()?;
        Ok(Self { connection, limits })
    }

    /// Whether the journal currently has logical space for new records.
    pub fn has_capacity(&self) -> Result<bool, JournalError> {
        let (rows, bytes): (u64, u64) = self.connection.query_row(
            "SELECT row_count, byte_count FROM ingestion_usage WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        Ok(rows < self.limits.max_rows && bytes < self.limits.max_bytes)
    }

    /// Commit the complete batch before returning an outcome. Repeated keys
    /// are scoped by application and signal, and the first delivery is kept.
    /// A capacity or database error rolls back all new records in this batch.
    pub fn append(
        &mut self,
        app_id: &str,
        signal: Signal,
        received_at_unix_ms: i64,
        records: &[Record<'_>],
    ) -> Result<AppendOutcome, JournalError> {
        let signal = signal.name();
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (mut rows, mut bytes): (u64, u64) = transaction.query_row(
            "SELECT row_count, byte_count FROM ingestion_usage WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;

        let mut outcome = AppendOutcome::default();
        {
            let mut exists = transaction.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM ingestion_journal
                 WHERE app_id = ?1 AND signal = ?2 AND delivery_key = ?3)",
            )?;
            let mut insert = transaction.prepare_cached(
                "INSERT INTO ingestion_journal
                 (app_id, signal, received_at_unix_ms, payload, delivery_key)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for record in records {
                if let Some(key) = record.delivery_key {
                    let duplicate =
                        exists.query_row(params![app_id, signal, key], |row| row.get(0))?;
                    if duplicate {
                        outcome.duplicates += 1;
                        continue;
                    }
                }

                rows += 1;
                bytes = bytes
                    .checked_add(app_id.len() as u64)
                    .and_then(|total| total.checked_add(record.payload.len() as u64))
                    .and_then(|total| {
                        total.checked_add(record.delivery_key.map_or(0, <[u8]>::len) as u64)
                    })
                    .ok_or(JournalError::CapacityExceeded)?;
                if rows > self.limits.max_rows || bytes > self.limits.max_bytes {
                    return Err(JournalError::CapacityExceeded);
                }

                insert.execute(params![
                    app_id,
                    signal,
                    received_at_unix_ms,
                    record.payload,
                    record.delivery_key
                ])?;
                outcome.inserted += 1;
            }
        }

        if outcome.inserted > 0 {
            transaction.execute(
                "UPDATE ingestion_usage SET row_count = ?1, byte_count = ?2 WHERE singleton = 1",
                params![rows, bytes],
            )?;
        }
        transaction.commit()?;
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests;
