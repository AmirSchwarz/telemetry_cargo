mod compaction;
mod leases;
pub use leases::{ArchiveLease, ArchiveLeaseAcquire, ArchiveLeaseRead};
mod format;
mod partition;
mod retirement;

use super::Journal;
use rusqlite::{
    params, Connection, OptionalExtension, Row, ToSql, Transaction, TransactionBehavior,
};
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::Path;

const MAX_SEAL_ROWS: u32 = 65_536;
const MAX_SEAL_BYTES: u64 = 32 * 1024 * 1024;
const LEGACY_SEAL_SCHEMA_VERSION: i64 = 1;
const SEAL_SCHEMA_VERSION: i64 = 2;
const ARCHIVE_RETIREMENT_GRACE_MS: i64 = 5 * 60 * 1000;

#[derive(Clone, Copy, Debug)]
pub struct SealLimits {
    pub max_rows: u32,
    /// Maximum total bytes of the selected journal payloads, app IDs, and keys.
    pub max_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchivedFile {
    pub id: i64,
    pub name: String,
    pub app_id: String,
    pub signal: String,
    /// A validated normalized category or unclassified. None marks a legacy file.
    pub category: Option<String>,
    /// Received UTC day as days since the Unix epoch. None marks a legacy file.
    pub received_utc_day: Option<i64>,
    pub row_count: i64,
    pub min_received_at_unix_ms: i64,
    pub max_received_at_unix_ms: i64,
    pub byte_size: u64,
    pub blake3: String,
}

#[derive(Debug)]
pub enum SealError {
    Busy,
    InvalidLimits,
    DirectoryMismatch,
    RowOverLimit,
    InconsistentState,
    Io(io::Error),
    Sqlite(rusqlite::Error),
    Parquet(parquet::errors::ParquetError),
    InvalidPayload,
}

impl fmt::Display for SealError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy => formatter.write_str("archive writer is busy"),
            Self::InvalidLimits => formatter.write_str("invalid archive batch limits"),
            Self::DirectoryMismatch => {
                formatter.write_str("archive directory differs from the original directory")
            }
            Self::RowOverLimit => {
                formatter.write_str("oldest pending journal row exceeds archive batch limits")
            }
            Self::InconsistentState => formatter.write_str("archive and journal state differ"),
            Self::Io(error) => write!(formatter, "archive filesystem: {error}"),
            Self::Sqlite(error) => write!(formatter, "archive database: {error}"),
            Self::Parquet(error) => write!(formatter, "archive format: {error}"),
            // serde errors can include the source string. Keep telemetry out of logs.
            Self::InvalidPayload => {
                formatter.write_str("archive payload has invalid common fields")
            }
        }
    }
}

impl std::error::Error for SealError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Sqlite(error) => Some(error),
            Self::Parquet(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for SealError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<rusqlite::Error> for SealError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

impl From<parquet::errors::ParquetError> for SealError {
    fn from(error: parquet::errors::ParquetError) -> Self {
        Self::Parquet(error)
    }
}

pub(super) fn initialize(connection: &Connection) -> rusqlite::Result<()> {
    connection.execute_batch(include_str!("archive.sql"))?;
    let has_file_column: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('ingestion_journal')
         WHERE name = 'archive_file_id')",
        [],
        |row| row.get(0),
    )?;
    if !has_file_column {
        connection.execute_batch(
            "ALTER TABLE ingestion_journal ADD COLUMN archive_file_id INTEGER
             REFERENCES ingestion_archive_files(id)",
        )?;
    }
    connection.execute_batch(
        "CREATE INDEX IF NOT EXISTS ingestion_journal_pending_partition
         ON ingestion_journal (app_id, signal, sequence) WHERE archive_file_id IS NULL AND processed = 1;
         CREATE INDEX IF NOT EXISTS ingestion_journal_pending_sequence
         ON ingestion_journal (sequence) WHERE archive_file_id IS NULL AND processed = 1;
         CREATE INDEX IF NOT EXISTS ingestion_journal_live_app_sequence
         ON ingestion_journal (app_id, sequence) WHERE archive_file_id IS NULL;
         CREATE INDEX IF NOT EXISTS ingestion_journal_by_file
         ON ingestion_journal (archive_file_id) WHERE archive_file_id IS NOT NULL;",
    )?;
    partition::initialize(connection)?;
    retirement::initialize(connection)?;
    leases::initialize(connection)?;
    compaction::initialize(connection)?;
    for table in [
        "ingestion_archive_intent",
        "ingestion_archive_compaction_intent",
    ] {
        let versioned: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name = 'parquet_schema_version')",
            [table],
            |row| row.get(0),
        )?;
        if !versioned {
            // Existing intents may already have durable v1 files.
            connection.execute_batch(&format!(
                "ALTER TABLE {table} ADD COLUMN parquet_schema_version INTEGER NOT NULL
                 DEFAULT {LEGACY_SEAL_SCHEMA_VERSION}",
            ))?;
        }
    }
    Ok(())
}

#[derive(Debug)]
struct Selection {
    first: i64,
    last: i64,
    app_id: String,
    signal: String,
    rows: i64,
    bytes: u64,
    min_received: i64,
    max_received: i64,
    category: Option<String>,
    received_utc_day: Option<i64>,
    writer_version: i64,
}

impl Selection {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        let category: Option<String> = row.get(8)?;
        let received_utc_day: Option<i64> = row.get(9)?;
        if category.is_some() != received_utc_day.is_some() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        Ok(Self {
            first: row.get(0)?,
            last: row.get(1)?,
            app_id: row.get(2)?,
            signal: row.get(3)?,
            rows: row.get(4)?,
            bytes: row.get(5)?,
            min_received: row.get(6)?,
            max_received: row.get(7)?,
            category,
            received_utc_day,
            writer_version: row.get(10)?,
        })
    }

    fn range_predicate(&self) -> &'static str {
        if self.category.is_some() {
            "archive_file_id IS NULL AND processed = 1 AND sequence BETWEEN ?1 AND ?2
             AND app_id = ?3 AND signal = ?4
             AND partition_category = ?5 AND partition_received_utc_day = ?6"
        } else {
            // Legacy intents used the original app/signal-only sequence range.
            "archive_file_id IS NULL AND processed = 1 AND sequence BETWEEN ?1 AND ?2
             AND app_id = ?3 AND signal = ?4 AND ?5 IS NULL AND ?6 IS NULL"
        }
    }

    fn range_params(&self) -> [&dyn ToSql; 6] {
        [
            &self.first,
            &self.last,
            &self.app_id,
            &self.signal,
            &self.category,
            &self.received_utc_day,
        ]
    }

    fn file_name(&self) -> String {
        format!("archive-{:020}.parquet", self.first)
    }

    fn stage_name(&self) -> String {
        format!(".archive-{:020}.tmp", self.first)
    }

    fn archived_file(&self, artifact: Artifact) -> ArchivedFile {
        ArchivedFile {
            id: self.first,
            name: self.file_name(),
            app_id: self.app_id.clone(),
            signal: self.signal.clone(),
            category: self.category.clone(),
            received_utc_day: self.received_utc_day,
            row_count: self.rows,
            min_received_at_unix_ms: self.min_received,
            max_received_at_unix_ms: self.max_received,
            byte_size: artifact.size,
            blake3: artifact.checksum,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct Artifact {
    size: u64,
    checksum: String,
}

#[derive(Debug)]
struct Intent {
    selection: Selection,
    artifact: Option<Artifact>,
}

impl Journal {
    /// Publication high-water mark for one app. File IDs increase in publication
    /// order because processing and the selection's first row are sequence-ordered.
    pub fn archive_snapshot(&self, app_id: &str) -> rusqlite::Result<i64> {
        self.connection.query_row(
            "SELECT coalesce(max(id), 0) FROM ingestion_archive_files WHERE app_id = ?1",
            [app_id],
            |row| row.get(0),
        )
    }

    /// Return active files within an app's publication high-water mark.
    /// Call archive_page_at_revision for revision-checked pagination.
    pub fn archive_page(
        &self,
        app_id: &str,
        after_id: i64,
        through_id: i64,
        limit: u32,
    ) -> rusqlite::Result<Vec<ArchivedFile>> {
        read_archive_page(&self.connection, app_id, after_id, through_id, limit)
    }

    /// Look up a file whose cleanup receipt has not been committed. Use
    /// archived_file_at to enforce retirement grace for new downloads.
    pub fn archived_file(&self, app_id: &str, id: i64) -> rusqlite::Result<Option<ArchivedFile>> {
        self.connection
            .query_row(
                "SELECT id, app_id, signal, row_count, min_received_at, max_received_at, byte_size, checksum, category, received_utc_day
                 FROM ingestion_archive_files WHERE app_id = ?1 AND id = ?2
                 AND physically_deleted_at_unix_ms IS NULL",
                params![app_id, id],
                read_archived_file,
            )
            .optional()
    }

    /// Bind the catalog to its existing configured storage root.
    pub fn bind_archive_directory(&self, directory: &Path) -> Result<(), SealError> {
        bind_directory(&self.connection, &directory.canonicalize()?)
    }

    /// Seal or recover one deterministic app/category/UTC day/signal batch. The archive directory
    /// must already exist and be dedicated to this journal. A nonblocking process
    /// lock guards the filesystem publication. Ingestion can continue during
    /// Parquet encoding, validation and filesystem sync.
    pub fn seal_next(
        &mut self,
        directory: &Path,
        limits: SealLimits,
    ) -> Result<Option<ArchivedFile>, SealError> {
        self.seal_next_through(directory, limits, i64::MAX)
    }

    /// Capture the last journal sequence to include in a scheduled seal.
    /// Startup also includes rows whose downstream work was interrupted.
    pub fn seal_watermark(&self, include_unprocessed: bool) -> rusqlite::Result<i64> {
        let query = if include_unprocessed {
            "SELECT COALESCE(MAX(sequence), 0) FROM ingestion_journal"
        } else {
            "SELECT COALESCE(MAX(sequence), 0) FROM ingestion_journal
             WHERE archive_file_id IS NULL AND processed = 1"
        };
        self.connection.query_row(query, [], |row| row.get(0))
    }

    /// Limit new archive intents to a snapshot while recovering any
    /// publication already in progress.
    pub fn seal_next_through(
        &mut self,
        directory: &Path,
        limits: SealLimits,
        through: i64,
    ) -> Result<Option<ArchivedFile>, SealError> {
        if !(1..=MAX_SEAL_ROWS).contains(&limits.max_rows)
            || !(1..=MAX_SEAL_BYTES).contains(&limits.max_bytes)
        {
            return Err(SealError::InvalidLimits);
        }
        let directory = directory.canonicalize()?;
        let _lock = lock_directory(&directory)?;
        bind_directory(&self.connection, &directory)?;
        if let Some(replacement) = compaction::recover(&mut self.connection, &directory)? {
            return Ok(Some(replacement));
        }

        if let Some((selection, artifact)) = published_unreclaimed(&self.connection)? {
            if format::validate_version(
                &directory.join(selection.file_name()),
                selection.rows,
                selection.writer_version,
            )? != artifact
            {
                return Err(SealError::InconsistentState);
            }
            reclaim(&mut self.connection, &selection)?;
            return Ok(Some(selection.archived_file(artifact)));
        }

        let intent = claim(&mut self.connection, limits, through)?;
        let Some(intent) = intent else {
            return Ok(None);
        };
        let artifact = ensure_published(&self.connection, &directory, &intent)?;
        // The file is durable before the catalog and journal are changed together.
        // If this transaction fails, the saved intent can validate the same file.
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        catalog(&transaction, &intent.selection, &artifact)?;
        reclaim_in_transaction(&transaction, &intent.selection)?;
        transaction.commit()?;
        Ok(Some(intent.selection.archived_file(artifact)))
    }
}

fn read_archive_page(
    connection: &Connection,
    app_id: &str,
    after_id: i64,
    through_id: i64,
    limit: u32,
) -> rusqlite::Result<Vec<ArchivedFile>> {
    let mut statement = connection.prepare_cached(
        "SELECT id, app_id, signal, row_count, min_received_at, max_received_at, byte_size, checksum, category, received_utc_day
         FROM ingestion_archive_files WHERE app_id = ?1 AND id > ?2 AND id <= ?3
         AND retired_revision IS NULL ORDER BY id LIMIT ?4",
    )?;
    let rows = statement.query_map(
        params![app_id, after_id, through_id, limit.min(1000)],
        read_archived_file,
    )?;
    rows.collect()
}

fn read_archived_file(row: &Row<'_>) -> rusqlite::Result<ArchivedFile> {
    let id = row.get(0)?;
    Ok(ArchivedFile {
        id,
        name: format!("archive-{id:020}.parquet"),
        app_id: row.get(1)?,
        signal: row.get(2)?,
        row_count: row.get(3)?,
        min_received_at_unix_ms: row.get(4)?,
        max_received_at_unix_ms: row.get(5)?,
        byte_size: row.get(6)?,
        blake3: row.get(7)?,
        category: row.get(8)?,
        received_utc_day: row.get(9)?,
    })
}

fn lock_directory(directory: &Path) -> Result<File, SealError> {
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join(".seal.lock"))?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(TryLockError::WouldBlock) => Err(SealError::Busy),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

fn bind_directory(connection: &Connection, directory: &Path) -> Result<(), SealError> {
    let directory = directory.to_str().ok_or(SealError::DirectoryMismatch)?;
    connection.execute(
        "INSERT INTO ingestion_archive_config VALUES (1, ?1)
         ON CONFLICT (singleton) DO NOTHING",
        [directory],
    )?;
    let expected: String = connection.query_row(
        "SELECT directory FROM ingestion_archive_config WHERE singleton = 1",
        [],
        |row| row.get(0),
    )?;
    if expected != directory {
        return Err(SealError::DirectoryMismatch);
    }
    Ok(())
}

fn claim(
    connection: &mut Connection,
    limits: SealLimits,
    through: i64,
) -> Result<Option<Intent>, SealError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let existing = transaction
        .query_row(
            "SELECT first_sequence, last_sequence, app_id, signal, row_count, byte_count,
                min_received_at, max_received_at, category, received_utc_day,
                parquet_schema_version, byte_size, checksum
         FROM ingestion_archive_intent WHERE singleton = 1",
            [],
            |row| {
                let selection = Selection::from_row(row)?;
                let checksum: Option<String> = row.get(12)?;
                let artifact = checksum
                    .map(|checksum| {
                        Ok::<_, rusqlite::Error>(Artifact {
                            size: row.get(11)?,
                            checksum,
                        })
                    })
                    .transpose()?;
                Ok(Intent {
                    selection,
                    artifact,
                })
            },
        )
        .optional()?;
    if existing.is_some() {
        return Ok(existing);
    }

    let selection = transaction
        .query_row(
            "SELECT app_id, signal, partition_category, partition_received_utc_day
             FROM ingestion_journal WHERE archive_file_id IS NULL AND processed = 1
             AND sequence <= ?1
             ORDER BY sequence LIMIT 1",
            [through],
            |row| {
                Ok(Selection {
                    first: 0,
                    last: 0,
                    app_id: row.get(0)?,
                    signal: row.get(1)?,
                    rows: 0,
                    bytes: 0,
                    min_received: i64::MAX,
                    max_received: i64::MIN,
                    category: Some(row.get(2)?),
                    received_utc_day: Some(row.get(3)?),
                    writer_version: SEAL_SCHEMA_VERSION,
                })
            },
        )
        .optional()?;
    let Some(mut selection) = selection else {
        return Ok(None);
    };
    {
        let mut statement = transaction.prepare_cached(
            "SELECT sequence, received_at_unix_ms,
                    length(CAST(app_id AS BLOB)) + length(CAST(payload AS BLOB))
                    + coalesce(length(delivery_key), 0)
             FROM ingestion_journal WHERE archive_file_id IS NULL AND processed = 1
             AND app_id = ?1 AND signal = ?2 AND partition_category = ?3 AND partition_received_utc_day = ?4
             AND sequence <= ?5 ORDER BY sequence LIMIT ?6",
        )?;
        let mut rows = statement.query(params![
            selection.app_id,
            selection.signal,
            selection.category,
            selection.received_utc_day,
            through,
            limits.max_rows,
        ])?;
        while let Some(row) = rows.next()? {
            let bytes: u64 = row.get(2)?;
            if bytes > limits.max_bytes - selection.bytes {
                break;
            }
            let sequence = row.get(0)?;
            let received_at = row.get(1)?;
            if selection.rows == 0 {
                selection.first = sequence;
            }
            selection.last = sequence;
            selection.min_received = selection.min_received.min(received_at);
            selection.max_received = selection.max_received.max(received_at);
            selection.rows += 1;
            selection.bytes += bytes;
        }
    }
    if selection.rows == 0 {
        return Err(SealError::RowOverLimit);
    }
    transaction.execute(
        "INSERT INTO ingestion_archive_intent
         (singleton, first_sequence, last_sequence, app_id, signal, row_count, byte_count,
          min_received_at, max_received_at, category, received_utc_day, parquet_schema_version)
         VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            selection.first,
            selection.last,
            selection.app_id,
            selection.signal,
            selection.rows,
            selection.bytes,
            selection.min_received,
            selection.max_received,
            selection.category,
            selection.received_utc_day,
            selection.writer_version,
        ],
    )?;
    transaction.commit()?;
    Ok(Some(Intent {
        selection,
        artifact: None,
    }))
}

fn ensure_published(
    connection: &Connection,
    directory: &Path,
    intent: &Intent,
) -> Result<Artifact, SealError> {
    let selection = &intent.selection;
    let staged = directory.join(selection.stage_name());
    let published = directory.join(selection.file_name());
    match fs::symlink_metadata(&published) {
        Ok(metadata) if metadata.is_file() => {
            let actual =
                format::validate_version(&published, selection.rows, selection.writer_version)?;
            if intent.artifact.as_ref() != Some(&actual) {
                return Err(SealError::InconsistentState);
            }
            sync_directory(directory)?;
            return Ok(actual);
        }
        Ok(_) => return Err(SealError::InconsistentState),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }

    // An unpublished temp file is disposable. Replay the exact intent from
    // untouched journal rows, including after an interrupted temp write.
    match fs::remove_file(&staged) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)?;
    format::write(connection, file, selection)?;
    let artifact = format::validate_version(&staged, selection.rows, selection.writer_version)?;
    OpenOptions::new().write(true).open(&staged)?.sync_all()?;
    connection.execute(
        "UPDATE ingestion_archive_intent SET byte_size = ?1, checksum = ?2 WHERE singleton = 1",
        params![artifact.size, artifact.checksum],
    )?;
    fs::rename(staged, published)?;
    sync_directory(directory)?;
    Ok(artifact)
}

#[cfg(unix)]
fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_directory: &Path) -> io::Result<()> {
    Ok(())
}

fn catalog(
    transaction: &Transaction<'_>,
    selection: &Selection,
    artifact: &Artifact,
) -> Result<(), SealError> {
    transaction.execute(
        "INSERT INTO ingestion_archive_files
         (id, last_sequence, app_id, signal, schema_version, row_count, byte_count,
          min_received_at, max_received_at, byte_size, checksum, category, received_utc_day)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            selection.first,
            selection.last,
            selection.app_id,
            selection.signal,
            selection.writer_version,
            selection.rows,
            selection.bytes,
            selection.min_received,
            selection.max_received,
            artifact.size,
            artifact.checksum,
            selection.category,
            selection.received_utc_day,
        ],
    )?;
    let marked = transaction.execute(
        &format!(
            "UPDATE ingestion_journal SET archive_file_id = ?1 WHERE {}",
            selection.range_predicate(),
        ),
        selection.range_params(),
    )?;
    if marked as i64 != selection.rows {
        return Err(SealError::InconsistentState);
    }
    transaction.execute(
        "DELETE FROM ingestion_archive_intent WHERE singleton = 1",
        [],
    )?;
    Ok(())
}

fn published_unreclaimed(
    connection: &Connection,
) -> rusqlite::Result<Option<(Selection, Artifact)>> {
    connection
        .query_row(
            "SELECT id, last_sequence, app_id, signal, row_count, byte_count,
                    min_received_at, max_received_at, category, received_utc_day,
                    schema_version, byte_size, checksum
             FROM ingestion_archive_files WHERE reclaimed = 0 ORDER BY id LIMIT 1",
            [],
            |row| {
                Ok((
                    Selection::from_row(row)?,
                    Artifact {
                        size: row.get(11)?,
                        checksum: row.get(12)?,
                    },
                ))
            },
        )
        .optional()
}

fn reclaim(connection: &mut Connection, selection: &Selection) -> Result<(), SealError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    reclaim_in_transaction(&transaction, selection)?;
    transaction.commit()?;
    Ok(())
}

fn reclaim_in_transaction(
    transaction: &Transaction<'_>,
    selection: &Selection,
) -> Result<(), SealError> {
    let reclaimed = transaction.execute(
        "UPDATE ingestion_archive_files SET reclaimed = 1 WHERE id = ?1 AND reclaimed = 0",
        [selection.first],
    )?;
    if reclaimed != 1 {
        return Err(SealError::InconsistentState);
    }
    // Preserve keyed rows as dedup markers. The marker retention horizon is
    // independent of the pending journal limit and must be applied separately.
    let removed = transaction.execute(
        "DELETE FROM ingestion_journal WHERE archive_file_id = ?1 AND delivery_key IS NULL",
        [selection.first],
    )?;
    let compacted = transaction.execute(
        "UPDATE ingestion_journal SET payload = '' WHERE archive_file_id = ?1",
        [selection.first],
    )?;
    if (removed + compacted) as i64 != selection.rows {
        return Err(SealError::InconsistentState);
    }
    transaction.execute(
        "UPDATE ingestion_usage SET row_count = row_count - ?1, byte_count = byte_count - ?2
         WHERE singleton = 1",
        params![selection.rows, selection.bytes],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
