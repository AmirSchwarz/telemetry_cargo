use super::{
    bind_directory, format, lock_directory, read_archived_file, sync_directory, ArchivedFile,
    Artifact, Journal, SealError, SealLimits, ARCHIVE_RETIREMENT_GRACE_MS,
    LEGACY_SEAL_SCHEMA_VERSION, MAX_SEAL_BYTES, MAX_SEAL_ROWS, SEAL_SCHEMA_VERSION,
};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) fn initialize(connection: &Connection) -> rusqlite::Result<()> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS ingestion_archive_compaction_intent (
             singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
             replacement_id INTEGER NOT NULL,
             first_input_id INTEGER NOT NULL REFERENCES ingestion_archive_files(id),
             second_input_id INTEGER NOT NULL REFERENCES ingestion_archive_files(id),
             byte_size INTEGER,
             checksum TEXT,
             CHECK (first_input_id < second_input_id AND second_input_id < replacement_id),
             CHECK ((byte_size IS NULL) = (checksum IS NULL))
         ) STRICT;
         CREATE TABLE IF NOT EXISTS ingestion_archive_replacements (
             replacement_id INTEGER NOT NULL REFERENCES ingestion_archive_files(id),
             input_id INTEGER NOT NULL REFERENCES ingestion_archive_files(id),
             PRIMARY KEY (replacement_id, input_id),
             UNIQUE (input_id),
             CHECK (input_id < replacement_id)
         ) STRICT;
         CREATE INDEX IF NOT EXISTS ingestion_archive_files_compaction_candidates
             ON ingestion_archive_files (id)
             WHERE reclaimed = 1 AND retired_revision IS NULL
             AND category IS NOT NULL AND received_utc_day IS NOT NULL;
         CREATE INDEX IF NOT EXISTS ingestion_archive_files_compaction_sized
             ON ingestion_archive_files (app_id, signal, category, received_utc_day, byte_count, row_count, id)
             WHERE reclaimed = 1 AND retired_revision IS NULL
             AND category IS NOT NULL AND received_utc_day IS NOT NULL;
         CREATE INDEX IF NOT EXISTS ingestion_archive_files_needs_reclaim
             ON ingestion_archive_files (id) WHERE reclaimed = 0;",
    )
}

struct Source {
    file: ArchivedFile,
    bytes: u64,
    writer_version: i64,
}

struct Intent {
    replacement_id: i64,
    writer_version: i64,
    first: Source,
    second: Source,
    artifact: Option<Artifact>,
}

impl Intent {
    fn file_name(&self) -> String {
        format!("archive-{:020}.parquet", self.replacement_id)
    }

    fn stage_name(&self) -> String {
        format!(".compact-{:020}.tmp", self.replacement_id)
    }

    fn row_count(&self) -> i64 {
        self.first.file.row_count + self.second.file.row_count
    }

    fn byte_count(&self) -> u64 {
        self.first.bytes + self.second.bytes
    }

    fn archived_file(&self, artifact: Artifact) -> ArchivedFile {
        ArchivedFile {
            id: self.replacement_id,
            name: self.file_name(),
            app_id: self.first.file.app_id.clone(),
            signal: self.first.file.signal.clone(),
            category: self.first.file.category.clone(),
            received_utc_day: self.first.file.received_utc_day,
            row_count: self.row_count(),
            min_received_at_unix_ms: self
                .first
                .file
                .min_received_at_unix_ms
                .min(self.second.file.min_received_at_unix_ms),
            max_received_at_unix_ms: self
                .first
                .file
                .max_received_at_unix_ms
                .max(self.second.file.max_received_at_unix_ms),
            byte_size: artifact.size,
            blake3: artifact.checksum,
        }
    }
}

impl Journal {
    /// Recover any earlier compaction or combine two live files in one partition
    /// if the journal is drained. Both inputs together must fit the supplied
    /// logical row and byte bounds.
    pub fn compact_next(
        &mut self,
        directory: &Path,
        limits: SealLimits,
    ) -> Result<Option<ArchivedFile>, SealError> {
        if !(1..=MAX_SEAL_ROWS).contains(&limits.max_rows)
            || !(1..=MAX_SEAL_BYTES).contains(&limits.max_bytes)
        {
            return Err(SealError::InvalidLimits);
        }
        let directory = directory.canonicalize()?;
        let _lock = lock_directory(&directory)?;
        bind_directory(&self.connection, &directory)?;
        if let Some(file) = recover(&mut self.connection, &directory)? {
            return Ok(Some(file));
        }
        if reserve(&mut self.connection, limits)?.is_none() {
            return Ok(None);
        }
        recover(&mut self.connection, &directory)
    }

    /// Finish interrupted compaction even if new compaction is disabled.
    /// The ordinary journal sealer also calls recovery before claiming rows.
    pub fn recover_compaction(
        &mut self,
        directory: &Path,
    ) -> Result<Option<ArchivedFile>, SealError> {
        let directory = directory.canonicalize()?;
        let _lock = lock_directory(&directory)?;
        bind_directory(&self.connection, &directory)?;
        recover(&mut self.connection, &directory)
    }
}

fn reserve(connection: &mut Connection, limits: SealLimits) -> Result<Option<i64>, SealError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let drained: bool = transaction.query_row(
        "SELECT row_count = 0
         AND NOT EXISTS (SELECT 1 FROM ingestion_journal WHERE archive_file_id IS NULL AND processed = 0)
         AND NOT EXISTS (SELECT 1 FROM ingestion_journal WHERE archive_file_id IS NULL AND processed = 1)
         AND NOT EXISTS (SELECT 1 FROM ingestion_archive_intent)
         AND NOT EXISTS (SELECT 1 FROM ingestion_archive_compaction_intent)
         AND NOT EXISTS (SELECT 1 FROM ingestion_archive_files WHERE reclaimed = 0)
         FROM ingestion_usage WHERE singleton = 1",
        [],
        |row| row.get(0),
    )?;
    if !drained {
        return Ok(None);
    }

    // Scan active older files in publication order and seek directly into
    // the same partition's size range. This loop order avoids materializing
    // and sorting the cross-product of possible pairs before LIMIT.
    let pair: Option<(i64, i64)> = transaction
        .query_row(
            "SELECT older.id, newer.id
             FROM ingestion_archive_files AS older INDEXED BY ingestion_archive_files_compaction_candidates
             CROSS JOIN ingestion_archive_files AS newer INDEXED BY ingestion_archive_files_compaction_sized
               ON newer.app_id = older.app_id AND newer.signal = older.signal
               AND newer.category = older.category AND newer.received_utc_day = older.received_utc_day
               AND newer.id > older.id
             WHERE older.reclaimed = 1 AND older.retired_revision IS NULL
               AND older.category IS NOT NULL AND older.received_utc_day IS NOT NULL
               AND newer.reclaimed = 1 AND newer.retired_revision IS NULL
               AND newer.category IS NOT NULL AND newer.received_utc_day IS NOT NULL
               AND older.schema_version IN (?1, ?2) AND newer.schema_version IN (?1, ?2)
               AND newer.row_count <= ?3 - older.row_count AND newer.byte_count <= ?4 - older.byte_count
             ORDER BY older.id, newer.byte_count, newer.row_count, newer.id LIMIT 1",
            params![LEGACY_SEAL_SCHEMA_VERSION, SEAL_SCHEMA_VERSION, limits.max_rows, limits.max_bytes],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((first, second)) = pair else {
        return Ok(None);
    };

    // Reserve in the same AUTOINCREMENT sequence as ingestion. The marker is
    // private to this transaction, contributes no usage, and burns its ID
    // once the intent commits, even if a later attempt abandons the intent.
    transaction.execute(
        "INSERT INTO ingestion_journal (app_id, signal, received_at_unix_ms, payload)
         VALUES ('', 'logs', 0, '')",
        [],
    )?;
    let replacement_id = transaction.last_insert_rowid();
    transaction.execute(
        "DELETE FROM ingestion_journal WHERE sequence = ?1",
        [replacement_id],
    )?;
    let latest: i64 = transaction.query_row(
        "SELECT coalesce(max(id), 0) FROM ingestion_archive_files",
        [],
        |row| row.get(0),
    )?;
    if replacement_id <= latest {
        return Err(SealError::InconsistentState);
    }
    transaction.execute(
        "INSERT INTO ingestion_archive_compaction_intent
         (singleton, replacement_id, first_input_id, second_input_id, parquet_schema_version)
         VALUES (1, ?1, ?2, ?3, ?4)",
        params![replacement_id, first, second, SEAL_SCHEMA_VERSION],
    )?;
    transaction.commit()?;
    Ok(Some(replacement_id))
}

fn read_source(connection: &Connection, id: i64) -> rusqlite::Result<Source> {
    connection.query_row(
        "SELECT id, app_id, signal, row_count, min_received_at, max_received_at, byte_size,
                checksum, category, received_utc_day, byte_count, schema_version
         FROM ingestion_archive_files WHERE id = ?1 AND schema_version IN (?2, ?3)
         AND reclaimed = 1 AND retired_revision IS NULL",
        params![id, LEGACY_SEAL_SCHEMA_VERSION, SEAL_SCHEMA_VERSION],
        |row| {
            Ok(Source {
                file: read_archived_file(row)?,
                bytes: row.get(10)?,
                writer_version: row.get(11)?,
            })
        },
    )
}

fn load(connection: &Connection) -> Result<Option<Intent>, SealError> {
    let intent = connection
        .query_row(
            "SELECT replacement_id, first_input_id, second_input_id, byte_size, checksum, parquet_schema_version
         FROM ingestion_archive_compaction_intent WHERE singleton = 1",
            [],
            |row| {
                let checksum: Option<String> = row.get(4)?;
                let artifact = checksum
                    .map(|checksum| {
                        Ok::<_, rusqlite::Error>(Artifact {
                            size: row.get(3)?,
                            checksum,
                        })
                    })
                    .transpose()?;
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(5)?, artifact))
            },
        )
        .optional()?;
    let Some((replacement_id, first_id, second_id, writer_version, artifact)) = intent else {
        return Ok(None);
    };
    let first = read_source(connection, first_id)?;
    let second = read_source(connection, second_id)?;
    if !matches!(
        writer_version,
        LEGACY_SEAL_SCHEMA_VERSION | SEAL_SCHEMA_VERSION
    ) || first.file.app_id != second.file.app_id
        || first.file.signal != second.file.signal
        || first.file.category.is_none()
        || first.file.category != second.file.category
        || first.file.received_utc_day.is_none()
        || first.file.received_utc_day != second.file.received_utc_day
        || !first
            .file
            .row_count
            .checked_add(second.file.row_count)
            .is_some_and(|count| count <= i64::from(MAX_SEAL_ROWS))
        || !first
            .bytes
            .checked_add(second.bytes)
            .is_some_and(|size| size <= MAX_SEAL_BYTES)
    {
        return Err(SealError::InconsistentState);
    }
    Ok(Some(Intent {
        replacement_id,
        writer_version,
        first,
        second,
        artifact,
    }))
}

pub(super) fn recover(
    connection: &mut Connection,
    directory: &Path,
) -> Result<Option<ArchivedFile>, SealError> {
    let Some(intent) = load(connection)? else {
        return Ok(None);
    };
    let artifact = ensure_output(connection, directory, &intent)?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_millis();
    let now = i64::try_from(now).map_err(io::Error::other)?;
    commit_replacement(connection, &intent, artifact, now).map(Some)
}

fn ensure_output(
    connection: &Connection,
    directory: &Path,
    intent: &Intent,
) -> Result<Artifact, SealError> {
    let published = directory.join(intent.file_name());
    match inspect_output(&published, intent.artifact.as_ref())? {
        Output::Verified(artifact) => {
            sync_directory(directory)?;
            return Ok(artifact);
        }
        Output::InvalidRegular | Output::InvalidPath => {
            // Keep the unadopted final pathname for diagnosis. With both
            // original files verified, no data depends on this reservation.
            open_inputs(directory, intent)?;
            abandon(connection, directory, intent)?;
            return Err(SealError::InconsistentState);
        }
        Output::Missing => {}
    }

    let stage = directory.join(intent.stage_name());
    let rebuild = match inspect_output(&stage, intent.artifact.as_ref())? {
        Output::Verified(artifact) => {
            publish(&stage, &published, directory)?;
            return Ok(artifact);
        }
        Output::InvalidRegular if intent.artifact.is_none() => {
            fs::remove_file(&stage)?;
            false
        }
        Output::InvalidRegular => true,
        Output::InvalidPath => {
            open_inputs(directory, intent)?;
            abandon(connection, directory, intent)?;
            return Err(SealError::InconsistentState);
        }
        Output::Missing => false,
    };

    let [first, second] = match open_inputs(directory, intent) {
        Ok(inputs) => inputs,
        Err(error) if rebuild => return Err(error),
        Err(error) => {
            // Neither staged nor final output exists. Leave both input catalog
            // entries live so ordinary sealing can proceed after this error.
            abandon(connection, directory, intent)?;
            return Err(error);
        }
    };
    if rebuild {
        fs::remove_file(&stage)?;
    }
    let target = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&stage)?;
    format::write_compaction(
        target,
        [first, second],
        &intent.first.file,
        &intent.second.file,
        intent.writer_version,
    )?;
    let artifact = format::validate_version(&stage, intent.row_count(), intent.writer_version)?;
    OpenOptions::new().write(true).open(&stage)?.sync_all()?;
    let updated = connection.execute(
        "UPDATE ingestion_archive_compaction_intent SET byte_size = ?1, checksum = ?2
         WHERE singleton = 1 AND replacement_id = ?3",
        params![artifact.size, artifact.checksum, intent.replacement_id],
    )?;
    if updated != 1 {
        return Err(SealError::InconsistentState);
    }
    publish(&stage, &published, directory)?;
    Ok(artifact)
}

enum Output {
    Missing,
    Verified(Artifact),
    InvalidRegular,
    InvalidPath,
}

fn inspect_output(path: &Path, expected: Option<&Artifact>) -> Result<Output, SealError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => metadata,
        Ok(_) => return Ok(Output::InvalidPath),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Output::Missing),
        Err(error) => return Err(error.into()),
    };
    let Some(expected) = expected.filter(|artifact| artifact.size == metadata.len()) else {
        return Ok(Output::InvalidRegular);
    };

    // The receipt was recorded only after checking the footer. Comparing all
    // recorded bytes proves this is that artifact. I/O errors leave the
    // intent intact so recovery can retry once the filesystem is readable.
    let checksum = blake3::Hasher::new()
        .update_reader(File::open(path)?.take(expected.size.saturating_add(1)))?
        .finalize()
        .to_hex()
        .to_string();
    if checksum != expected.checksum {
        return Ok(Output::InvalidRegular);
    }
    Ok(Output::Verified(Artifact {
        size: metadata.len(),
        checksum,
    }))
}

fn abandon(connection: &Connection, directory: &Path, intent: &Intent) -> Result<(), SealError> {
    sync_directory(directory)?;
    let cleared = connection.execute(
        "DELETE FROM ingestion_archive_compaction_intent
         WHERE singleton = 1 AND replacement_id = ?1",
        [intent.replacement_id],
    )?;
    if cleared != 1 {
        return Err(SealError::InconsistentState);
    }
    Ok(())
}

fn open_inputs(directory: &Path, intent: &Intent) -> Result<[File; 2], SealError> {
    let open = |source: &Source| {
        let path = directory.join(&source.file.name);
        let expected = Artifact {
            size: source.file.byte_size,
            checksum: source.file.blake3.clone(),
        };
        let metadata = regular_metadata(&path)?.ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, "compaction input is missing")
        })?;
        verify_file(
            &path,
            metadata.len(),
            &expected,
            source.file.row_count,
            source.writer_version,
        )?;
        Ok::<_, SealError>(File::open(path)?)
    };
    Ok([open(&intent.first)?, open(&intent.second)?])
}

fn regular_metadata(path: &Path) -> Result<Option<fs::Metadata>, SealError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata)),
        Ok(_) => Err(SealError::InconsistentState),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn verify_file(
    path: &Path,
    size: u64,
    expected: &Artifact,
    rows: i64,
    writer_version: i64,
) -> Result<Artifact, SealError> {
    if size != expected.size {
        return Err(SealError::InconsistentState);
    }
    let artifact = format::validate_version(path, rows, writer_version)?;
    if &artifact != expected {
        return Err(SealError::InconsistentState);
    }
    Ok(artifact)
}

fn publish(stage: &Path, published: &Path, directory: &Path) -> Result<(), SealError> {
    OpenOptions::new().write(true).open(stage)?.sync_all()?;
    fs::rename(stage, published)?;
    sync_directory(directory)?;
    Ok(())
}

fn commit_replacement(
    connection: &mut Connection,
    intent: &Intent,
    artifact: Artifact,
    now: i64,
) -> Result<ArchivedFile, SealError> {
    let replacement = intent.archived_file(artifact);
    let bytes = intent.byte_count();
    let deadline = now
        .checked_add(ARCHIVE_RETIREMENT_GRACE_MS)
        .ok_or(SealError::InconsistentState)?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    // The replacement carries older journal sequences. Catalog id and
    // last_sequence are set to the reserved publication id for this already
    // reclaimed file. Actual source sequences remain in Parquet and lineage.
    transaction.execute(
        "INSERT INTO ingestion_archive_files
         (id, last_sequence, app_id, signal, schema_version, row_count, byte_count,
          min_received_at, max_received_at, byte_size, checksum, reclaimed, category, received_utc_day)
         VALUES (?1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 1, ?11, ?12)",
        params![
            replacement.id, replacement.app_id, replacement.signal, intent.writer_version,
            replacement.row_count, bytes, replacement.min_received_at_unix_ms,
            replacement.max_received_at_unix_ms, replacement.byte_size, replacement.blake3,
            replacement.category, replacement.received_utc_day,
        ],
    )?;
    let revision: i64 = transaction.query_row(
        "INSERT INTO ingestion_archive_app_revisions (app_id, revision) VALUES (?1, 1)
         ON CONFLICT (app_id) DO UPDATE SET revision = revision + 1 RETURNING revision",
        [&replacement.app_id],
        |row| row.get(0),
    )?;
    let marked = transaction.execute(
        "UPDATE ingestion_archive_files SET retired_revision = ?1, delete_after_unix_ms = ?2
         WHERE id IN (?3, ?4) AND app_id = ?5 AND retired_revision IS NULL AND reclaimed = 1",
        params![
            revision,
            deadline,
            intent.first.file.id,
            intent.second.file.id,
            replacement.app_id
        ],
    )?;
    if marked != 2 {
        return Err(SealError::InconsistentState);
    }
    transaction.execute(
        "INSERT INTO ingestion_archive_replacements (replacement_id, input_id) VALUES (?1, ?2), (?1, ?3)",
        params![replacement.id, intent.first.file.id, intent.second.file.id],
    )?;
    let cleared = transaction.execute(
        "DELETE FROM ingestion_archive_compaction_intent WHERE singleton = 1 AND replacement_id = ?1",
        [replacement.id],
    )?;
    if cleared != 1 {
        return Err(SealError::InconsistentState);
    }
    transaction.commit()?;
    Ok(replacement)
}

#[cfg(test)]
mod tests;
