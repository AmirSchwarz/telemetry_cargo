use super::{
    bind_directory, format, lock_directory, read_archive_page, read_archived_file, sync_directory,
    ArchivedFile, Journal, SealError, ARCHIVE_RETIREMENT_GRACE_MS,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::collections::HashMap;
use std::fs;
use std::io;
use std::num::NonZeroU64;
use std::path::Path;

const MAX_RETIRE_ROWS: u32 = 1024;
const MAX_CLEANUP_ROWS: u32 = 32;
const CLEANUP_RETRY_MS: i64 = 60 * 1000;

pub(super) fn initialize(connection: &Connection) -> rusqlite::Result<()> {
    for (column, migration) in [
        (
            "retired_revision",
            "ALTER TABLE ingestion_archive_files ADD COLUMN retired_revision
             INTEGER CHECK (retired_revision > 0)",
        ),
        (
            "delete_after_unix_ms",
            "ALTER TABLE ingestion_archive_files ADD COLUMN delete_after_unix_ms INTEGER",
        ),
        (
            "physically_deleted_at_unix_ms",
            "ALTER TABLE ingestion_archive_files ADD COLUMN physically_deleted_at_unix_ms INTEGER",
        ),
        (
            "cleanup_retry_after_unix_ms",
            "ALTER TABLE ingestion_archive_files ADD COLUMN cleanup_retry_after_unix_ms INTEGER",
        ),
    ] {
        let exists: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('ingestion_archive_files') WHERE name = ?1)",
            [column],
            |row| row.get(0),
        )?;
        if !exists {
            connection.execute_batch(migration)?;
        }
    }

    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS ingestion_archive_app_revisions (
             app_id TEXT PRIMARY KEY,
             revision INTEGER NOT NULL CHECK (revision > 0)
         ) STRICT;
         CREATE INDEX IF NOT EXISTS ingestion_archive_files_live_page
             ON ingestion_archive_files (app_id, id) WHERE retired_revision IS NULL;
         CREATE INDEX IF NOT EXISTS ingestion_archive_files_retirement_candidates
             ON ingestion_archive_files (max_received_at, id)
             WHERE reclaimed = 1 AND retired_revision IS NULL;
         CREATE INDEX IF NOT EXISTS ingestion_archive_files_cleanup_schedule
             ON ingestion_archive_files (coalesce(cleanup_retry_after_unix_ms, delete_after_unix_ms), id)
             WHERE retired_revision IS NOT NULL AND physically_deleted_at_unix_ms IS NULL;",
    )
}

impl Journal {
    pub fn archive_revision(&self, app_id: &str) -> rusqlite::Result<i64> {
        archive_revision(&self.connection, app_id)
    }

    /// Capture the historical publication high-water mark and current
    /// retirement revision for a consistent manifest traversal.
    pub fn archive_manifest_snapshot(&self, app_id: &str) -> rusqlite::Result<(i64, i64)> {
        self.connection.query_row(
            "SELECT
                 coalesce((SELECT max(id) FROM ingestion_archive_files WHERE app_id = ?1), 0),
                 coalesce((SELECT revision FROM ingestion_archive_app_revisions WHERE app_id = ?1), 0)",
            [app_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
    }

    /// Validate the revision and read a page in the same SQLite snapshot.
    /// A mismatch requires restarting pagination with a fresh manifest.
    pub fn archive_page_at_revision(
        &self,
        app_id: &str,
        after_id: i64,
        through_id: i64,
        limit: u32,
        revision: i64,
    ) -> rusqlite::Result<Option<Vec<ArchivedFile>>> {
        let transaction = self.connection.unchecked_transaction()?;
        if archive_revision(&transaction, app_id)? != revision {
            return Ok(None);
        }
        let page = read_archive_page(&transaction, app_id, after_id, through_id, limit)?;
        transaction.commit()?;
        Ok(Some(page))
    }

    /// Allow a new download of an active file or a recently retired file.
    /// A retiree remains downloadable up to its persisted grace deadline.
    pub fn archived_file_at(
        &self,
        app_id: &str,
        id: i64,
        now_unix_ms: i64,
    ) -> rusqlite::Result<Option<ArchivedFile>> {
        self.connection
            .query_row(
                "SELECT id, app_id, signal, row_count, min_received_at, max_received_at, byte_size, checksum, category, received_utc_day
                 FROM ingestion_archive_files WHERE app_id = ?1 AND id = ?2
                 AND physically_deleted_at_unix_ms IS NULL
                 AND (retired_revision IS NULL OR delete_after_unix_ms > ?3)",
                params![app_id, id, now_unix_ms],
                read_archived_file,
            )
            .optional()
    }

    /// Hide fully reclaimed files whose latest server receipt is strictly older
    /// than the cutoff. Every affected app gets one new retirement revision.
    /// The batch has a 1,024-row ceiling and grants five minutes of download grace.
    pub fn retire_archives(
        &mut self,
        received_before_unix_ms: i64,
        now_unix_ms: i64,
        limit: u32,
    ) -> rusqlite::Result<usize> {
        self.retire_archives_with_policy(
            None,
            Some(received_before_unix_ms),
            &std::collections::BTreeMap::new(),
            now_unix_ms,
            limit,
        )
    }

    /// Retire this application's files using a category cutoff when present,
    /// otherwise the app/global cutoff. Legacy mixed files have no category.
    pub fn retire_app_archives(
        &mut self,
        app_id: &str,
        default_cutoff: Option<i64>,
        category_cutoffs: &std::collections::BTreeMap<String, i64>,
        now_unix_ms: i64,
        limit: u32,
    ) -> rusqlite::Result<usize> {
        self.retire_archives_with_policy(
            Some(app_id),
            default_cutoff,
            category_cutoffs,
            now_unix_ms,
            limit,
        )
    }

    fn retire_archives_with_policy(
        &mut self,
        app_id: Option<&str>,
        default_cutoff: Option<i64>,
        category_cutoffs: &std::collections::BTreeMap<String, i64>,
        now_unix_ms: i64,
        limit: u32,
    ) -> rusqlite::Result<usize> {
        let Some(latest_cutoff) = category_cutoffs
            .values()
            .copied()
            .chain(default_cutoff)
            .max()
        else {
            return Ok(0);
        };
        let categories =
            serde_json::to_string(category_cutoffs).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let limit = limit.min(MAX_RETIRE_ROWS);
        if limit == 0 {
            return Ok(0);
        }
        let delete_after = now_unix_ms
            .checked_add(ARCHIVE_RETIREMENT_GRACE_MS)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let candidates = {
            let mut select = transaction.prepare_cached(
                "SELECT archive.id, archive.app_id FROM ingestion_archive_files AS archive
                 WHERE archive.reclaimed = 1 AND archive.retired_revision IS NULL
                 AND archive.max_received_at < ?1 AND (?2 IS NULL OR archive.app_id = ?2)
                 AND NOT EXISTS (
                     SELECT 1 FROM ingestion_archive_compaction_intent AS intent
                     WHERE archive.id IN (intent.first_input_id, intent.second_input_id)
                 )
                 AND archive.max_received_at < coalesce(
                     (SELECT value FROM json_each(?3) WHERE key = archive.category), ?4
                 )
                 ORDER BY archive.max_received_at, archive.id LIMIT ?5",
            )?;
            let rows = select.query_map(
                params![latest_cutoff, app_id, categories, default_cutoff, limit],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        schedule_retirements(&transaction, &candidates, delete_after)?;
        transaction.commit()?;
        Ok(candidates.len())
    }

    /// Schedule the globally oldest eligible archives until their recorded
    /// size covers the measured quota excess, or the batch limit is reached.
    /// Existing retirements awaiting physical removal, including deferred retries,
    /// count toward the requested bytes. The caller must explicitly enable
    /// quota eviction and supply excess from a fresh disk measurement.
    pub fn retire_archives_for_quota(
        &mut self,
        measured_excess_bytes: u64,
        now_unix_ms: i64,
        limit: u32,
    ) -> rusqlite::Result<usize> {
        let limit = limit.min(MAX_RETIRE_ROWS);
        if measured_excess_bytes == 0 || limit == 0 {
            return Ok(0);
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut remaining = measured_excess_bytes;
        {
            let mut scheduled = transaction.prepare_cached(
                "SELECT byte_size FROM ingestion_archive_files
                 WHERE retired_revision IS NOT NULL AND physically_deleted_at_unix_ms IS NULL",
            )?;
            let mut rows = scheduled.query([])?;
            while let Some(row) = rows.next()? {
                remaining = remaining.saturating_sub(row.get::<_, u64>(0)?);
                if remaining == 0 {
                    return Ok(0);
                }
            }
        }
        let retired =
            retire_quota_candidates(&transaction, remaining, now_unix_ms, limit, None, None)?;
        transaction.commit()?;
        Ok(retired)
    }

    /// Apply an explicit app or category budget to bytes in the live Parquet
    /// catalog. Shared journal, staging and SQLite bytes use the global budget.
    pub fn retire_archives_for_scoped_quota(
        &mut self,
        app_id: &str,
        category: Option<&str>,
        quota: NonZeroU64,
        now_unix_ms: i64,
        limit: u32,
    ) -> rusqlite::Result<usize> {
        let limit = limit.min(MAX_RETIRE_ROWS);
        if limit == 0 {
            return Ok(0);
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let bytes: u64 = transaction.query_row(
            "SELECT COALESCE(SUM(byte_size), 0) FROM ingestion_archive_files
             WHERE app_id = ?1 AND retired_revision IS NULL
             AND (?2 IS NULL OR category = ?2)",
            params![app_id, category],
            |row| row.get(0),
        )?;
        let quota = u128::from(quota.get());
        if u128::from(bytes) * 100 < quota * 90 {
            return Ok(0);
        }
        let excess = bytes - (quota * 80 / 100) as u64;
        let retired = retire_quota_candidates(
            &transaction,
            excess,
            now_unix_ms,
            limit,
            Some(app_id),
            category,
        )?;
        transaction.commit()?;
        Ok(retired)
    }

    /// Remove retired files after their grace period, then sync the archive
    /// directory and persist cleanup receipts. A missing file counts as a
    /// completed removal after a crash. A per-file failure defers its next
    /// attempt, and the batch reports the first error after committing progress.
    pub fn cleanup_retired_archives(
        &mut self,
        directory: &Path,
        now_unix_ms: i64,
        limit: u32,
    ) -> Result<usize, SealError> {
        let limit = limit.min(MAX_CLEANUP_ROWS);
        if limit == 0 {
            return Ok(0);
        }
        let directory = directory.canonicalize()?;
        let _lock = lock_directory(&directory)?;
        bind_directory(&self.connection, &directory)?;

        let files = {
            let mut select = self.connection.prepare_cached(
                "SELECT id, app_id, signal, row_count, min_received_at, max_received_at, byte_size, checksum, category, received_utc_day
                 FROM ingestion_archive_files AS archive WHERE archive.retired_revision IS NOT NULL
                 AND archive.physically_deleted_at_unix_ms IS NULL AND archive.delete_after_unix_ms <= ?1
                 AND coalesce(archive.cleanup_retry_after_unix_ms, archive.delete_after_unix_ms) <= ?1
                 AND NOT EXISTS (
                     SELECT 1 FROM ingestion_archive_read_leases AS lease
                     WHERE lease.app_id = archive.app_id AND lease.through_id >= archive.id
                     AND lease.revision < archive.retired_revision AND lease.expires_at_unix_ms > ?1
                 )
                 ORDER BY coalesce(cleanup_retry_after_unix_ms, delete_after_unix_ms), id LIMIT ?2",
            )?;
            let rows = select.query_map(params![now_unix_ms, limit], read_archived_file)?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        if files.is_empty() {
            return Ok(0);
        }

        let outcomes: Vec<_> = files
            .into_iter()
            .map(|file| (file.id, remove_retired_file(&directory, &file)))
            .collect();
        if outcomes.iter().any(|(_, outcome)| outcome.is_ok()) {
            sync_directory(&directory)?;
        }

        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut removed = 0;
        let mut first_error = None;
        let retry_after = now_unix_ms.saturating_add(CLEANUP_RETRY_MS);
        {
            let mut receipt = transaction.prepare_cached(
                "UPDATE ingestion_archive_files SET physically_deleted_at_unix_ms = ?1,
                 cleanup_retry_after_unix_ms = ?2
                 WHERE id = ?3 AND retired_revision IS NOT NULL
                 AND physically_deleted_at_unix_ms IS NULL AND delete_after_unix_ms <= ?4
                 AND coalesce(cleanup_retry_after_unix_ms, delete_after_unix_ms) <= ?4",
            )?;
            for (id, outcome) in outcomes {
                let (removed_at, retry_at) = match outcome {
                    Ok(()) => {
                        removed += 1;
                        (Some(now_unix_ms), None)
                    }
                    Err(error) => {
                        first_error.get_or_insert(error);
                        (None, Some(retry_after))
                    }
                };
                if receipt.execute(params![removed_at, retry_at, id, now_unix_ms])? != 1 {
                    return Err(SealError::InconsistentState);
                }
            }
        }
        transaction.commit()?;
        first_error.map_or(Ok(removed), Err)
    }
}

fn retire_quota_candidates(
    transaction: &Transaction<'_>,
    mut remaining_bytes: u64,
    now_unix_ms: i64,
    limit: u32,
    app_id: Option<&str>,
    category: Option<&str>,
) -> rusqlite::Result<usize> {
    let candidates = {
        let mut select = transaction.prepare_cached(
            "SELECT archive.id, archive.app_id, archive.byte_size
             FROM ingestion_archive_files AS archive
             WHERE archive.reclaimed = 1 AND archive.retired_revision IS NULL
             AND (?3 IS NULL OR archive.app_id = ?3)
             AND (?4 IS NULL OR archive.category = ?4)
             AND NOT EXISTS (
                 SELECT 1 FROM ingestion_archive_compaction_intent AS intent
                 WHERE archive.id IN (intent.first_input_id, intent.second_input_id)
             )
             AND NOT EXISTS (
                 SELECT 1 FROM ingestion_archive_read_leases AS lease
                 WHERE lease.app_id = archive.app_id AND lease.through_id >= archive.id
                 AND lease.expires_at_unix_ms > ?1
             )
             ORDER BY archive.max_received_at, archive.id LIMIT ?2",
        )?;
        let mut rows = select.query(params![now_unix_ms, limit, app_id, category])?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next()? {
            candidates.push((row.get(0)?, row.get(1)?));
            remaining_bytes = remaining_bytes.saturating_sub(row.get::<_, u64>(2)?);
            if remaining_bytes == 0 {
                break;
            }
        }
        candidates
    };
    let delete_after = now_unix_ms
        .checked_add(ARCHIVE_RETIREMENT_GRACE_MS)
        .ok_or(rusqlite::Error::InvalidQuery)?;
    schedule_retirements(transaction, &candidates, delete_after)?;
    Ok(candidates.len())
}

fn schedule_retirements(
    transaction: &Transaction<'_>,
    candidates: &[(i64, String)],
    delete_after: i64,
) -> rusqlite::Result<()> {
    let mut revisions: HashMap<&str, i64> = HashMap::new();
    for (id, app_id) in candidates {
        use std::collections::hash_map::Entry;
        let revision = match revisions.entry(app_id) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => *entry.insert(transaction.query_row(
                "INSERT INTO ingestion_archive_app_revisions (app_id, revision) VALUES (?1, 1)
                 ON CONFLICT (app_id) DO UPDATE SET revision = revision + 1 RETURNING revision",
                [app_id],
                |row| row.get(0),
            )?),
        };
        transaction.execute(
            "UPDATE ingestion_archive_files
             SET retired_revision = ?1, delete_after_unix_ms = ?2 WHERE id = ?3",
            params![revision, delete_after, id],
        )?;
    }
    Ok(())
}

fn archive_revision(connection: &Connection, app_id: &str) -> rusqlite::Result<i64> {
    connection.query_row(
        "SELECT coalesce((SELECT revision FROM ingestion_archive_app_revisions WHERE app_id = ?1), 0)",
        [app_id],
        |row| row.get(0),
    )
}

fn remove_retired_file(directory: &Path, file: &ArchivedFile) -> Result<(), SealError> {
    // The basename was reconstructed from a catalog integer, never input.
    let path = directory.join(&file.name);
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if !metadata.is_file() || metadata.len() != file.byte_size {
        return Err(SealError::InconsistentState);
    }
    let artifact = format::validate(&path, file.row_count)?;
    if artifact.size != file.byte_size || artifact.checksum != file.blake3 {
        return Err(SealError::InconsistentState);
    }
    fs::remove_file(path)?;
    Ok(())
}

#[cfg(test)]
mod tests;
