use super::{read_archived_file, ArchivedFile, Journal};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

const LEASE_TTL_MS: i64 = 15 * 60 * 1000;
const MAX_APP_LEASES: i64 = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArchiveLease {
    pub through_id: i64,
    pub revision: i64,
    pub expires_at_unix_ms: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveLeaseAcquire {
    Acquired(ArchiveLease),
    Capacity,
    TokenConflict,
}

#[derive(Debug, Eq, PartialEq)]
pub enum ArchiveLeaseRead<T> {
    MissingLease,
    Found { lease: ArchiveLease, value: T },
}

pub(super) fn initialize(connection: &Connection) -> rusqlite::Result<()> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS ingestion_archive_read_leases (
             app_id TEXT NOT NULL,
             token_hash BLOB NOT NULL CHECK (length(token_hash) = 32),
             through_id INTEGER NOT NULL CHECK (through_id >= 0),
             revision INTEGER NOT NULL CHECK (revision >= 0),
             expires_at_unix_ms INTEGER NOT NULL CHECK (expires_at_unix_ms > 0),
             PRIMARY KEY (app_id, token_hash)
         ) STRICT;
         CREATE INDEX IF NOT EXISTS ingestion_archive_read_leases_app_expiry
             ON ingestion_archive_read_leases (app_id, expires_at_unix_ms);",
    )
}

impl Journal {
    /// Capture the application's historical high-water mark and retirement
    /// revision in the same transaction that reserves the lease. The caller
    /// supplies a random lowercase hexadecimal token and authorizes app access.
    pub fn acquire_archive_lease(
        &mut self,
        app_id: &str,
        token: &str,
        now_unix_ms: i64,
    ) -> rusqlite::Result<ArchiveLeaseAcquire> {
        let hash = token_hash(token)?;
        if now_unix_ms < 0 {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let expires_at_unix_ms = now_unix_ms
            .checked_add(LEASE_TTL_MS)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "DELETE FROM ingestion_archive_read_leases WHERE app_id = ?1 AND expires_at_unix_ms <= ?2",
            params![app_id, now_unix_ms],
        )?;
        let (live, duplicate): (i64, bool) = transaction.query_row(
            "SELECT count(*), coalesce(max(token_hash = ?2), 0)
             FROM ingestion_archive_read_leases WHERE app_id = ?1",
            params![app_id, hash.as_bytes().as_slice()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let outcome = if duplicate {
            ArchiveLeaseAcquire::TokenConflict
        } else if live >= MAX_APP_LEASES {
            ArchiveLeaseAcquire::Capacity
        } else {
            let (through_id, revision) = transaction.query_row(
                "SELECT
                     coalesce((SELECT max(id) FROM ingestion_archive_files WHERE app_id = ?1), 0),
                     coalesce((SELECT revision FROM ingestion_archive_app_revisions WHERE app_id = ?1), 0)",
                [app_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let lease = ArchiveLease {
                through_id,
                revision,
                expires_at_unix_ms,
            };
            transaction.execute(
                "INSERT INTO ingestion_archive_read_leases
                     (app_id, token_hash, through_id, revision, expires_at_unix_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    app_id,
                    hash.as_bytes().as_slice(),
                    through_id,
                    revision,
                    expires_at_unix_ms
                ],
            )?;
            ArchiveLeaseAcquire::Acquired(lease)
        };
        transaction.commit()?;
        Ok(outcome)
    }

    /// List archives that were visible when the app-scoped lease was acquired.
    pub fn archive_page_under_lease(
        &self,
        app_id: &str,
        token: &str,
        after_id: i64,
        limit: u32,
        now_unix_ms: i64,
    ) -> rusqlite::Result<ArchiveLeaseRead<Vec<ArchivedFile>>> {
        if after_id < 0 {
            return Err(rusqlite::Error::InvalidQuery);
        }
        self.read_under_lease(app_id, token, now_unix_ms, |connection, lease| {
            let mut statement = connection.prepare_cached(
                "SELECT id, app_id, signal, row_count, min_received_at, max_received_at, byte_size, checksum, category, received_utc_day
                 FROM ingestion_archive_files
                 WHERE app_id = ?1 AND id > ?2 AND id <= ?3
                 AND (retired_revision IS NULL OR retired_revision > ?4)
                 AND physically_deleted_at_unix_ms IS NULL ORDER BY id LIMIT ?5",
            )?;
            let rows = statement.query_map(
                params![app_id, after_id, lease.through_id, lease.revision, limit.min(1000)],
                read_archived_file,
            )?;
            rows.collect()
        })
    }

    /// Check a file against the same snapshot used for leased listing.
    pub fn archive_file_under_lease(
        &self,
        app_id: &str,
        token: &str,
        id: i64,
        now_unix_ms: i64,
    ) -> rusqlite::Result<ArchiveLeaseRead<Option<ArchivedFile>>> {
        self.read_under_lease(app_id, token, now_unix_ms, |connection, lease| {
            connection
                .query_row(
                    "SELECT id, app_id, signal, row_count, min_received_at, max_received_at, byte_size, checksum, category, received_utc_day
                     FROM ingestion_archive_files
                     WHERE app_id = ?1 AND id = ?2 AND id <= ?3
                     AND (retired_revision IS NULL OR retired_revision > ?4)
                     AND physically_deleted_at_unix_ms IS NULL",
                    params![app_id, id, lease.through_id, lease.revision],
                    read_archived_file,
                )
                .optional()
        })
    }

    /// Release only a lease scoped to this application and token.
    pub fn release_archive_lease(&mut self, app_id: &str, token: &str) -> rusqlite::Result<bool> {
        let hash = token_hash(token)?;
        Ok(self.connection.execute(
            "DELETE FROM ingestion_archive_read_leases WHERE app_id = ?1 AND token_hash = ?2",
            params![app_id, hash.as_bytes().as_slice()],
        )? == 1)
    }

    fn read_under_lease<T>(
        &self,
        app_id: &str,
        token: &str,
        now_unix_ms: i64,
        read: impl FnOnce(&Connection, ArchiveLease) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<ArchiveLeaseRead<T>> {
        let hash = token_hash(token)?;
        if now_unix_ms < 0 {
            return Err(rusqlite::Error::InvalidQuery);
        }
        // The metadata lookup and lease validation are one read snapshot.
        let transaction = self.connection.unchecked_transaction()?;
        let lease = transaction
            .query_row(
                "SELECT through_id, revision, expires_at_unix_ms FROM ingestion_archive_read_leases
                 WHERE app_id = ?1 AND token_hash = ?2 AND expires_at_unix_ms > ?3",
                params![app_id, hash.as_bytes().as_slice(), now_unix_ms],
                |row| {
                    Ok(ArchiveLease {
                        through_id: row.get(0)?,
                        revision: row.get(1)?,
                        expires_at_unix_ms: row.get(2)?,
                    })
                },
            )
            .optional()?;
        let outcome = match lease {
            Some(lease) => ArchiveLeaseRead::Found {
                lease,
                value: read(&transaction, lease)?,
            },
            None => ArchiveLeaseRead::MissingLease,
        };
        transaction.commit()?;
        Ok(outcome)
    }
}

fn token_hash(token: &str) -> rusqlite::Result<blake3::Hash> {
    if token.len() != 64
        || !token
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(blake3::hash(token.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::JournalLimits;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    const NOW: i64 = 20;
    const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const SECOND_TOKEN: &str = "f123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const LIMITS: JournalLimits = JournalLimits {
        max_rows: 10,
        max_bytes: 4096,
    };

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
            let time = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "telemetry-archive-leases-{}-{time}-{sequence}",
                std::process::id()
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn journal(&self) -> Journal {
            Journal::open(self.0.join("journal.sqlite"), LIMITS).unwrap()
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn register(journal: &Journal, id: i64, app: &str, received: i64) {
        journal
            .connection
            .execute(
                "INSERT INTO ingestion_archive_files
                 (id, last_sequence, app_id, signal, schema_version, row_count, byte_count,
                  min_received_at, max_received_at, byte_size, checksum, reclaimed)
             VALUES (?1, ?1, ?2, 'logs', 1, 1, 16, ?3, ?3, 32, 'test', 1)",
                params![id, app, received],
            )
            .unwrap();
    }

    fn lease_ids(result: ArchiveLeaseRead<Vec<ArchivedFile>>) -> Vec<i64> {
        let ArchiveLeaseRead::Found { value, .. } = result else {
            panic!("expected an active lease");
        };
        value.into_iter().map(|file| file.id).collect()
    }

    #[test]
    fn lease_survives_reopen_pins_retirements_and_excludes_later_publications() {
        let directory = TestDirectory::new();
        let lease = ArchiveLease {
            through_id: 3,
            revision: 0,
            expires_at_unix_ms: NOW + LEASE_TTL_MS,
        };
        {
            let mut journal = directory.journal();
            register(&journal, 1, "app", 10);
            register(&journal, 2, "other", 10);
            register(&journal, 3, "app", 12);
            assert_eq!(
                journal.acquire_archive_lease("app", TOKEN, NOW).unwrap(),
                ArchiveLeaseAcquire::Acquired(lease)
            );
        }

        let mut writer = directory.journal();
        assert_eq!(
            writer
                .retire_app_archives("app", Some(11), &Default::default(), NOW + 1, 10)
                .unwrap(),
            1
        );
        register(&writer, 4, "app", 13);
        assert!(matches!(
            writer
                .acquire_archive_lease("app", SECOND_TOKEN, NOW + 1)
                .unwrap(),
            ArchiveLeaseAcquire::Acquired(ArchiveLease {
                through_id: 4,
                revision: 1,
                ..
            })
        ));
        let reader = directory.journal();
        let old_page = reader
            .archive_page_under_lease("app", TOKEN, 0, 10, NOW + 2)
            .unwrap();
        assert!(
            matches!(old_page, ArchiveLeaseRead::Found { lease: current, .. } if current == lease)
        );
        assert_eq!(lease_ids(old_page), [1, 3]);
        assert_eq!(
            lease_ids(
                reader
                    .archive_page_under_lease("app", TOKEN, 1, 1, NOW + 2)
                    .unwrap()
            ),
            [3]
        );
        assert_eq!(
            lease_ids(
                reader
                    .archive_page_under_lease("app", SECOND_TOKEN, 0, 10, NOW + 2)
                    .unwrap()
            ),
            [3, 4]
        );
        for id in [2, 4] {
            assert_eq!(
                reader
                    .archive_file_under_lease("app", TOKEN, id, NOW + 2)
                    .unwrap(),
                ArchiveLeaseRead::Found { lease, value: None },
            );
        }
        assert!(matches!(
            reader
                .archive_file_under_lease("app", TOKEN, 1, NOW + 2)
                .unwrap(),
            ArchiveLeaseRead::Found {
                value: Some(ArchivedFile { id: 1, .. }),
                ..
            },
        ));
        assert_eq!(
            reader
                .archive_file_under_lease("other", TOKEN, 1, NOW + 2)
                .unwrap(),
            ArchiveLeaseRead::MissingLease,
        );

        // At its exclusive expiry the old lease gives no access. Files
        // marked physically deleted are also excluded independently.
        assert_eq!(
            reader
                .archive_file_under_lease("app", TOKEN, 1, lease.expires_at_unix_ms)
                .unwrap(),
            ArchiveLeaseRead::MissingLease,
        );
        writer.connection.execute(
            "UPDATE ingestion_archive_files SET physically_deleted_at_unix_ms = ?1 WHERE id = 1",
            [lease.expires_at_unix_ms],
        ).unwrap();
        assert_eq!(
            lease_ids(
                reader
                    .archive_page_under_lease("app", TOKEN, 0, 10, NOW + 3)
                    .unwrap()
            ),
            [3]
        );
    }

    #[test]
    fn lease_limits_are_fixed_scoped_and_reusable_after_release_or_expiry() {
        let directory = TestDirectory::new();
        let mut journal = directory.journal();
        for index in 0..MAX_APP_LEASES {
            let token = format!("{index:064x}");
            assert!(matches!(
                journal.acquire_archive_lease("app", &token, NOW).unwrap(),
                ArchiveLeaseAcquire::Acquired(_)
            ));
        }
        let first = format!("{:064x}", 0);
        assert_eq!(
            journal
                .acquire_archive_lease("app", &first, NOW + 1)
                .unwrap(),
            ArchiveLeaseAcquire::TokenConflict,
        );
        assert_eq!(
            journal
                .acquire_archive_lease("app", TOKEN, NOW + 1)
                .unwrap(),
            ArchiveLeaseAcquire::Capacity,
        );
        assert!(!journal.release_archive_lease("other", &first).unwrap());
        assert!(matches!(
            journal.acquire_archive_lease("other", &first, NOW).unwrap(),
            ArchiveLeaseAcquire::Acquired(_)
        ));
        assert!(journal.release_archive_lease("app", &first).unwrap());
        assert_eq!(
            journal
                .archive_page_under_lease("app", &first, 0, 10, NOW)
                .unwrap(),
            ArchiveLeaseRead::MissingLease,
        );
        assert!(matches!(
            journal
                .acquire_archive_lease("app", TOKEN, NOW + 1)
                .unwrap(),
            ArchiveLeaseAcquire::Acquired(_)
        ));
        assert!(matches!(
            journal
                .acquire_archive_lease("app", SECOND_TOKEN, NOW + LEASE_TTL_MS)
                .unwrap(),
            ArchiveLeaseAcquire::Acquired(_)
        ));
        assert_eq!(
            journal.acquire_archive_lease("app", &TOKEN.to_uppercase(), NOW),
            Err(rusqlite::Error::InvalidQuery),
        );
        assert_eq!(
            journal.acquire_archive_lease("app", TOKEN, i64::MAX),
            Err(rusqlite::Error::InvalidQuery),
        );
        let count: i64 = journal
            .connection
            .query_row(
                "SELECT count(*) FROM ingestion_archive_read_leases WHERE app_id = 'app'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 2);
    }
}
