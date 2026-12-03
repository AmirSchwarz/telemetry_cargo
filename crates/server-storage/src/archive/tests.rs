use super::*;
use crate::{AppendOutcome, JournalLimits, Record, Signal};
use parquet::basic::Compression;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const LIMITS: JournalLimits = JournalLimits {
    max_rows: 8,
    max_bytes: 4096,
};
const SEAL: SealLimits = SealLimits {
    max_rows: 8,
    max_bytes: 4096,
};
const LOG: &str = r#"{"app_id":"a","app_version":"1.0","sdk_version":"0.1.0","platform":"linux","schema_version":1,"occurred_at_unix_nano":1700000000000000000,"category":"error","event_type":"capture_error","severity_number":17,"event_id":"123","error_code":"sample"}"#;

struct TestArchive(PathBuf);

impl TestArchive {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "telemetry-sealer-{}-{nanos}-{id}",
            std::process::id()
        ));
        fs::create_dir(&directory).unwrap();
        fs::create_dir(directory.join("archive")).unwrap();
        Self(directory)
    }

    fn journal(&self) -> Journal {
        Journal::open(self.0.join("journal.sqlite"), LIMITS).unwrap()
    }

    fn directory(&self) -> PathBuf {
        self.0.join("archive")
    }
}

impl Drop for TestArchive {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn append(journal: &mut Journal, app_id: &str, payload: &str, key: Option<&[u8]>) -> AppendOutcome {
    journal
        .append(
            app_id,
            Signal::Logs,
            10,
            &[Record {
                payload,
                delivery_key: key,
            }],
        )
        .unwrap()
}

fn process(journal: &mut Journal) -> usize {
    journal
        .process_pending(8, |_, _| Ok::<_, rusqlite::Error>(()))
        .unwrap()
}

fn journal_usage(journal: &Journal) -> (i64, i64) {
    journal
        .connection
        .query_row(
            "SELECT row_count, byte_count FROM ingestion_usage WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

fn catalog_without_reclaim(
    connection: &mut Connection,
    selection: &Selection,
    artifact: &Artifact,
) {
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    catalog(&transaction, selection, artifact).unwrap();
    transaction.commit().unwrap();
}

#[test]
fn processing_and_marker_rollback_together() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    journal
        .connection
        .execute_batch("CREATE TABLE effects (seq INTEGER PRIMARY KEY)")
        .unwrap();
    append(&mut journal, "a", LOG, Some(b"key"));
    append(&mut journal, "a", "{}", None);
    assert_eq!(journal.seal_next(&archive.directory(), SEAL).unwrap(), None);

    let result = journal.process_pending(8, |transaction, record| {
        assert_eq!(record.app_id, "a");
        assert_eq!(record.signal, Signal::Logs);
        assert_eq!(record.received_at_unix_ms, 10);
        if record.payload == "{}" {
            return Err(rusqlite::Error::InvalidQuery);
        }
        transaction.execute("INSERT INTO effects VALUES (?1)", [record.sequence])?;
        Ok(())
    });
    assert!(matches!(result, Err(rusqlite::Error::InvalidQuery)));
    let effects: i64 = journal
        .connection
        .query_row("SELECT count(*) FROM effects", [], |row| row.get(0))
        .unwrap();
    assert_eq!(effects, 0);
    assert_eq!(journal.seal_next(&archive.directory(), SEAL).unwrap(), None);
    assert_eq!(process(&mut journal), 2);
    assert_eq!(process(&mut journal), 0);
}

#[test]
fn round_trips_common_fields_and_preserves_delivery_keys_after_reclaim() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", LOG, Some(b"key"));
    append(&mut journal, "b", "{}", None);
    append(&mut journal, "a", "{}", None);
    assert_eq!(process(&mut journal), 3);
    let sealed = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(sealed.app_id, "a");
    assert_eq!(sealed.signal, "logs");
    assert_eq!(sealed.row_count, 2);
    assert_eq!(sealed.id, 1);
    assert_eq!(journal_usage(&journal), (1, 3));

    let stored = archive.directory().join(sealed.name);
    let reader = SerializedFileReader::new(File::open(&stored).unwrap()).unwrap();
    assert_eq!(fs::metadata(&stored).unwrap().len(), sealed.byte_size);
    assert_eq!(
        format::validate(&stored, 2).unwrap().checksum,
        sealed.blake3
    );
    assert!(matches!(
        reader.metadata().row_group(0).column(0).compression(),
        Compression::ZSTD(_),
    ));
    let mut rows = reader.get_row_iter(None).unwrap();
    let row = rows.next().unwrap().unwrap();
    assert_eq!(row.get_long(0).unwrap(), 1);
    assert_eq!(row.get_string(1).unwrap(), "a");
    assert_eq!(row.get_timestamp_millis(3).unwrap(), 10);
    assert_eq!(row.get_string(4).unwrap(), "1.0");
    assert_eq!(row.get_uint(7).unwrap(), 1);
    assert_eq!(row.get_ulong(8).unwrap(), 1_700_000_000_000_000_000);
    assert_eq!(row.get_ubyte(11).unwrap(), 17);
    assert_eq!(row.get_string(13).unwrap(), LOG);
    let row = rows.next().unwrap().unwrap();
    assert_eq!(row.get_long(0).unwrap(), 3);
    assert_eq!(row.get_string(13).unwrap(), "{}");
    assert!(rows.next().is_none());

    assert_eq!(
        append(&mut journal, "a", "{}", Some(b"key")),
        AppendOutcome {
            inserted: 0,
            duplicates: 1
        }
    );
    let second = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(second.id, 2);
    assert_eq!(second.app_id, "b");
    assert_eq!(journal_usage(&journal), (0, 0));
    assert_eq!(journal.seal_next(&archive.directory(), SEAL).unwrap(), None);
}

#[test]
fn replays_persisted_selection_after_partial_temp_write() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", "{}", None);
    assert_eq!(process(&mut journal), 1);
    let intent = claim(&mut journal.connection, SEAL, i64::MAX)
        .unwrap()
        .unwrap();
    let staged = archive.directory().join(intent.selection.stage_name());
    fs::write(&staged, b"partial file").unwrap();
    drop(journal);

    let mut journal = archive.journal();
    append(&mut journal, "a", LOG, None);
    assert_eq!(process(&mut journal), 1);
    let sealed = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(sealed.row_count, 1);
    assert!(!staged.exists());
    let second = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(second.id, 2);
}

#[test]
fn verifies_renamed_file_against_intent_before_catalog_commit() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", LOG, Some(b"key"));
    process(&mut journal);
    let intent = claim(&mut journal.connection, SEAL, i64::MAX)
        .unwrap()
        .unwrap();
    let artifact = ensure_published(&journal.connection, &archive.directory(), &intent).unwrap();
    let stored = archive.directory().join(intent.selection.file_name());
    let original = fs::read(&stored).unwrap();
    let mut file = OpenOptions::new().write(true).open(&stored).unwrap();
    file.seek(SeekFrom::Start(8)).unwrap();
    file.write_all(&[original[8] ^ 1]).unwrap();
    drop(file);
    drop(journal);

    let mut journal = archive.journal();
    assert!(matches!(
        journal.seal_next(&archive.directory(), SEAL),
        Err(SealError::InconsistentState)
    ));
    assert_eq!(journal_usage(&journal).0, 1);
    assert_eq!(journal.archive_snapshot("a").unwrap(), 0);
    fs::write(stored, original).unwrap();
    let sealed = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(sealed.blake3, artifact.checksum);
    assert_eq!(journal_usage(&journal), (0, 0));
}

#[test]
fn rolls_back_catalog_and_retries_durable_file_when_reclaim_fails() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", LOG, Some(b"key"));
    append(&mut journal, "a", LOG, None);
    assert_eq!(process(&mut journal), 2);
    let initial_usage = journal_usage(&journal);
    journal
        .connection
        .execute_batch(
            "CREATE TEMP TRIGGER fail_reclaim BEFORE UPDATE OF payload ON ingestion_journal
             WHEN NEW.payload = '' BEGIN SELECT RAISE(ABORT, 'fixture reclaim error'); END;",
        )
        .unwrap();

    assert!(matches!(
        journal.seal_next(&archive.directory(), SEAL),
        Err(SealError::Sqlite(_))
    ));
    assert_eq!(journal.archive_snapshot("a").unwrap(), 0);
    assert_eq!(journal_usage(&journal), initial_usage);
    let intact_rows: usize = journal
        .connection
        .query_row(
            "SELECT count(*) FROM ingestion_journal WHERE payload = ?1 AND archive_file_id IS NULL",
            [LOG],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(intact_rows, 2);

    // A lower watermark cannot find new work. The claimed intent survived.
    let intent = claim(&mut journal.connection, SEAL, 0).unwrap().unwrap();
    let artifact = intent.artifact.unwrap();
    let path = archive.directory().join(intent.selection.file_name());
    let bytes = fs::read(&path).unwrap();
    journal
        .connection
        .execute_batch("DROP TRIGGER fail_reclaim;")
        .unwrap();
    drop(journal);
    let mut journal = archive.journal();
    let sealed = journal
        .seal_next_through(&archive.directory(), SEAL, 0)
        .unwrap()
        .unwrap();
    assert_eq!(sealed.id, intent.selection.first);
    assert_eq!(sealed.row_count, 2);
    assert_eq!(sealed.blake3, artifact.checksum);
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert_eq!(journal_usage(&journal), (0, 0));
    assert_eq!(append(&mut journal, "a", LOG, Some(b"key")).duplicates, 1);
    assert_eq!(journal.seal_next(&archive.directory(), SEAL).unwrap(), None);
}

#[test]
fn published_catalog_survives_restart_before_reclaim() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", LOG, Some(b"key"));
    process(&mut journal);
    let intent = claim(&mut journal.connection, SEAL, i64::MAX)
        .unwrap()
        .unwrap();
    let artifact = ensure_published(&journal.connection, &archive.directory(), &intent).unwrap();
    catalog_without_reclaim(&mut journal.connection, &intent.selection, &artifact);
    let original_id = intent.selection.first;
    let stored = archive.directory().join(intent.selection.file_name());
    let moved = archive.0.join("file-held");
    fs::rename(&stored, &moved).unwrap();
    drop(journal);

    let mut journal = archive.journal();
    assert!(
        matches!(journal.seal_next(&archive.directory(), SEAL), Err(SealError::Io(error)) if error.kind() == io::ErrorKind::NotFound)
    );
    assert_eq!(journal_usage(&journal).0, 1);
    assert_eq!(journal.archive_snapshot("a").unwrap(), original_id);
    fs::rename(moved, stored).unwrap();
    let sealed = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(sealed.id, original_id);
    assert_eq!(journal_usage(&journal), (0, 0));
    assert_eq!(journal.seal_next(&archive.directory(), SEAL).unwrap(), None);
}

#[test]
fn catalog_snapshot_is_bounded_and_app_scoped() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", LOG, None);
    append(&mut journal, "b", "{}", None);
    append(&mut journal, "a", "{}", None);
    process(&mut journal);
    let single = SealLimits {
        max_rows: 1,
        ..SEAL
    };
    let first = journal
        .seal_next(&archive.directory(), single)
        .unwrap()
        .unwrap();
    let snapshot = journal.archive_snapshot("a").unwrap();
    assert_eq!(snapshot, first.id);
    let other = journal
        .seal_next(&archive.directory(), single)
        .unwrap()
        .unwrap();
    let new = journal
        .seal_next(&archive.directory(), single)
        .unwrap()
        .unwrap();

    assert!(first.id < other.id && other.id < new.id);
    assert_eq!(journal.archive_snapshot("missing").unwrap(), 0);
    assert_eq!(journal.archive_snapshot("a").unwrap(), new.id);
    assert_eq!(journal.archived_file("a", other.id).unwrap(), None);
    assert_eq!(journal.archived_file("b", other.id).unwrap(), Some(other));
    assert_eq!(
        journal.archive_page("a", 0, snapshot, 10).unwrap(),
        vec![first.clone()]
    );
    assert_eq!(
        journal.archive_page("a", first.id, new.id, 10).unwrap(),
        vec![new.clone()]
    );
    assert_eq!(
        journal.archive_page("a", 0, new.id, 1).unwrap(),
        vec![first]
    );
}

#[test]
fn existing_journal_migrates_without_losing_accepted_rows() {
    let archive = TestArchive::new();
    let path = archive.0.join("journal.sqlite");
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch(include_str!("../journal.sql"))
        .unwrap();
    connection
        .execute(
            "INSERT INTO ingestion_journal (app_id, signal, received_at_unix_ms, payload)
         VALUES ('a', 'logs', 10, '{}')",
            [],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE ingestion_usage SET row_count = 1, byte_count = 3",
            [],
        )
        .unwrap();
    drop(connection);
    let mut journal = archive.journal();
    assert_eq!(process(&mut journal), 1);
    assert_eq!(
        journal
            .seal_next(&archive.directory(), SEAL)
            .unwrap()
            .unwrap()
            .id,
        1
    );
    assert_eq!(journal_usage(&journal), (0, 0));
}

#[test]
fn lock_and_directory_binding_guard_the_archive() {
    let archive = TestArchive::new();
    let directory = archive.directory();
    let mut journal = archive.journal();
    let lock = lock_directory(&directory).unwrap();
    assert!(matches!(
        journal.seal_next(&directory, SEAL),
        Err(SealError::Busy)
    ));
    drop(lock);
    assert_eq!(journal.seal_next(&directory, SEAL).unwrap(), None);
    assert!(matches!(
        journal.seal_next(&archive.0, SEAL),
        Err(SealError::DirectoryMismatch)
    ));
}

#[test]
fn refuses_a_row_above_the_configured_sealing_batch_limit() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", LOG, Some(b"key"));
    process(&mut journal);
    let too_small = SealLimits {
        max_bytes: 32,
        ..SEAL
    };
    assert!(matches!(
        journal.seal_next(&archive.directory(), too_small),
        Err(SealError::RowOverLimit)
    ));
    assert_eq!(journal_usage(&journal).0, 1);
    assert!(journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .is_some());
}

#[test]
fn prune_delivery_markers_waits_for_reclaim_and_expires_bounded_old_keys() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    for (app, received_at, key) in [
        ("a", 9, b"oldest".as_slice()),
        ("a", 10, b"old".as_slice()),
        ("a", 11, b"exact-cutoff".as_slice()),
        ("a", 12, b"recent".as_slice()),
        ("b", 9, b"still-pending".as_slice()),
    ] {
        journal
            .append(
                app,
                Signal::Logs,
                received_at,
                &[Record {
                    payload: "{}",
                    delivery_key: Some(key),
                }],
            )
            .unwrap();
    }
    process(&mut journal);
    let intent = claim(&mut journal.connection, SEAL, i64::MAX)
        .unwrap()
        .unwrap();
    let artifact = ensure_published(&journal.connection, &archive.directory(), &intent).unwrap();
    catalog_without_reclaim(&mut journal.connection, &intent.selection, &artifact);
    let horizon = std::time::Duration::from_millis(100);
    assert_eq!(journal.prune_delivery_markers(111, horizon, 1).unwrap(), 0);

    reclaim(&mut journal.connection, &intent.selection).unwrap();
    assert_eq!(journal.prune_delivery_markers(111, horizon, 0).unwrap(), 0);
    assert_eq!(journal.prune_delivery_markers(111, horizon, 1).unwrap(), 1);
    let first = append(&mut journal, "a", "{}", Some(b"oldest"));
    assert_eq!(
        first,
        AppendOutcome {
            inserted: 1,
            duplicates: 0
        }
    );
    assert_eq!(append(&mut journal, "a", "{}", Some(b"old")).duplicates, 1);
    let pending_usage = journal_usage(&journal);
    drop(journal);

    let mut journal = archive.journal();
    assert_eq!(
        journal.prune_delivery_markers(111, horizon, 100).unwrap(),
        1
    );
    assert_eq!(
        journal.prune_delivery_markers(111, horizon, 100).unwrap(),
        0
    );
    assert_eq!(journal_usage(&journal), pending_usage);
    assert_eq!(
        append(&mut journal, "a", "{}", Some(b"exact-cutoff")).duplicates,
        1
    );
    assert_eq!(
        append(&mut journal, "a", "{}", Some(b"recent")).duplicates,
        1
    );
    assert_eq!(
        append(&mut journal, "b", "{}", Some(b"still-pending")).duplicates,
        1
    );
    assert_eq!(append(&mut journal, "a", "{}", Some(b"old")).inserted, 1);
    let catalog_entry = journal
        .archived_file("a", intent.selection.first)
        .unwrap()
        .unwrap();
    assert_eq!(catalog_entry.blake3, artifact.checksum);
    assert!(archive.directory().join(catalog_entry.name).is_file());
}

#[test]
fn retirement_invalidates_only_affected_snapshots_and_respects_latest_receipt() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    for (app, signal, received_at) in [
        ("a", Signal::Logs, 1),
        ("b", Signal::Logs, 1),
        ("a", Signal::Logs, 10),
        ("a", Signal::Metrics, 7),
    ] {
        journal
            .append(
                app,
                signal,
                received_at,
                &[Record {
                    payload: "{}",
                    delivery_key: None,
                }],
            )
            .unwrap();
    }
    process(&mut journal);
    let oldest_a = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    let file_b = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    let newest_a = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(oldest_a.max_received_at_unix_ms, 10);
    let (a_watermark, a_revision) = journal.archive_manifest_snapshot("a").unwrap();
    let (b_watermark, b_revision) = journal.archive_manifest_snapshot("b").unwrap();
    assert_eq!(
        journal
            .archive_page_at_revision("a", 0, a_watermark, 1, a_revision)
            .unwrap(),
        Some(vec![oldest_a.clone()])
    );

    assert_eq!(journal.retire_archives(10, 1000, 1).unwrap(), 1);
    assert_eq!(
        journal.archive_manifest_snapshot("a").unwrap(),
        (a_watermark, a_revision)
    );
    assert_eq!(
        journal.archive_manifest_snapshot("b").unwrap(),
        (b_watermark, b_revision + 1)
    );
    assert_eq!(
        journal
            .archive_page_at_revision("b", 0, b_watermark, 100, b_revision)
            .unwrap(),
        None
    );
    assert_eq!(
        journal.archive_page("b", 0, b_watermark, 100).unwrap(),
        vec![]
    );
    assert_eq!(
        journal.archived_file_at("b", file_b.id, 1000).unwrap(),
        Some(file_b)
    );

    assert_eq!(journal.retire_archives(11, 1000, 100).unwrap(), 2);
    assert_eq!(
        journal.archive_manifest_snapshot("a").unwrap(),
        (a_watermark, a_revision + 1)
    );
    assert_eq!(journal.archive_snapshot("a").unwrap(), newest_a.id);
    assert_eq!(journal.archive_revision("other").unwrap(), 0);
    assert_eq!(
        journal
            .archive_page_at_revision("a", 0, a_watermark, 100, a_revision)
            .unwrap(),
        None
    );
    assert_eq!(
        journal
            .archive_page_at_revision("a", 0, a_watermark, 100, a_revision + 1)
            .unwrap(),
        Some(vec![])
    );
}

#[test]
fn cleanup_grace_persists_and_interrupted_removal_retries_without_losing_tombstone() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", "{}", Some(b"key"));
    process(&mut journal);
    let file = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    let path = archive.directory().join(&file.name);
    assert_eq!(journal.retire_archives(11, 1_000, 1).unwrap(), 1);
    drop(journal);

    let mut journal = archive.journal();
    let deadline = 301_000;
    assert_eq!(journal.archive_revision("a").unwrap(), 1);
    assert_eq!(
        journal
            .archived_file_at("a", file.id, deadline - 1)
            .unwrap(),
        Some(file.clone()),
    );
    assert_eq!(
        journal
            .cleanup_retired_archives(&archive.directory(), deadline - 1, 1)
            .unwrap(),
        0
    );
    assert!(path.is_file());
    assert_eq!(
        journal.archived_file_at("a", file.id, deadline).unwrap(),
        None
    );

    // Reproduce a process exit after unlink but before its SQLite receipt.
    fs::remove_file(&path).unwrap();
    drop(journal);
    let mut journal = archive.journal();
    assert_eq!(
        journal
            .cleanup_retired_archives(&archive.directory(), deadline, 1)
            .unwrap(),
        1
    );
    assert_eq!(
        journal
            .cleanup_retired_archives(&archive.directory(), deadline, 1)
            .unwrap(),
        0
    );
    assert_eq!(journal.archived_file("a", file.id).unwrap(), None);
    let receipt: (i64, i64, i64) = journal
        .connection
        .query_row(
            "SELECT retired_revision, delete_after_unix_ms, physically_deleted_at_unix_ms
         FROM ingestion_archive_files WHERE id = ?1",
            [file.id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(receipt, (1, deadline, deadline));
    assert_eq!(journal.archive_snapshot("a").unwrap(), file.id);
    assert_eq!(append(&mut journal, "a", "{}", Some(b"key")).duplicates, 1);
}

#[test]
fn cleanup_checks_bound_root_and_archive_content_before_removal() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", "{}", None);
    process(&mut journal);
    let file = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(journal.retire_archives(11, 0, 1).unwrap(), 1);
    assert!(matches!(
        journal.cleanup_retired_archives(&archive.0, 300_000, 1),
        Err(SealError::DirectoryMismatch)
    ));
    let path = archive.directory().join(&file.name);
    let original = fs::read(&path).unwrap();
    let mut changed = original.clone();
    changed[8] ^= 1;
    fs::write(&path, &changed).unwrap();
    assert!(matches!(
        journal.cleanup_retired_archives(&archive.directory(), 300_000, 1),
        Err(SealError::InconsistentState)
    ));
    assert_eq!(fs::read(&path).unwrap(), changed);
    assert_eq!(
        journal
            .cleanup_retired_archives(&archive.directory(), 300_000, 1)
            .unwrap(),
        0
    );

    #[cfg(unix)]
    {
        let substitute = archive.0.join("substitute.parquet");
        fs::rename(&path, &substitute).unwrap();
        fs::write(&substitute, &original).unwrap();
        std::os::unix::fs::symlink(&substitute, &path).unwrap();
        assert!(matches!(
            journal.cleanup_retired_archives(&archive.directory(), 360_000, 1),
            Err(SealError::InconsistentState)
        ));
        assert_eq!(fs::read(&substitute).unwrap(), original);
        fs::remove_file(&path).unwrap();
    }

    fs::write(&path, &original).unwrap();
    assert_eq!(
        journal
            .cleanup_retired_archives(&archive.directory(), 420_000, 1)
            .unwrap(),
        1
    );
    assert!(!path.exists());
}

#[test]
fn retirement_waits_for_journal_reclaim() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    append(&mut journal, "a", "{}", Some(b"key"));
    process(&mut journal);
    let intent = claim(&mut journal.connection, SEAL, i64::MAX)
        .unwrap()
        .unwrap();
    let artifact = ensure_published(&journal.connection, &archive.directory(), &intent).unwrap();
    catalog_without_reclaim(&mut journal.connection, &intent.selection, &artifact);
    assert_eq!(journal.retire_archives(11, 0, 100).unwrap(), 0);
    reclaim(&mut journal.connection, &intent.selection).unwrap();
    assert_eq!(journal.retire_archives(10, 0, 100).unwrap(), 0);
    assert_eq!(journal.retire_archives(11, 0, 100).unwrap(), 1);
}

#[test]
fn seal_isolates_interleaved_categories_received_days_apps_and_signals() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    let diagnostics = r#"{"category":"diagnostics","occurred_at_unix_nano":172800000000000}"#;
    let performance = r#"{"category":"performance"}"#;
    let usage = r#"{"category":"usage_aggregate"}"#;
    for (app, signal, received_at, payload) in [
        ("a", Signal::Logs, 0, diagnostics),
        ("a", Signal::Logs, 9, performance),
        ("b", Signal::Logs, 9, diagnostics),
        ("a", Signal::Logs, 86_400_000, diagnostics),
        ("a", Signal::Metrics, 9, diagnostics),
        ("a", Signal::Logs, 86_399_999, diagnostics),
        ("a", Signal::Logs, -1, usage),
        ("a", Signal::Logs, 9, r#"{"category":"../../../outside"}"#),
    ] {
        journal
            .append(
                app,
                signal,
                received_at,
                &[Record {
                    payload,
                    delivery_key: None,
                }],
            )
            .unwrap();
    }
    assert_eq!(process(&mut journal), 8);

    let first = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(first.id, 1);
    assert_eq!(first.row_count, 2);
    assert_eq!(first.category.as_deref(), Some("diagnostics"));
    assert_eq!(first.received_utc_day, Some(0));
    assert_eq!(first.min_received_at_unix_ms, 0);
    assert_eq!(first.max_received_at_unix_ms, 86_399_999);
    assert_eq!(first.name, "archive-00000000000000000001.parquet");
    let stored = archive.directory().join(&first.name);
    let reader = SerializedFileReader::new(File::open(stored).unwrap()).unwrap();
    let sequences = reader
        .get_row_iter(None)
        .unwrap()
        .map(|row| row.unwrap().get_long(0).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(sequences, vec![1, 6]);
    assert_eq!(journal_usage(&journal).0, 6);
    assert_eq!(journal.archived_file("a", first.id).unwrap(), Some(first));

    for (id, app, signal, category, day) in [
        (2, "a", "logs", "performance", 0),
        (3, "b", "logs", "diagnostics", 0),
        (4, "a", "logs", "diagnostics", 1),
        (5, "a", "metrics", "diagnostics", 0),
        (7, "a", "logs", "usage_aggregate", -1),
        (8, "a", "logs", "unclassified", 0),
    ] {
        let file = journal
            .seal_next(&archive.directory(), SEAL)
            .unwrap()
            .unwrap();
        assert_eq!(
            (file.id, file.app_id.as_str(), file.signal.as_str()),
            (id, app, signal)
        );
        assert_eq!(file.category.as_deref(), Some(category));
        assert_eq!(file.received_utc_day, Some(day));
        assert_eq!(file.row_count, 1);
    }
    assert_eq!(journal_usage(&journal), (0, 0));
    assert_eq!(journal.seal_next(&archive.directory(), SEAL).unwrap(), None);
}

#[test]
fn legacy_catalog_and_intent_migrate_without_rewriting_ranges() {
    let archive = TestArchive::new();
    let path = archive.0.join("journal.sqlite");
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch(include_str!("../journal.sql"))
        .unwrap();
    connection
        .execute_batch(include_str!("../archive.sql"))
        .unwrap();
    crate::processing::initialize(&connection).unwrap();
    connection.execute_batch(
        r#"ALTER TABLE ingestion_journal ADD COLUMN archive_file_id INTEGER;
         INSERT INTO ingestion_archive_files
         (id, last_sequence, app_id, signal, schema_version, row_count, byte_count,
          min_received_at, max_received_at, byte_size, checksum, reclaimed)
         VALUES (1, 1, 'a', 'logs', 1, 1, 3, 0, 0, 1, 'old', 1);
         INSERT INTO ingestion_journal
         (sequence, app_id, signal, received_at_unix_ms, payload, processed) VALUES
         (2, 'a', 'logs', 1, '{"category":"diagnostics"}', 1),
         (3, 'b', 'logs', 1, '{}', 1),
         (4, 'a', 'logs', 86400000, '{"category":"performance"}', 1);
         UPDATE ingestion_usage
         SET row_count = 3, byte_count = (SELECT sum(length(app_id) + length(payload)) FROM ingestion_journal);
         INSERT INTO ingestion_archive_intent
         (singleton, first_sequence, last_sequence, app_id, signal, row_count, byte_count,
          min_received_at, max_received_at)
         VALUES (1, 2, 4, 'a', 'logs', 2,
                 (SELECT sum(length(app_id) + length(payload)) FROM ingestion_journal WHERE app_id = 'a'),
                 1, 86400000);"#,
    ).unwrap();
    drop(connection);
    fs::write(
        archive
            .directory()
            .join(".archive-00000000000000000002.tmp"),
        b"incomplete",
    )
    .unwrap();

    let mut journal = archive.journal();
    let preexisting = journal.archived_file("a", 1).unwrap().unwrap();
    assert_eq!(
        (preexisting.category, preexisting.received_utc_day),
        (None, None)
    );
    assert_eq!(preexisting.name, "archive-00000000000000000001.parquet");
    let resumed = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(resumed.id, 2);
    assert_eq!(resumed.row_count, 2);
    assert_eq!((resumed.category, resumed.received_utc_day), (None, None));
    let reader =
        SerializedFileReader::new(File::open(archive.directory().join(&resumed.name)).unwrap())
            .unwrap();
    let sequences = reader
        .get_row_iter(None)
        .unwrap()
        .map(|row| row.unwrap().get_long(0).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(sequences, vec![2, 4]);
    assert_eq!(journal_usage(&journal), (1, 3));
    let next = journal
        .seal_next(&archive.directory(), SEAL)
        .unwrap()
        .unwrap();
    assert_eq!(next.id, 3);
    assert_eq!(next.app_id, "b");
    assert_eq!(next.category.as_deref(), Some("unclassified"));
}

#[test]
fn failed_cleanup_is_deferred_without_blocking_healthy_retirees() {
    let archive = TestArchive::new();
    let mut journal = archive.journal();
    for _ in 0..3 {
        append(&mut journal, "a", "{}", None);
    }
    process(&mut journal);
    let single = SealLimits {
        max_rows: 1,
        ..SEAL
    };
    let files = (0..3)
        .map(|_| {
            journal
                .seal_next(&archive.directory(), single)
                .unwrap()
                .unwrap()
        })
        .collect::<Vec<_>>();
    let paths = files
        .iter()
        .map(|file| archive.directory().join(&file.name))
        .collect::<Vec<_>>();
    assert_eq!(journal.retire_archives(11, 0, 3).unwrap(), 3);
    let original = fs::read(&paths[0]).unwrap();
    let mut corrupt = original.clone();
    corrupt[8] ^= 1;
    fs::write(&paths[0], &corrupt).unwrap();

    assert!(matches!(
        journal.cleanup_retired_archives(&archive.directory(), 300_000, 2),
        Err(SealError::InconsistentState)
    ));
    assert_eq!(fs::read(&paths[0]).unwrap(), corrupt);
    assert!(!paths[1].exists());
    assert!(journal.archived_file("a", files[1].id).unwrap().is_none());
    assert!(paths[2].is_file());
    drop(journal);

    let mut journal = archive.journal();
    assert_eq!(
        journal
            .cleanup_retired_archives(&archive.directory(), 300_000, 1)
            .unwrap(),
        1
    );
    assert!(!paths[2].exists());
    assert_eq!(fs::read(&paths[0]).unwrap(), corrupt);
    fs::write(&paths[0], original).unwrap();
    assert_eq!(
        journal
            .cleanup_retired_archives(&archive.directory(), 359_999, 1)
            .unwrap(),
        0
    );
    assert_eq!(
        journal
            .cleanup_retired_archives(&archive.directory(), 360_000, 1)
            .unwrap(),
        1
    );
    assert!(!paths[0].exists());
}
