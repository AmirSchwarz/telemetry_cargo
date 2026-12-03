use super::*;
use crate::{JournalLimits, Record, Signal};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

const SEAL: SealLimits = SealLimits {
    max_rows: 1,
    max_bytes: 4096,
};
const COMPACT: SealLimits = SealLimits {
    max_rows: 8,
    max_bytes: 8192,
};
const DIAGNOSTICS: &str = r#"{"category":"diagnostics","event_type":"error","severity_number":17}"#;
const PERFORMANCE: &str = r#"{"category":"performance","event_type":"frame_time"}"#;

struct Fixture {
    root: PathBuf,
    archives: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "telemetry-compact-{}-{nanos}-{id}",
            std::process::id()
        ));
        let archives = root.join("archives");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&archives).unwrap();
        Self { root, archives }
    }

    fn journal(&self) -> Journal {
        Journal::open(
            self.root.join("journal.sqlite"),
            JournalLimits {
                max_rows: 32,
                max_bytes: 16384,
            },
        )
        .unwrap()
    }

    fn seal(&self, journal: &mut Journal) -> ArchivedFile {
        journal.seal_next(&self.archives, SEAL).unwrap().unwrap()
    }

    fn rows(&self, file: &ArchivedFile) -> Vec<(i64, String)> {
        let reader =
            SerializedFileReader::new(File::open(self.archives.join(&file.name)).unwrap()).unwrap();
        reader
            .get_row_iter(None)
            .unwrap()
            .map(|row| {
                let row = row.unwrap();
                (
                    row.get_long(0).unwrap(),
                    row.get_string(13).unwrap().clone(),
                )
            })
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn append(journal: &mut Journal, app: &str, payload: &str, key: Option<&[u8]>) {
    journal
        .append(
            app,
            Signal::Logs,
            20,
            &[Record {
                payload,
                delivery_key: key,
            }],
        )
        .unwrap();
}

fn process(journal: &mut Journal) {
    journal
        .process_pending(8, |_, _| Ok::<_, rusqlite::Error>(()))
        .unwrap();
}

#[test]
fn compacts_one_partition_with_atomic_manifest_change_and_lineage() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    append(&mut journal, "a", DIAGNOSTICS, Some(b"key"));
    append(&mut journal, "a", PERFORMANCE, None);
    append(&mut journal, "a", DIAGNOSTICS, None);
    process(&mut journal);
    let first = fixture.seal(&mut journal);
    let unrelated = fixture.seal(&mut journal);
    let second = fixture.seal(&mut journal);

    let (before, rev) = journal.archive_manifest_snapshot("a").unwrap();
    assert_eq!(journal.compact_next(&fixture.archives, SEAL).unwrap(), None);
    let replacement = journal
        .compact_next(&fixture.archives, COMPACT)
        .unwrap()
        .unwrap();
    assert_eq!(replacement.id, 4);
    assert_eq!(replacement.row_count, 2);
    assert_eq!(replacement.category, first.category);
    assert_eq!(replacement.received_utc_day, first.received_utc_day);
    assert_eq!(
        fixture.rows(&replacement),
        vec![(1, DIAGNOSTICS.to_owned()), (3, DIAGNOSTICS.to_owned())]
    );
    assert_eq!(
        journal.archive_manifest_snapshot("a").unwrap(),
        (4, rev + 1)
    );
    assert_eq!(
        journal
            .archive_page_at_revision("a", 0, before, 100, rev)
            .unwrap(),
        None
    );
    assert_eq!(
        journal
            .archive_page_at_revision("a", 0, 4, 100, rev + 1)
            .unwrap(),
        Some(vec![unrelated, replacement.clone()]),
    );
    let (deadline, inputs): (i64, String) = journal
        .connection
        .query_row(
            "SELECT max(files.delete_after_unix_ms), group_concat(lineage.input_id, ',')
         FROM ingestion_archive_replacements AS lineage
         JOIN ingestion_archive_files AS files ON files.id = lineage.input_id
         WHERE lineage.replacement_id = ?1 ORDER BY lineage.input_id",
            [replacement.id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(inputs, "1,3");
    assert_eq!(
        journal
            .archived_file_at("a", first.id, deadline - 1)
            .unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        journal.archived_file_at("a", second.id, deadline).unwrap(),
        None
    );
    assert!(fixture.archives.join(&second.name).is_file());

    assert_eq!(
        journal
            .cleanup_retired_archives(&fixture.archives, deadline - 1, 10)
            .unwrap(),
        0
    );
    assert_eq!(
        journal
            .cleanup_retired_archives(&fixture.archives, deadline, 10)
            .unwrap(),
        2
    );
    assert!(!fixture.archives.join(first.name).exists());
    assert!(!fixture.archives.join(second.name).exists());
    let duplicate = journal
        .append(
            "a",
            Signal::Logs,
            21,
            &[Record {
                payload: DIAGNOSTICS,
                delivery_key: Some(b"key"),
            }],
        )
        .unwrap();
    assert_eq!(duplicate.duplicates, 1);
    assert_eq!(journal.archive_snapshot("a").unwrap(), 4);
}

#[test]
fn recompaction_merges_sequence_order_even_when_input_archive_ids_differ() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    for _ in 0..3 {
        append(&mut journal, "a", DIAGNOSTICS, None);
    }
    process(&mut journal);
    for _ in 0..3 {
        fixture.seal(&mut journal);
    }
    let first = journal
        .compact_next(&fixture.archives, COMPACT)
        .unwrap()
        .unwrap();
    assert_eq!(first.id, 4);
    let second = journal
        .compact_next(&fixture.archives, COMPACT)
        .unwrap()
        .unwrap();
    assert_eq!(second.id, 5);
    assert_eq!(
        fixture
            .rows(&second)
            .into_iter()
            .map(|(sequence, _)| sequence)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(journal.archive_revision("a").unwrap(), 2);
    assert_eq!(
        journal.compact_next(&fixture.archives, COMPACT).unwrap(),
        None
    );
}

#[test]
fn published_replacement_recovers_before_new_journal_seal_after_restart() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    for _ in 0..2 {
        append(&mut journal, "a", DIAGNOSTICS, None);
    }
    process(&mut journal);
    fixture.seal(&mut journal);
    fixture.seal(&mut journal);
    append(&mut journal, "a", PERFORMANCE, None);
    assert_eq!(
        journal.compact_next(&fixture.archives, COMPACT).unwrap(),
        None
    );
    process(&mut journal);
    fixture.seal(&mut journal);
    let id = reserve(&mut journal.connection, COMPACT).unwrap().unwrap();
    assert_eq!(id, 4);
    let intent = load(&journal.connection).unwrap().unwrap();
    let artifact = ensure_output(&journal.connection, &fixture.archives, &intent).unwrap();
    assert_eq!(journal.archive_snapshot("a").unwrap(), 3);
    drop(journal);

    let mut journal = fixture.journal();
    append(&mut journal, "a", PERFORMANCE, None);
    process(&mut journal);
    let recovered = fixture.seal(&mut journal);
    assert_eq!(recovered.id, 4);
    assert_eq!(recovered.blake3, artifact.checksum);
    assert_eq!(fixture.seal(&mut journal).id, 5);
    assert_eq!(journal.recover_compaction(&fixture.archives).unwrap(), None);
}

#[test]
fn bad_input_aborts_before_output_and_reserved_id_is_not_reused() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    for _ in 0..2 {
        append(&mut journal, "a", DIAGNOSTICS, None);
    }
    process(&mut journal);
    let first = fixture.seal(&mut journal);
    let second = fixture.seal(&mut journal);
    let id = reserve(&mut journal.connection, COMPACT).unwrap().unwrap();
    let intent = load(&journal.connection).unwrap().unwrap();
    let stage = fixture.archives.join(intent.stage_name());
    fs::write(&stage, b"incomplete unverified stage").unwrap();
    let path = fixture.archives.join(&second.name);
    let mut corrupt = fs::read(&path).unwrap();
    corrupt[8] ^= 1;
    fs::write(&path, corrupt).unwrap();

    assert!(matches!(
        journal.recover_compaction(&fixture.archives),
        Err(SealError::InconsistentState)
    ));
    assert!(load(&journal.connection).unwrap().is_none());
    assert!(!stage.exists());
    assert_eq!(journal.archive_manifest_snapshot("a").unwrap(), (2, 0));
    assert_eq!(
        journal.archive_page("a", 0, 2, 10).unwrap(),
        vec![first, second]
    );

    append(&mut journal, "a", PERFORMANCE, None);
    process(&mut journal);
    assert_eq!(fixture.seal(&mut journal).id, id + 1);
}

#[test]
fn mismatched_durable_stage_is_rebuilt_before_pending_journal_rows() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    for _ in 0..2 {
        append(&mut journal, "a", DIAGNOSTICS, None);
    }
    process(&mut journal);
    fixture.seal(&mut journal);
    fixture.seal(&mut journal);
    let reserved_id = reserve(&mut journal.connection, COMPACT).unwrap().unwrap();
    let intent = load(&journal.connection).unwrap().unwrap();
    let artifact = ensure_output(&journal.connection, &fixture.archives, &intent).unwrap();
    let final_path = fixture.archives.join(intent.file_name());
    let stage_path = fixture.archives.join(intent.stage_name());
    // Simulate recovery at the durable staged boundary before the rename.
    fs::rename(&final_path, &stage_path).unwrap();
    fs::write(&stage_path, b"not the persisted artifact").unwrap();
    drop(journal);

    let mut journal = fixture.journal();
    append(&mut journal, "a", PERFORMANCE, None);
    process(&mut journal);
    let replacement = fixture.seal(&mut journal);
    assert_eq!(replacement.id, reserved_id);
    assert_eq!(replacement.blake3, artifact.checksum);
    assert_eq!(
        fixture.rows(&replacement),
        vec![(1, DIAGNOSTICS.to_owned()), (2, DIAGNOSTICS.to_owned())]
    );
    assert!(final_path.is_file());
    assert!(!stage_path.exists());
    assert_eq!(fixture.seal(&mut journal).id, reserved_id + 1);
}

#[test]
fn bad_final_is_preserved_and_reserved_id_abandoned_only_with_valid_live_inputs() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    for _ in 0..2 {
        append(&mut journal, "a", DIAGNOSTICS, None);
    }
    process(&mut journal);
    let first = fixture.seal(&mut journal);
    let second = fixture.seal(&mut journal);
    let reserved_id = reserve(&mut journal.connection, COMPACT).unwrap().unwrap();
    let intent = load(&journal.connection).unwrap().unwrap();
    ensure_output(&journal.connection, &fixture.archives, &intent).unwrap();
    let final_path = fixture.archives.join(intent.file_name());
    let mut bad = fs::read(&final_path).unwrap();
    bad[8] ^= 1;
    fs::write(&final_path, &bad).unwrap();

    let input_path = fixture.archives.join(&second.name);
    let good_input = fs::read(&input_path).unwrap();
    fs::write(&input_path, b"unverifiable input").unwrap();
    drop(journal);

    let mut journal = fixture.journal();
    append(&mut journal, "a", PERFORMANCE, None);
    process(&mut journal);
    assert!(matches!(
        journal.seal_next(&fixture.archives, SEAL),
        Err(SealError::InconsistentState)
    ));
    assert!(load(&journal.connection).unwrap().is_some());
    assert_eq!(journal.archive_manifest_snapshot("a").unwrap(), (2, 0));
    fs::write(&input_path, good_input).unwrap();

    assert!(matches!(
        journal.seal_next(&fixture.archives, SEAL),
        Err(SealError::InconsistentState)
    ));
    assert!(load(&journal.connection).unwrap().is_none());
    assert_eq!(journal.archive_manifest_snapshot("a").unwrap(), (2, 0));
    assert_eq!(
        journal.archive_page("a", 0, 2, 10).unwrap(),
        vec![first, second]
    );

    let next = fixture.seal(&mut journal);
    assert_eq!(next.id, reserved_id + 1);
    assert_eq!(
        fixture.rows(&next),
        vec![(reserved_id + 1, PERFORMANCE.to_owned())]
    );
    assert!(journal.archived_file("a", reserved_id).unwrap().is_none());
    assert_eq!(fs::read(final_path).unwrap(), bad);
}
