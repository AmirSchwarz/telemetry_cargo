use super::*;
use crate::{ArchiveLeaseAcquire, JournalLimits, Record, SealLimits, Signal};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_LIMITS: JournalLimits = JournalLimits {
    max_rows: 16,
    max_bytes: 4096,
};
const SEAL: SealLimits = SealLimits {
    max_rows: 1,
    max_bytes: 4096,
};
const TOKEN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "telemetry-quota-{}-{nanos}-{id}",
            std::process::id()
        ));
        fs::create_dir(&root).unwrap();
        fs::create_dir(root.join("archive")).unwrap();
        Self(root)
    }

    fn journal(&self) -> Journal {
        Journal::open(self.0.join("journal.sqlite"), MAX_LIMITS).unwrap()
    }

    fn archive(&self) -> PathBuf {
        self.0.join("archive")
    }

    fn seal(&self, journal: &mut Journal, app_id: &str, received_at: i64) -> ArchivedFile {
        self.seal_payload(journal, app_id, received_at, "{}")
    }

    fn seal_payload(
        &self,
        journal: &mut Journal,
        app_id: &str,
        received_at: i64,
        payload: &str,
    ) -> ArchivedFile {
        journal
            .append(
                app_id,
                Signal::Logs,
                received_at,
                &[Record {
                    payload,
                    delivery_key: None,
                }],
            )
            .unwrap();
        journal
            .process_pending(16, |_, _| Ok::<_, rusqlite::Error>(()))
            .unwrap();
        journal.seal_next(&self.archive(), SEAL).unwrap().unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn scoped_quota_retires_only_the_requested_app_and_category() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    let diagnostics = r#"{"category":"diagnostics"}"#;
    let outside = fixture.seal_payload(&mut journal, "other", 1, diagnostics);
    let old = fixture.seal_payload(&mut journal, "app", 2, diagnostics);
    let recent = fixture.seal_payload(&mut journal, "app", 3, diagnostics);
    let general = fixture.seal(&mut journal, "app", 4);
    let limit = NonZeroU64::new(old.byte_size + recent.byte_size).unwrap();
    assert_eq!(
        journal
            .retire_archives_for_scoped_quota("app", Some("diagnostics"), limit, 10, 10)
            .unwrap(),
        1
    );
    assert_eq!(
        journal
            .retire_archives_for_scoped_quota("app", Some("diagnostics"), limit, 10, 10)
            .unwrap(),
        0
    );
    assert_eq!(
        journal.archive_page("app", 0, general.id, 10).unwrap(),
        vec![recent, general],
    );
    assert_eq!(
        journal.archive_page("other", 0, outside.id, 10).unwrap(),
        vec![outside],
    );
}

#[test]
fn quota_schedules_oldest_unleased_archives_and_persists_credit_across_restart() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    let second = fixture.seal(&mut journal, "other", 2);
    let first = fixture.seal(&mut journal, "leased", 1);
    let third = fixture.seal(&mut journal, "other", 3);
    assert!(matches!(
        journal.acquire_archive_lease("leased", TOKEN, 10).unwrap(),
        ArchiveLeaseAcquire::Acquired(_)
    ));

    assert_eq!(journal.retire_archives_for_quota(0, 10, 10).unwrap(), 0);
    assert_eq!(
        journal
            .retire_archives_for_quota(second.byte_size, 10, 0)
            .unwrap(),
        0
    );
    assert_eq!(
        journal
            .retire_archives_for_quota(second.byte_size, 10, 10)
            .unwrap(),
        1
    );
    assert_eq!(journal.archive_revision("other").unwrap(), 1);
    assert_eq!(journal.archive_revision("leased").unwrap(), 0);
    let (through, revision) = journal.archive_manifest_snapshot("other").unwrap();
    assert_eq!(
        journal
            .archive_page_at_revision("other", 0, through, 10, revision)
            .unwrap(),
        Some(vec![third]),
    );
    assert_eq!(
        journal.archived_file_at("other", second.id, 10).unwrap(),
        Some(second.clone())
    );
    assert_eq!(
        journal
            .cleanup_retired_archives(&fixture.archive(), ARCHIVE_RETIREMENT_GRACE_MS + 9, 10)
            .unwrap(),
        0
    );
    drop(journal);

    let mut journal = fixture.journal();
    assert!(journal.release_archive_lease("leased", TOKEN).unwrap());
    assert_eq!(
        journal
            .retire_archives_for_quota(second.byte_size, 11, 10)
            .unwrap(),
        0
    );
    assert_eq!(
        journal
            .retire_archives_for_quota(second.byte_size + 1, 11, 10)
            .unwrap(),
        1
    );
    assert_eq!(journal.archive_revision("leased").unwrap(), 1);
    assert_eq!(
        journal
            .retire_archives_for_quota(second.byte_size + first.byte_size, 11, 10)
            .unwrap(),
        0
    );
}

#[test]
fn quota_credits_deferred_cleanup_until_receipt_and_does_not_over_retire() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    let bad = fixture.seal(&mut journal, "app", 1);
    let good = fixture.seal(&mut journal, "app", 2);
    let survivor = fixture.seal(&mut journal, "app", 3);
    let bad_path = fixture.archive().join(&bad.name);
    let original = fs::read(&bad_path).unwrap();
    let mut corrupt = original.clone();
    corrupt.push(1);
    fs::write(&bad_path, &corrupt).unwrap();

    let goal = bad.byte_size + good.byte_size;
    assert_eq!(journal.retire_archives_for_quota(goal, 10, 1).unwrap(), 1);
    assert_eq!(journal.retire_archives_for_quota(goal, 10, 1).unwrap(), 1);
    let cleanup_at = ARCHIVE_RETIREMENT_GRACE_MS + 10;
    assert!(matches!(
        journal.cleanup_retired_archives(&fixture.archive(), cleanup_at, 10),
        Err(SealError::InconsistentState)
    ));
    assert_eq!(fs::read(&bad_path).unwrap(), corrupt);
    assert!(!fixture.archive().join(&good.name).exists());
    assert_eq!(
        journal
            .retire_archives_for_quota(bad.byte_size, cleanup_at, 10)
            .unwrap(),
        0
    );
    assert_eq!(
        journal.archive_page("app", 0, survivor.id, 10).unwrap(),
        vec![survivor.clone()]
    );

    fs::write(&bad_path, original).unwrap();
    assert_eq!(
        journal
            .cleanup_retired_archives(&fixture.archive(), cleanup_at + CLEANUP_RETRY_MS - 1, 10)
            .unwrap(),
        0
    );
    assert_eq!(
        journal
            .cleanup_retired_archives(&fixture.archive(), cleanup_at + CLEANUP_RETRY_MS, 10)
            .unwrap(),
        1
    );
    assert!(journal.archived_file("app", bad.id).unwrap().is_none());
    assert_eq!(
        journal
            .retire_archives_for_quota(1, cleanup_at + CLEANUP_RETRY_MS, 10)
            .unwrap(),
        1
    );
    assert_eq!(
        journal.archive_page("app", 0, survivor.id, 10).unwrap(),
        vec![]
    );
}

#[test]
fn quota_skips_compaction_inputs_and_catalog_rows_awaiting_reclaim() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    let first = fixture.seal(&mut journal, "app", 1);
    let second = fixture.seal(&mut journal, "app", 2);
    let unreclaimed = fixture.seal(&mut journal, "app", 3);
    let eligible = fixture.seal(&mut journal, "app", 4);
    journal
        .connection
        .execute(
            "INSERT INTO ingestion_archive_compaction_intent
         (singleton, replacement_id, first_input_id, second_input_id) VALUES (1, ?1, ?2, ?3)",
            params![eligible.id + 1, first.id, second.id],
        )
        .unwrap();
    journal
        .connection
        .execute(
            "UPDATE ingestion_archive_files SET reclaimed = 0 WHERE id = ?1",
            [unreclaimed.id],
        )
        .unwrap();

    assert_eq!(
        journal.retire_archives_for_quota(u64::MAX, 10, 10).unwrap(),
        1
    );
    assert_eq!(
        journal.archive_page("app", 0, eligible.id, 10).unwrap(),
        vec![first, second, unreclaimed]
    );
}
