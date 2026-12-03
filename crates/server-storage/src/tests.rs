use super::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const LIMITS: JournalLimits = JournalLimits {
    max_rows: 16,
    max_bytes: 4096,
};

struct TestDatabase(PathBuf);

impl TestDatabase {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "telemetry-journal-{}-{nanos}-{id}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        Self(directory)
    }

    fn path(&self) -> PathBuf {
        self.0.join("journal.sqlite")
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn record<'a>(payload: &'a str, delivery_key: Option<&'a [u8]>) -> Record<'a> {
    Record {
        payload,
        delivery_key,
    }
}

fn batch<'a>(
    app_id: &'a str,
    signal: Signal,
    received_at_unix_ms: i64,
    records: &'a [Record<'a>],
) -> AppendBatch<'a> {
    AppendBatch {
        app_id,
        signal,
        received_at_unix_ms,
        records,
    }
}

#[test]
fn ack_survives_reopen_with_wal_and_durable_dedup() {
    let database = TestDatabase::new();
    let mut journal = Journal::open(database.path(), LIMITS).unwrap();
    let mode: String = journal
        .connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .unwrap();
    let synchronous: i64 = journal
        .connection
        .pragma_query_value(None, "synchronous", |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "wal");
    assert_eq!(synchronous, 2);

    let original = record(r#"{"value":1}"#, Some(b"key"));
    assert_eq!(
        journal
            .append("app", Signal::Logs, 10, &[original])
            .unwrap(),
        AppendOutcome {
            inserted: 1,
            duplicates: 0
        }
    );
    // A second connection observes the committed row while the writer is open.
    let reader = Connection::open(database.path()).unwrap();
    let stored: (i64, i64, String) = reader
        .query_row(
            "SELECT sequence, received_at_unix_ms, payload FROM ingestion_journal",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(stored, (1, 10, original.payload.to_owned()));
    drop(reader);
    drop(journal);

    let mut journal = Journal::open(database.path(), LIMITS).unwrap();
    assert_eq!(
        journal
            .append(
                "app",
                Signal::Logs,
                20,
                &[record(r#"{"value":2}"#, Some(b"key"))]
            )
            .unwrap(),
        AppendOutcome {
            inserted: 0,
            duplicates: 1
        }
    );
    let payload: String = journal
        .connection
        .query_row(
            "SELECT payload FROM ingestion_journal WHERE sequence = 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(payload, original.payload);
}

#[test]
fn dedup_is_scoped_and_unkeyed_records_are_retained() {
    let database = TestDatabase::new();
    let mut journal = Journal::open(database.path(), LIMITS).unwrap();
    let keyed = record("{}", Some(b"key"));
    let unkeyed = record("{}", None);
    assert_eq!(
        journal
            .append("app", Signal::Logs, 10, &[keyed, keyed, unkeyed, unkeyed])
            .unwrap(),
        AppendOutcome {
            inserted: 3,
            duplicates: 1
        }
    );
    assert_eq!(
        journal
            .append("other", Signal::Logs, 10, &[keyed])
            .unwrap()
            .inserted,
        1
    );
    assert_eq!(
        journal
            .append("app", Signal::Metrics, 10, &[keyed])
            .unwrap()
            .inserted,
        1
    );
}

#[test]
fn pressure_rolls_back_rows_and_keys_and_duplicates_can_ack_at_capacity() {
    let database = TestDatabase::new();
    let limits = JournalLimits {
        max_rows: 2,
        max_bytes: 12,
    };
    let mut journal = Journal::open(database.path(), limits).unwrap();
    let existing = record("{}", Some(b"a"));
    let fresh = record("{}", Some(b"b"));
    let oversized = record(r#"{"data":"extra"}"#, Some(b"c"));
    journal
        .append("app", Signal::Traces, 10, &[existing])
        .unwrap();
    assert!(matches!(
        journal.append("app", Signal::Traces, 10, &[oversized]),
        Err(JournalError::CapacityExceeded)
    ));
    assert!(matches!(
        journal.append("app", Signal::Traces, 10, &[fresh, record("{}", None)]),
        Err(JournalError::CapacityExceeded)
    ));

    let mut reopened = Journal::open(database.path(), limits).unwrap();
    assert_eq!(
        reopened
            .append("app", Signal::Traces, 10, &[fresh])
            .unwrap(),
        AppendOutcome {
            inserted: 1,
            duplicates: 0
        }
    );
    assert_eq!(
        journal
            .append("app", Signal::Traces, 10, &[existing, fresh])
            .unwrap(),
        AppendOutcome {
            inserted: 0,
            duplicates: 2
        }
    );
    assert!(matches!(
        journal.append("app", Signal::Traces, 10, &[record("{}", None)]),
        Err(JournalError::CapacityExceeded)
    ));
}

#[test]
fn group_commits_independent_requests_in_order_and_rolls_back_only_capacity_failures() {
    let database = TestDatabase::new();
    let limits = JournalLimits {
        max_rows: 3,
        max_bytes: 12,
    };
    let mut journal = Journal::open(database.path(), limits).unwrap();
    let original = [record("{}", Some(b"k"))];
    let oversized = [record("{}", Some(b"r")), record(r#"{"large":true}"#, None)];
    let duplicate = [record(r#"{"updated":true}"#, Some(b"k"))];
    let outcomes = journal
        .append_group(&[
            batch("a", Signal::Logs, 10, &original),
            batch("a", Signal::Logs, 20, &oversized),
            batch("b", Signal::Logs, 30, &original),
            batch("a", Signal::Metrics, 40, &original),
            batch("a", Signal::Logs, 50, &duplicate),
        ])
        .unwrap();
    assert_eq!(
        outcomes,
        [
            Some(AppendOutcome {
                inserted: 1,
                duplicates: 0
            }),
            None,
            Some(AppendOutcome {
                inserted: 1,
                duplicates: 0
            }),
            Some(AppendOutcome {
                inserted: 1,
                duplicates: 0
            }),
            Some(AppendOutcome {
                inserted: 0,
                duplicates: 1
            }),
        ]
    );
    drop(journal);

    let mut reopened = Journal::open(database.path(), limits).unwrap();
    assert_eq!(read_usage(&reopened.connection).unwrap(), (3, 12));
    let mut statement = reopened.connection.prepare(
        "SELECT app_id, signal, received_at_unix_ms, payload FROM ingestion_journal ORDER BY sequence",
    ).unwrap();
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            ("a".into(), "logs".into(), 10, "{}".into()),
            ("b".into(), "logs".into(), 30, "{}".into()),
            ("a".into(), "metrics".into(), 40, "{}".into()),
        ]
    );
    drop(statement);

    let new_key = [record("{}", Some(b"r"))];
    let outcomes = reopened
        .append_group(&[
            batch("a", Signal::Logs, 60, &new_key),
            batch("a", Signal::Logs, 70, &original),
        ])
        .unwrap();
    assert_eq!(
        outcomes,
        [
            None,
            Some(AppendOutcome {
                inserted: 0,
                duplicates: 1
            })
        ]
    );
}

#[test]
fn group_database_error_rolls_back_earlier_requests() {
    let database = TestDatabase::new();
    let mut journal = Journal::open(database.path(), LIMITS).unwrap();
    journal
        .connection
        .execute_batch(
            "CREATE TRIGGER reject_test_payload BEFORE INSERT ON ingestion_journal
         WHEN NEW.received_at_unix_ms = 20
         BEGIN SELECT RAISE(ABORT, 'test database error'); END;",
        )
        .unwrap();
    let first = [record("{}", Some(b"first"))];
    let second = [record("{}", Some(b"second")), record("{}", None)];
    assert!(matches!(
        journal.append_group(&[
            batch("a", Signal::Logs, 10, &first),
            batch("b", Signal::Metrics, 20, &second),
        ]),
        Err(JournalError::Sqlite(_))
    ));
    drop(journal);

    let mut reopened = Journal::open(database.path(), LIMITS).unwrap();
    assert_eq!(read_usage(&reopened.connection).unwrap(), (0, 0));
    let outcome = reopened
        .append_group(&[batch("a", Signal::Logs, 30, &first)])
        .unwrap();
    assert_eq!(
        outcome,
        [Some(AppendOutcome {
            inserted: 1,
            duplicates: 0
        })]
    );
}

#[test]
fn in_memory_journal_is_refused() {
    assert!(matches!(
        Journal::open(":memory:", LIMITS),
        Err(JournalError::WalUnavailable)
    ));
}

#[test]
fn sealing_starts_before_either_logical_budget_is_exhausted() {
    for limits in [
        JournalLimits {
            max_rows: 4,
            ..LIMITS
        },
        JournalLimits {
            max_bytes: 16,
            ..LIMITS
        },
    ] {
        let database = TestDatabase::new();
        let mut journal = Journal::open(database.path(), limits).unwrap();
        let unkeyed = record("{}", None);
        journal
            .append("aa", Signal::Logs, 10, &[unkeyed; 2])
            .unwrap();
        assert!(journal.has_seal_headroom().unwrap());

        journal.append("aa", Signal::Logs, 20, &[unkeyed]).unwrap();
        assert!(!journal.has_seal_headroom().unwrap());
        assert!(journal.has_capacity().unwrap());
    }
}

#[test]
fn concurrent_writers_share_the_same_row_budget() {
    let database = TestDatabase::new();
    let limits = JournalLimits {
        max_rows: 1,
        ..LIMITS
    };
    let mut first = Journal::open(database.path(), limits).unwrap();
    let mut second = Journal::open(database.path(), limits).unwrap();
    let ready = std::sync::Barrier::new(2);
    let outcomes = std::thread::scope(|scope| {
        let other_writer = scope.spawn(|| {
            ready.wait();
            second.append("other", Signal::Logs, 10, &[record("{}", None)])
        });
        ready.wait();
        let first = first.append("app", Signal::Logs, 10, &[record("{}", None)]);
        [first, other_writer.join().unwrap()]
    });

    assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        outcomes
            .iter()
            .filter(|result| matches!(result, Err(JournalError::CapacityExceeded)))
            .count(),
        1
    );
}

#[test]
fn sqlite_full_rolls_back_an_incomplete_batch_and_allows_retry() {
    let database = TestDatabase::new();
    let limits = JournalLimits {
        max_bytes: 256 * 1024,
        ..LIMITS
    };
    let mut journal = Journal::open(database.path(), limits).unwrap();
    journal
        .append("app", Signal::Logs, 1, &[record("{}", Some(b"committed"))])
        .unwrap();
    let page_count: i64 = journal
        .connection
        .pragma_query_value(None, "page_count", |row| row.get(0))
        .unwrap();
    journal
        .connection
        .pragma_update(None, "max_page_count", page_count)
        .unwrap();
    let large = format!("{{\"message\":\"{}\"}}", "x".repeat(64 * 1024));
    let batch = [
        record("{}", Some(b"first-in-attempt")),
        record(&large, Some(b"needs-more-pages")),
    ];
    let error = journal.append("app", Signal::Logs, 2, &batch).unwrap_err();
    assert!(matches!(
        error,
        JournalError::Sqlite(ref error)
            if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DiskFull)
    ));
    let rows: i64 = journal
        .connection
        .query_row("SELECT COUNT(*) FROM ingestion_journal", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(rows, 1);
    journal
        .connection
        .pragma_update(None, "max_page_count", page_count + 128)
        .unwrap();
    let retry = journal.append("app", Signal::Logs, 2, &batch).unwrap();
    assert_eq!((retry.inserted, retry.duplicates), (2, 0));
}
