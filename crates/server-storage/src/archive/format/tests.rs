use super::*;
use crate::{Journal, JournalLimits, Record, SealLimits, Signal};
use parquet::record::{Field, ListAccessor};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const COUNTER: &str = r#"{"category":"usage_aggregate","event_type":"metric.counter_window","occurred_at_unix_nano":250,"metric":{"name":"operation.count","amount":-2.5,"aggregation_temporality":"delta","is_monotonic":false,"sample_count":3,"window_start_unix_nano":100,"window_end_unix_nano":250}}"#;
const HISTOGRAM: &str = r#"{"category":"usage_aggregate","event_type":"metric.span_window","occurred_at_unix_nano":500,"metric":{"name":"operation.duration","unit":"ms","sum_ms":15.5,"sample_count":3,"explicit_bounds_ms":[0.5,10.0],"bucket_counts":[1,2,0],"window_start_unix_nano":250,"window_end_unix_nano":500}}"#;
const EMPTY_BOUNDS: &str =
    r#"{"metric":{"explicit_bounds_ms":[],"bucket_counts":[9223372036854775808]}}"#;
const OLD_GAUGE: &str = r#"{"category":"usage_aggregate","metric":{"name":"operation.total","amount":1,"aggregation_temporality":"delta","is_monotonic":true}}"#;
const TRACE: &str = r#"{"category":"performance","span":{"name":"operation.run","trace_id":"abcdef0123456789abcdef0123456789","span_id":"abcdef0123456789","start_time_unix_nano":18446744073709551515,"end_time_unix_nano":18446744073709551615,"kind":2}}"#;
const SINGLE: SealLimits = SealLimits {
    max_rows: 1,
    max_bytes: 4096,
};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "telemetry-typed-{}-{nanos}-{id}",
            std::process::id()
        ));
        fs::create_dir(&directory).unwrap();
        Self(directory)
    }

    fn journal(&self) -> Journal {
        Journal::open(
            self.0.join("journal.sqlite"),
            JournalLimits {
                max_rows: 16,
                max_bytes: 64 * 1024,
            },
        )
        .unwrap()
    }

    fn rows(&self, name: &str) -> Vec<Row> {
        let file = SerializedFileReader::new(File::open(self.0.join(name)).unwrap()).unwrap();
        file.get_row_iter(None)
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn append(journal: &mut Journal, signal: Signal, payloads: &[&str]) {
    let records = payloads
        .iter()
        .map(|payload| Record {
            payload,
            delivery_key: None,
        })
        .collect::<Vec<_>>();
    journal.append("app", signal, 10, &records).unwrap();
    journal
        .process_pending(16, |_, _| Ok::<_, rusqlite::Error>(()))
        .unwrap();
}

fn write_fixture(fixture: &Fixture, name: &str, signal: &str, payloads: &[&str]) {
    let rows = payloads
        .iter()
        .enumerate()
        .map(|(index, payload)| {
            ArchiveRow::from_payload(index as i64 + 1, 10, (*payload).to_owned(), signal).unwrap()
        })
        .collect::<Vec<_>>();
    let mut writer = file_writer(
        File::create(fixture.0.join(name)).unwrap(),
        SEAL_SCHEMA_VERSION,
    )
    .unwrap();
    write_row_group(&mut writer, "app", signal, &rows, SEAL_SCHEMA_VERSION).unwrap();
    writer.close().unwrap();
}

fn field(row: &Row, index: usize) -> &Field {
    row.get_column_iter().nth(index).unwrap().1
}

#[test]
fn metric_projection_has_typed_scalars_lists_and_nulls_without_losing_json() {
    let fixture = Fixture::new();
    let oversized = serde_json::json!({
        "metric": {
            "explicit_bounds_ms": (0..256).collect::<Vec<_>>(),
            "bucket_counts": vec![0; 257],
        },
    })
    .to_string();
    write_fixture(
        &fixture,
        "metrics.parquet",
        "metrics",
        &[COUNTER, HISTOGRAM, EMPTY_BOUNDS, &oversized, OLD_GAUGE],
    );
    let rows = fixture.rows("metrics.parquet");

    assert_eq!(rows[0].get_string(14).unwrap(), "operation.count");
    assert_eq!(rows[0].get_double(15).unwrap(), -2.5);
    assert_eq!(rows[0].get_string(16).unwrap(), "delta");
    assert!(!rows[0].get_bool(17).unwrap());
    assert_eq!(rows[0].get_ulong(19).unwrap(), 3);
    assert_eq!(rows[0].get_ulong(20).unwrap(), 100);
    assert_eq!(rows[0].get_ulong(21).unwrap(), 250);
    assert_eq!(field(&rows[0], 23), &Field::Null);

    assert_eq!(rows[1].get_string(18).unwrap(), "ms");
    assert_eq!(rows[1].get_ulong(19).unwrap(), 3);
    assert_eq!(rows[1].get_ulong(20).unwrap(), 250);
    assert_eq!(rows[1].get_ulong(21).unwrap(), 500);
    assert_eq!(rows[1].get_double(22).unwrap(), 15.5);
    let bounds = rows[1].get_list(23).unwrap();
    assert_eq!(
        (bounds.get_double(0).unwrap(), bounds.get_double(1).unwrap()),
        (0.5, 10.0)
    );
    let counts = rows[1].get_list(24).unwrap();
    assert_eq!(
        (
            counts.get_ulong(0).unwrap(),
            counts.get_ulong(1).unwrap(),
            counts.get_ulong(2).unwrap()
        ),
        (1, 2, 0)
    );
    assert_eq!(rows[2].get_list(23).unwrap().len(), 0);
    assert_eq!(
        rows[2].get_list(24).unwrap().get_ulong(0).unwrap(),
        1u64 << 63
    );
    assert_eq!(field(&rows[3], 23), &Field::Null);
    assert_eq!(field(&rows[3], 24), &Field::Null);
    assert_eq!(rows[4].get_double(15).unwrap(), 1.0);
    assert_eq!(field(&rows[4], 20), &Field::Null);

    for (row, payload) in rows
        .iter()
        .zip([COUNTER, HISTOGRAM, EMPTY_BOUNDS, &oversized, OLD_GAUGE])
    {
        assert_eq!(row.get_string(13).unwrap(), payload);
    }
}

#[test]
fn span_projection_preserves_unsigned_timestamps_and_duration() {
    let fixture = Fixture::new();
    write_fixture(&fixture, "span.parquet", "traces", &[TRACE]);
    let rows = fixture.rows("span.parquet");
    let row = &rows[0];
    assert_eq!(row.get_string(25).unwrap(), "operation.run");
    assert_eq!(
        row.get_string(26).unwrap(),
        "abcdef0123456789abcdef0123456789"
    );
    assert_eq!(row.get_string(27).unwrap(), "abcdef0123456789");
    assert_eq!(row.get_ulong(28).unwrap(), u64::MAX - 100);
    assert_eq!(row.get_ulong(29).unwrap(), u64::MAX);
    assert_eq!(row.get_ulong(30).unwrap(), 100);
    assert_eq!(row.get_ubyte(31).unwrap(), 2);
    assert_eq!(field(row, 15), &Field::Null);
    assert_eq!(row.get_string(13).unwrap(), TRACE);
}

#[test]
fn old_published_intent_is_recovered_and_compacted_with_current_schema() {
    let fixture = Fixture::new();
    let mut journal = fixture.journal();
    append(&mut journal, Signal::Metrics, &[COUNTER]);
    super::super::claim(&mut journal.connection, SINGLE, i64::MAX)
        .unwrap()
        .unwrap();
    journal
        .connection
        .execute(
            "UPDATE ingestion_archive_intent SET parquet_schema_version = ?1",
            [LEGACY_SEAL_SCHEMA_VERSION],
        )
        .unwrap();
    let legacy_intent = super::super::claim(&mut journal.connection, SINGLE, i64::MAX)
        .unwrap()
        .unwrap();
    let legacy_artifact =
        super::super::ensure_published(&journal.connection, &fixture.0, &legacy_intent).unwrap();
    drop(journal);

    let mut journal = fixture.journal();
    let legacy = journal.seal_next(&fixture.0, SINGLE).unwrap().unwrap();
    assert_eq!(legacy.blake3, legacy_artifact.checksum);
    let legacy_row = fixture.rows(&legacy.name).pop().unwrap();
    assert_eq!(legacy_row.len(), 14);
    assert_eq!(legacy_row.get_string(13).unwrap(), COUNTER);
    assert!(matches!(
        validate_version(&fixture.0.join(&legacy.name), 1, SEAL_SCHEMA_VERSION),
        Err(SealError::InconsistentState)
    ));

    append(&mut journal, Signal::Metrics, &[HISTOGRAM]);
    let current = journal.seal_next(&fixture.0, SINGLE).unwrap().unwrap();
    let shard = fixture.rows(&current.name);
    assert_eq!(shard[0].get_double(22).unwrap(), 15.5);
    let replacement = journal
        .compact_next(
            &fixture.0,
            SealLimits {
                max_rows: 2,
                ..SINGLE
            },
        )
        .unwrap()
        .unwrap();
    let rows = fixture.rows(&replacement.name);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get_long(0).unwrap(), 1);
    assert_eq!(rows[0].get_string(13).unwrap(), COUNTER);
    assert_eq!(rows[0].get_double(15).unwrap(), -2.5);
    assert_eq!(rows[1].get_long(0).unwrap(), 2);
    assert_eq!(rows[1].get_string(13).unwrap(), HISTOGRAM);
    assert_eq!(rows[1].get_double(22).unwrap(), 15.5);
    assert_eq!(rows[1].get_list(24).unwrap().get_ulong(1).unwrap(), 2);
    let versions: String = journal.connection.query_row(
        "SELECT group_concat(schema_version) FROM (SELECT schema_version FROM ingestion_archive_files ORDER BY id)",
        [],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(versions, "1,2,2");
}
