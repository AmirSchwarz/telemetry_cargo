use crate::SealError;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeMap;
use std::fs::{symlink_metadata, File};
use std::path::Path;

const MAX_JOURNAL_ROWS: u32 = 4096;
const MAX_ARCHIVE_FILES: usize = 24;
const MAX_ARCHIVE_BYTES: u64 = 128 * 1024 * 1024;
const MAX_ARCHIVE_ROWS: u64 = 256 * 1024;
const MAX_PAGE_ROWS: usize = 50;

/// A bounded, app-scoped read of normalized telemetry.
pub struct EventBrowse<'a> {
    pub app_id: &'a str,
    pub signal: Option<&'a str>,
    pub from_ms: i64,
    pub through_ms: i64,
    pub before: Option<(i64, i64)>,
    pub before_sequence: Option<i64>,
    pub exact_sequence: Option<i64>,
    pub limit: usize,
}

#[derive(Debug)]
pub struct RetainedEvent {
    pub sequence: i64,
    pub signal: String,
    pub received_ms: i64,
    pub payload: String,
}

impl RetainedEvent {
    fn key(&self) -> (i64, i64) {
        (self.received_ms, self.sequence)
    }
}

pub struct EventPage {
    pub records: Vec<RetainedEvent>,
    pub more: bool,
    /// Unscanned or unavailable records could change the returned page.
    pub partial: bool,
}

pub(super) fn initialize(connection: &Connection) -> rusqlite::Result<()> {
    connection.execute_batch(
        "CREATE INDEX IF NOT EXISTS ingestion_journal_live_app_time
         ON ingestion_journal (app_id, received_at_unix_ms, sequence)
         WHERE archive_file_id IS NULL;
         CREATE INDEX IF NOT EXISTS ingestion_archive_files_live_app_time
         ON ingestion_archive_files (app_id, max_received_at, id)
         WHERE retired_revision IS NULL;",
    )
}

/// Browse a single catalog snapshot. Published sequences are read exclusively
/// from the archive, and a cursor identifies records independently of the
/// file that currently contains them.
pub fn browse_retained(
    connection: &Connection,
    directory: &Path,
    query: &EventBrowse<'_>,
    matches: impl Fn(&RetainedEvent) -> bool,
) -> Result<EventPage, SealError> {
    if query.from_ms > query.through_ms || !(1..=MAX_PAGE_ROWS).contains(&query.limit) {
        return Err(SealError::InvalidLimits);
    }
    let snapshot = connection.unchecked_transaction()?;
    let mut page = Page {
        records: BTreeMap::new(),
        limit: query.limit,
        uncovered: None,
    };
    read_journal(&snapshot, query, &matches, &mut page)?;
    // Sequences are unique across the store. A journal match in the same
    // snapshot cannot also be present in a published file.
    if query.exact_sequence.is_none() || page.records.is_empty() {
        read_archives(&snapshot, directory, query, &matches, &mut page)?;
    }
    snapshot.commit()?;
    Ok(page.finish())
}

struct Page {
    records: BTreeMap<(i64, i64), RetainedEvent>,
    limit: usize,
    uncovered: Option<(i64, i64)>,
}

impl Page {
    fn add(&mut self, record: RetainedEvent) {
        self.records.insert(record.key(), record);
        if self.records.len() > self.limit + 1 {
            self.records.pop_first();
        }
    }

    fn mark_uncovered(&mut self, key: (i64, i64)) {
        self.uncovered = self.uncovered.max(Some(key));
    }

    fn covers_page_above(&self, key: (i64, i64)) -> bool {
        self.records.len() > self.limit
            && self
                .records
                .first_key_value()
                .is_some_and(|(first, _)| *first > key)
    }

    fn finish(self) -> EventPage {
        let partial = self
            .uncovered
            .is_some_and(|key| !self.covers_page_above(key));
        EventPage {
            more: self.records.len() > self.limit,
            records: self.records.into_values().rev().take(self.limit).collect(),
            partial,
        }
    }
}

fn read_journal(
    connection: &Connection,
    query: &EventBrowse<'_>,
    matches: &impl Fn(&RetainedEvent) -> bool,
    page: &mut Page,
) -> rusqlite::Result<()> {
    if let Some(sequence) = query.exact_sequence {
        let record = connection
            .query_row(
                "SELECT sequence, signal, received_at_unix_ms, payload FROM ingestion_journal
                 WHERE sequence = ?1 AND app_id = ?2 AND archive_file_id IS NULL",
                params![sequence, query.app_id],
                journal_record,
            )
            .optional()?;
        if let Some(record) = record.filter(|record| includes(query, record) && matches(record)) {
            page.add(record);
        }
        return Ok(());
    }

    let (before_ms, before_sequence) = query.before.unwrap_or((i64::MAX, i64::MAX));
    let mut statement = connection.prepare(
        "SELECT sequence, signal, received_at_unix_ms, payload FROM ingestion_journal
         WHERE app_id = ?1 AND archive_file_id IS NULL AND received_at_unix_ms >= ?2
         AND received_at_unix_ms <= ?3 AND (received_at_unix_ms, sequence) < (?4, ?5)
         AND (?6 IS NULL OR signal = ?6) AND sequence < ?7
         ORDER BY received_at_unix_ms DESC, sequence DESC LIMIT ?8",
    )?;
    let mut rows = statement.query(params![
        query.app_id,
        query.from_ms,
        query.through_ms,
        before_ms,
        before_sequence,
        query.signal,
        query.before_sequence.unwrap_or(i64::MAX),
        MAX_JOURNAL_ROWS + 1,
    ])?;
    for index in 0..=MAX_JOURNAL_ROWS {
        let Some(row) = rows.next()? else {
            break;
        };
        let key = (row.get(2)?, row.get(0)?);
        if page.covers_page_above(key) {
            break;
        }
        if index == MAX_JOURNAL_ROWS {
            page.mark_uncovered(key);
            break;
        }
        let record = journal_record(row)?;
        if matches(&record) {
            page.add(record);
        }
    }
    Ok(())
}

fn journal_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<RetainedEvent> {
    Ok(RetainedEvent {
        sequence: row.get(0)?,
        signal: row.get(1)?,
        received_ms: row.get(2)?,
        payload: row.get(3)?,
    })
}

fn read_archives(
    connection: &Connection,
    directory: &Path,
    query: &EventBrowse<'_>,
    matches: &impl Fn(&RetainedEvent) -> bool,
    page: &mut Page,
) -> Result<(), SealError> {
    let mut statement = connection.prepare(
        "SELECT id, signal, max_received_at, byte_size, byte_count, row_count
         FROM ingestion_archive_files
         WHERE app_id = ?1 AND retired_revision IS NULL AND max_received_at >= ?2
         AND min_received_at <= ?3 AND (?4 IS NULL OR signal = ?4)
         ORDER BY max_received_at DESC, id DESC LIMIT ?5",
    )?;
    let through_ms = query
        .before
        .map_or(query.through_ms, |key| query.through_ms.min(key.0));
    let mut rows = statement.query(params![
        query.app_id,
        query.from_ms,
        through_ms,
        query.signal,
        MAX_ARCHIVE_FILES + 1,
    ])?;
    let mut bytes = 0u64;
    let mut row_count = 0u64;
    for index in 0..=MAX_ARCHIVE_FILES {
        let Some(row) = rows.next()? else {
            break;
        };
        let latest: i64 = row.get(2)?;
        let key = (latest.min(through_ms), i64::MAX);
        if page.covers_page_above(key) {
            break;
        }
        let file_bytes: u64 = row.get(3)?;
        let decoded_bytes: u64 = row.get(4)?;
        bytes = bytes
            .saturating_add(file_bytes)
            .saturating_add(decoded_bytes);
        row_count = row_count.saturating_add(row.get(5)?);
        if index == MAX_ARCHIVE_FILES || bytes > MAX_ARCHIVE_BYTES || row_count > MAX_ARCHIVE_ROWS {
            page.mark_uncovered(key);
            break;
        }
        let id: i64 = row.get(0)?;
        let signal: String = row.get(1)?;
        let input = ArchiveInput {
            path: &directory.join(format!("archive-{id:020}.parquet")),
            expected_bytes: file_bytes,
            signal: &signal,
        };
        match scan_file(input, query, matches, page) {
            Ok(true) => {
                page.uncovered = None;
                break;
            }
            Ok(false) => {}
            Err(_) => page.mark_uncovered(key),
        }
    }
    Ok(())
}

struct ArchiveInput<'a> {
    path: &'a Path,
    expected_bytes: u64,
    signal: &'a str,
}

fn scan_file(
    input: ArchiveInput<'_>,
    query: &EventBrowse<'_>,
    matches: &impl Fn(&RetainedEvent) -> bool,
    page: &mut Page,
) -> Result<bool, SealError> {
    if !symlink_metadata(input.path)?.is_file() {
        return Err(SealError::InconsistentState);
    }
    let file = File::open(input.path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() != input.expected_bytes {
        return Err(SealError::InconsistentState);
    }
    let reader = SerializedFileReader::new(file)?;
    for item in reader.get_row_iter(None)? {
        let row = item?;
        let sequence = row.get_long(0)?;
        let received_ms = row.get_timestamp_millis(3)?;
        if !includes_position(query, received_ms, sequence) {
            continue;
        }
        if row.get_string(1)? != query.app_id || row.get_string(2)? != input.signal {
            return Err(SealError::InconsistentState);
        }
        let record = RetainedEvent {
            sequence,
            signal: input.signal.to_owned(),
            received_ms,
            payload: row.get_string(13)?.clone(),
        };
        if matches(&record) {
            page.add(record);
            if query.exact_sequence.is_some() {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn includes(query: &EventBrowse<'_>, record: &RetainedEvent) -> bool {
    query.signal.is_none_or(|signal| signal == record.signal)
        && includes_position(query, record.received_ms, record.sequence)
}

fn includes_position(query: &EventBrowse<'_>, received_ms: i64, sequence: i64) -> bool {
    received_ms >= query.from_ms
        && received_ms <= query.through_ms
        && query.before.is_none_or(|key| (received_ms, sequence) < key)
        && query.before_sequence.is_none_or(|before| sequence < before)
        && query.exact_sequence.is_none_or(|exact| sequence == exact)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Journal, JournalLimits, Record, SealLimits, Signal};
    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let time = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            let directory = std::env::temp_dir().join(format!(
                "telemetry-browse-{}-{}",
                std::process::id(),
                time.as_nanos()
            ));
            fs::create_dir(&directory).unwrap();
            fs::create_dir(directory.join("archive")).unwrap();
            Self(directory)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn cursor_and_exact_sequence_survive_publication_and_compaction() {
        let fixture = Fixture::new();
        let archive = fixture.0.join("archive");
        let mut journal = Journal::open(
            fixture.0.join("journal.sqlite"),
            JournalLimits {
                max_rows: 16,
                max_bytes: 4096,
            },
        )
        .unwrap();
        let record = Record {
            payload: r#"{"category":"diagnostics","event_type":"error"}"#,
            delivery_key: None,
        };
        let seal = SealLimits {
            max_rows: 1,
            max_bytes: 4096,
        };
        for (app, received) in [("a", 10), ("a", 20), ("b", 30)] {
            journal
                .append(app, Signal::Logs, received, &[record])
                .unwrap();
        }
        journal
            .process_pending(3, |_, _| Ok::<_, rusqlite::Error>(()))
            .unwrap();
        let first = journal.seal_next(&archive, seal).unwrap().unwrap();
        let mut query = EventBrowse {
            app_id: "a",
            signal: Some("logs"),
            from_ms: 0,
            through_ms: 40,
            before: None,
            before_sequence: None,
            exact_sequence: None,
            limit: 1,
        };

        let read = |journal: &Journal, query: &EventBrowse<'_>| {
            browse_retained(&journal.connection, &archive, query, |_| true).unwrap()
        };
        let latest = read(&journal, &query);
        assert!(latest.more && !latest.partial);
        assert_eq!(latest.records[0].sequence, 2);
        query.before = Some(latest.records[0].key());

        let second = journal.seal_next(&archive, seal).unwrap().unwrap();
        journal.seal_next(&archive, seal).unwrap().unwrap();
        assert_eq!(read(&journal, &query).records[0].sequence, 1);
        let replacement = journal
            .compact_next(
                &archive,
                SealLimits {
                    max_rows: 2,
                    max_bytes: 4096,
                },
            )
            .unwrap()
            .unwrap();
        assert!(replacement.id > second.id && second.id > first.id);

        let older = read(&journal, &query);
        assert!(!older.more && !older.partial);
        assert_eq!(older.records[0].sequence, 1);
        query.before = None;
        query.exact_sequence = Some(2);
        assert_eq!(read(&journal, &query).records[0].sequence, 2);
        query.exact_sequence = Some(3);
        assert!(read(&journal, &query).records.is_empty());

        fs::remove_file(archive.join(replacement.name)).unwrap();
        query.exact_sequence = None;
        let unavailable = read(&journal, &query);
        assert!(unavailable.partial && unavailable.records.is_empty());
    }
}
