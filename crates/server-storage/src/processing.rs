use super::{Journal, Signal};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

#[derive(Debug)]
pub struct PendingRecord<'a> {
    pub sequence: i64,
    pub app_id: &'a str,
    pub signal: Signal,
    pub received_at_unix_ms: i64,
    pub payload: &'a str,
}

pub(super) fn initialize(connection: &Connection) -> rusqlite::Result<()> {
    let has_processed_column: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('ingestion_journal')
         WHERE name = 'processed')",
        [],
        |row| row.get(0),
    )?;
    if !has_processed_column {
        connection.execute_batch(
            "ALTER TABLE ingestion_journal ADD COLUMN processed INTEGER NOT NULL
             DEFAULT 0 CHECK (processed IN (0, 1))",
        )?;
    }
    connection.execute_batch(
        "CREATE INDEX IF NOT EXISTS ingestion_journal_unprocessed
         ON ingestion_journal (sequence) WHERE processed = 0",
    )
}

impl Journal {
    /// Apply downstream SQLite effects and mark rows eligible for sealing in
    /// the same transaction. The callback must keep all effects in that
    /// transaction and defer any external delivery to a durable outbox.
    ///
    /// The callback runs in sequence order. A failure rolls back the complete
    /// batch. At most 1,024 rows are processed per call.
    pub fn process_pending<E: From<rusqlite::Error>>(
        &mut self,
        max_rows: u32,
        mut callback: impl FnMut(&Transaction<'_>, &PendingRecord<'_>) -> Result<(), E>,
    ) -> Result<usize, E> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut processed = 0;
        {
            let mut select = transaction.prepare_cached(
                "SELECT sequence, app_id, signal, received_at_unix_ms, payload
                 FROM ingestion_journal WHERE processed = 0 AND archive_file_id IS NULL
                 ORDER BY sequence LIMIT 1",
            )?;
            let mut mark = transaction
                .prepare_cached("UPDATE ingestion_journal SET processed = 1 WHERE sequence = ?1")?;
            for _ in 0..max_rows.min(1024) {
                let row = select
                    .query_row([], |row| {
                        let signal = match row.get_ref(2)?.as_str()? {
                            "logs" => Signal::Logs,
                            "metrics" => Signal::Metrics,
                            "traces" => Signal::Traces,
                            _ => return Err(rusqlite::Error::InvalidQuery),
                        };
                        Ok((
                            row.get(0)?,
                            row.get::<_, String>(1)?,
                            signal,
                            row.get(3)?,
                            row.get::<_, String>(4)?,
                        ))
                    })
                    .optional()?;
                let Some((sequence, app_id, signal, received_at_unix_ms, payload)) = row else {
                    break;
                };
                callback(
                    &transaction,
                    &PendingRecord {
                        sequence,
                        app_id: &app_id,
                        signal,
                        received_at_unix_ms,
                        payload: &payload,
                    },
                )?;
                mark.execute(params![sequence])?;
                processed += 1;
            }
        }
        transaction.commit()?;
        Ok(processed)
    }
}
