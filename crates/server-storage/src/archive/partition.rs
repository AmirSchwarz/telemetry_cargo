use rusqlite::Connection;

pub(super) fn initialize(connection: &Connection) -> rusqlite::Result<()> {
    // Match the top-level category in the normalized record. Old records
    // without an SDK category are grouped into a fixed compatibility bucket.
    add_column(
        connection,
        "ingestion_journal",
        "partition_category",
        "TEXT GENERATED ALWAYS AS (
         CASE WHEN json_valid(payload) THEN
             CASE json_extract(payload, '$.category')
                 WHEN 'essential_operations' THEN 'essential_operations'
                 WHEN 'diagnostics' THEN 'diagnostics'
                 WHEN 'performance' THEN 'performance'
                 WHEN 'usage_aggregate' THEN 'usage_aggregate'
                 WHEN 'usage_session' THEN 'usage_session'
                 WHEN 'extended_support' THEN 'extended_support'
                 ELSE 'unclassified'
             END
         ELSE 'unclassified' END
         ) VIRTUAL",
    )?;
    add_column(
        connection,
        "ingestion_journal",
        "partition_received_utc_day",
        "INTEGER GENERATED ALWAYS AS (
         received_at_unix_ms / 86400000 - (received_at_unix_ms % 86400000 < 0)
         ) VIRTUAL",
    )?;
    for table in ["ingestion_archive_intent", "ingestion_archive_files"] {
        // Pre-migration entries can contain multiple categories and days.
        // Leave those columns NULL so their exact app/signal range is preserved.
        add_column(connection, table, "category", "TEXT")?;
        add_column(connection, table, "received_utc_day", "INTEGER")?;
    }

    connection.execute_batch(
        "CREATE INDEX IF NOT EXISTS ingestion_journal_pending_partition_v2
         ON ingestion_journal (app_id, signal, partition_category, partition_received_utc_day, sequence)
         WHERE archive_file_id IS NULL AND processed = 1;",
    )
}

fn add_column(
    connection: &Connection,
    table: &str,
    column: &str,
    declaration: &str,
) -> rusqlite::Result<()> {
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_xinfo(?1) WHERE name = ?2)",
        [table, column],
        |row| row.get(0),
    )?;
    if exists {
        return Ok(());
    }
    // Every identifier and declaration is a static migration literal.
    connection.execute_batch(&format!(
        "ALTER TABLE {table} ADD COLUMN {column} {declaration}"
    ))
}
