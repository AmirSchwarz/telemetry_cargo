CREATE TABLE IF NOT EXISTS ingestion_journal (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    app_id TEXT NOT NULL,
    signal TEXT NOT NULL CHECK (signal IN ('logs', 'metrics', 'traces')),
    received_at_unix_ms INTEGER NOT NULL,
    payload TEXT NOT NULL,
    delivery_key BLOB
) STRICT;

CREATE UNIQUE INDEX IF NOT EXISTS ingestion_journal_delivery
    ON ingestion_journal (app_id, signal, delivery_key)
    WHERE delivery_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS ingestion_usage (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    row_count INTEGER NOT NULL CHECK (row_count >= 0),
    byte_count INTEGER NOT NULL CHECK (byte_count >= 0)
) STRICT;

INSERT INTO ingestion_usage VALUES (1, 0, 0)
    ON CONFLICT (singleton) DO NOTHING;
