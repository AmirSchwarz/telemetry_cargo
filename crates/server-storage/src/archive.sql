CREATE TABLE IF NOT EXISTS ingestion_archive_config (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    directory TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS ingestion_archive_intent (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    first_sequence INTEGER NOT NULL,
    last_sequence INTEGER NOT NULL CHECK (last_sequence >= first_sequence),
    app_id TEXT NOT NULL,
    signal TEXT NOT NULL,
    row_count INTEGER NOT NULL CHECK (row_count > 0),
    byte_count INTEGER NOT NULL CHECK (byte_count >= 0),
    min_received_at INTEGER NOT NULL,
    max_received_at INTEGER NOT NULL CHECK (max_received_at >= min_received_at),
    byte_size INTEGER,
    checksum TEXT,
    CHECK ((byte_size IS NULL) = (checksum IS NULL))
) STRICT;

CREATE TABLE IF NOT EXISTS ingestion_archive_files (
    id INTEGER PRIMARY KEY,
    last_sequence INTEGER NOT NULL CHECK (last_sequence >= id),
    app_id TEXT NOT NULL,
    signal TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    row_count INTEGER NOT NULL CHECK (row_count > 0),
    byte_count INTEGER NOT NULL CHECK (byte_count >= 0),
    min_received_at INTEGER NOT NULL,
    max_received_at INTEGER NOT NULL CHECK (max_received_at >= min_received_at),
    byte_size INTEGER NOT NULL CHECK (byte_size > 0),
    checksum TEXT NOT NULL,
    reclaimed INTEGER NOT NULL DEFAULT 0 CHECK (reclaimed IN (0, 1))
) STRICT;

CREATE INDEX IF NOT EXISTS ingestion_archive_files_app_id
    ON ingestion_archive_files (app_id, id);
