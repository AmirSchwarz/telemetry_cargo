CREATE TABLE IF NOT EXISTS error_notifications (
    id INTEGER PRIMARY KEY,
    journal_sequence INTEGER NOT NULL CHECK (journal_sequence > 0),
    source_kind TEXT NOT NULL DEFAULT 'journal' CHECK (source_kind IN ('journal', 'operational')),
    app_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    rule TEXT NOT NULL CHECK (rule IN ('new', 'returning', 'severity_escalation', 'fatal', 'count_burst', 'failure_rate', 'release_regression', 'performance_threshold', 'missing_heartbeat', 'storage_pressure', 'ingestion_security_failures')),
    occurred_at INTEGER NOT NULL CHECK (occurred_at >= 0),
    severity INTEGER NOT NULL CHECK (severity BETWEEN 0 AND 6),
    ready_at INTEGER NOT NULL CHECK (ready_at >= occurred_at),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    leased_until INTEGER CHECK (leased_until >= ready_at),
    delivered_at INTEGER CHECK (delivered_at >= ready_at),
    failed_at INTEGER CHECK (failed_at IS NULL OR (failed_at >= ready_at AND delivered_at IS NULL)),
    grouped_into INTEGER CHECK (grouped_into > 0 AND grouped_into != id),
    grouped_at INTEGER CHECK (grouped_at >= ready_at),
    grouped_count INTEGER NOT NULL DEFAULT 0 CHECK (grouped_count BETWEEN 0 AND 100),
    CHECK ((source_kind = 'operational') = (rule IN ('storage_pressure', 'ingestion_security_failures'))),
    CHECK ((grouped_into IS NULL) = (grouped_at IS NULL)),
    CHECK (grouped_into IS NULL OR (attempts = 0 AND leased_until IS NULL
           AND delivered_at IS NULL AND failed_at IS NULL AND grouped_count = 0)),
    UNIQUE (source_kind, journal_sequence, rule)
) STRICT;
