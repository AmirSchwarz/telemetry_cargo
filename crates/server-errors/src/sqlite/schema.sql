CREATE TABLE IF NOT EXISTS error_groups (
    fingerprint BLOB PRIMARY KEY NOT NULL CHECK (length(fingerprint) = 32),
    app_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('new', 'acknowledged', 'investigating', 'resolved', 'returning', 'ignored')
    ),
    status_since INTEGER NOT NULL CHECK (status_since >= 0),
    first_occurred INTEGER NOT NULL CHECK (first_occurred >= 0),
    last_occurred INTEGER NOT NULL CHECK (last_occurred >= first_occurred),
    last_received INTEGER NOT NULL CHECK (last_received >= last_occurred),
    count INTEGER NOT NULL CHECK (count > 0),
    highest_severity INTEGER NOT NULL CHECK (highest_severity BETWEEN 0 AND 6)
) STRICT;

CREATE INDEX IF NOT EXISTS error_groups_app_fingerprint
    ON error_groups (app_id, fingerprint);

CREATE INDEX IF NOT EXISTS error_groups_expiry
    ON error_groups (app_id, last_received, fingerprint);

CREATE TABLE IF NOT EXISTS error_processed (
    journal_sequence INTEGER PRIMARY KEY CHECK (journal_sequence > 0),
    app_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32)
) STRICT;

CREATE TABLE IF NOT EXISTS error_actions (
    id INTEGER PRIMARY KEY,
    app_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    from_status TEXT NOT NULL,
    to_status TEXT NOT NULL,
    at INTEGER NOT NULL CHECK (at >= 0)
) STRICT;

CREATE INDEX IF NOT EXISTS error_actions_group
    ON error_actions (app_id, fingerprint);

-- Keep published receipt IDs monotonic even when the last receipt expires.
CREATE TABLE IF NOT EXISTS error_notification_sequence (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    last_id INTEGER NOT NULL CHECK (last_id >= 0)
) STRICT;

INSERT INTO error_notification_sequence (singleton, last_id)
SELECT 1, COALESCE(MAX(id), 0) FROM error_notifications WHERE 1
ON CONFLICT (singleton) DO NOTHING;

CREATE INDEX IF NOT EXISTS error_notifications_app_id
    ON error_notifications (app_id, id);

CREATE INDEX IF NOT EXISTS error_notifications_ready
    ON error_notifications (ready_at, id)
    WHERE delivered_at IS NULL AND failed_at IS NULL AND grouped_into IS NULL;

CREATE INDEX IF NOT EXISTS error_notifications_group
    ON error_notifications (app_id, fingerprint);

CREATE TABLE IF NOT EXISTS error_dimensions (
    app_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    release TEXT NOT NULL,
    platform TEXT NOT NULL,
    occurrences INTEGER NOT NULL CHECK (occurrences > 0),
    first_received INTEGER NOT NULL CHECK (first_received >= 0),
    last_received INTEGER NOT NULL CHECK (last_received >= first_received),
    PRIMARY KEY (app_id, fingerprint, release, platform)
) STRICT;

CREATE TABLE IF NOT EXISTS error_burst_windows (
    app_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    window_start INTEGER NOT NULL CHECK (window_start >= 0),
    window_ms INTEGER NOT NULL CHECK (window_ms > 0),
    threshold INTEGER NOT NULL CHECK (threshold >= 2),
    observations INTEGER NOT NULL CHECK (observations > 0),
    PRIMARY KEY (app_id, fingerprint, window_start)
) STRICT;

CREATE TABLE IF NOT EXISTS aggregate_alert_windows (
    app_id TEXT NOT NULL,
    family TEXT NOT NULL CHECK (family IN ('failure_rate', 'release_regression', 'performance_threshold')),
    scope BLOB NOT NULL CHECK (length(scope) = 32),
    window_start INTEGER NOT NULL CHECK (window_start >= 0),
    first_total INTEGER NOT NULL CHECK (first_total >= 0),
    first_violations INTEGER NOT NULL CHECK (first_violations BETWEEN 0 AND first_total),
    second_total INTEGER NOT NULL CHECK (second_total >= 0),
    second_violations INTEGER NOT NULL CHECK (second_violations BETWEEN 0 AND second_total),
    fired INTEGER NOT NULL DEFAULT 0 CHECK (fired IN (0, 1)),
    PRIMARY KEY (app_id, family, window_start)
) STRICT;

CREATE INDEX IF NOT EXISTS error_notifications_standalone_expiry
    ON error_notifications (app_id, occurred_at, id)
    WHERE rule IN ('failure_rate', 'release_regression', 'performance_threshold', 'missing_heartbeat', 'storage_pressure', 'ingestion_security_failures');

CREATE TABLE IF NOT EXISTS heartbeat_watermarks (
    app_id TEXT PRIMARY KEY NOT NULL,
    last_sequence INTEGER NOT NULL CHECK (last_sequence > 0),
    last_received INTEGER NOT NULL CHECK (last_received >= 0),
    outage_reported INTEGER NOT NULL DEFAULT 0 CHECK (outage_reported IN (0, 1))
) STRICT;

CREATE TABLE IF NOT EXISTS operational_alert_state (
    app_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('storage_pressure', 'ingestion_security_failures')),
    active INTEGER NOT NULL CHECK (active IN (0, 1)),
    observed_at INTEGER NOT NULL CHECK (observed_at >= 0),
    PRIMARY KEY (app_id, kind)
) STRICT;

CREATE TABLE IF NOT EXISTS notification_cooldowns (
    app_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    rule TEXT NOT NULL,
    next_allowed_at INTEGER NOT NULL CHECK (next_allowed_at >= 0),
    PRIMARY KEY (app_id, fingerprint, rule)
) STRICT;

CREATE INDEX IF NOT EXISTS notification_cooldowns_expiry
    ON notification_cooldowns (next_allowed_at);

CREATE INDEX IF NOT EXISTS error_notifications_grouping_candidates
    ON error_notifications (app_id, fingerprint, rule, ready_at, id)
    WHERE attempts = 0 AND leased_until IS NULL AND delivered_at IS NULL
      AND failed_at IS NULL AND grouped_into IS NULL;

CREATE TABLE IF NOT EXISTS error_report_details (
    app_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    code TEXT,
    component TEXT,
    sample_sequence INTEGER CHECK (sample_sequence > 0),
    sample_received INTEGER CHECK (sample_received >= 0),
    legacy_through INTEGER CHECK (legacy_through >= 0),
    PRIMARY KEY (app_id, fingerprint)
) STRICT;

CREATE TABLE IF NOT EXISTS error_report_hours (
    app_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    hour_start INTEGER NOT NULL CHECK (hour_start >= 0),
    occurrences INTEGER NOT NULL CHECK (occurrences > 0),
    PRIMARY KEY (app_id, fingerprint, hour_start)
) STRICT;
