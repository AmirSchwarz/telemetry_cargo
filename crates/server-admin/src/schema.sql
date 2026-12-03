CREATE TABLE IF NOT EXISTS admin_account (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    password_hash TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS admin_login_budget (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    window_start INTEGER NOT NULL CHECK (window_start >= 0),
    attempts INTEGER NOT NULL CHECK (attempts > 0)
) STRICT;

CREATE TABLE IF NOT EXISTS admin_sessions (
    token_hash BLOB PRIMARY KEY NOT NULL CHECK (length(token_hash) = 32),
    created_at INTEGER NOT NULL CHECK (created_at >= 0),
    expires_at INTEGER NOT NULL CHECK (expires_at > created_at)
) STRICT;

CREATE TABLE IF NOT EXISTS admin_totp_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
    last_counter INTEGER CHECK (last_counter >= 0)
) STRICT;

INSERT INTO admin_totp_state (id, enabled, last_counter)
VALUES (1, 0, NULL) ON CONFLICT (id) DO NOTHING;
