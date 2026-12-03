# Local ingestion

The server accepts the SDK's built-in OTLP/HTTP JSON signals with optional
gzip, and binary Protobuf when enabled at build time. It commits accepted records in SQLite WAL before acknowledgment,
processes error state, and seals the journal into immutable ZSTD Parquet.
Use the single-app configuration below or configure scoped credentials
for multiple apps. Capacity exhaustion returns a retryable response. See
[deployment and recovery](deployment.md) for service and backup instructions.

Build it separately from the SDK:

```sh
cargo build --locked -p telemetry-server
./target/debug/telemetry-server generate-ingestion-token
```

Copy the value after `hash=` into a local file and protect the plaintext value
after `token=`. The application uses the plaintext token as its
`ingestion_token`. The server reads only the hash. Use the Tokens page to
issue a second credential, update the client, then revoke the old one.

```sh
umask 077
mkdir -p "$HOME/.local/state/telemetry-journal/archive"
export TELEMETRY_APP_ID=example.app
export TELEMETRY_VOCABULARY_FILE=/path/to/local/vocabulary.json
export TELEMETRY_INGESTION_HASH_FILE=/path/to/local/ingestion.hash
export TELEMETRY_JOURNAL_PATH="$HOME/.local/state/telemetry-journal/journal.sqlite"
export TELEMETRY_ARCHIVE_DIRECTORY="$HOME/.local/state/telemetry-journal/archive"
export TELEMETRY_SOURCE_URL=https://source.example.com/path/to/complete-source
export TELEMETRY_SOURCE_REVISION=0123456789abcdef0123456789abcdef01234567
./target/debug/telemetry-server
```

Register the values your app may emit in `vocabulary.json`.

```json
{
  "releases": ["1.0.0"],
  "platforms": ["linux"],
  "sdk_versions": ["0.1.0"],
  "properties": {"error": {"code": ["import.failed"]}},
  "metrics": ["documents.imported"],
  "spans": ["document.ocr"]
}
```

Omitted lists are empty. Register identifiers by event type and property
name. Use the SDK metric name without the OTLP `telemetry.` prefix.
Requests carrying an unregistered identifier reject the corresponding
record through OTLP partial success.

The example URL and revision are placeholders. Supply the actual full source
revision and complete matching source as described in the
[licensing guide](../security/licensing.md). The root page presents the source
offer and responses carry a `Link` header and
`X-Telemetry-Source-Revision`. The service never fetches the configured URL.

Ingestion defaults to `127.0.0.1:4318`. Set `TELEMETRY_BIND` to choose a
different loopback address. Set `TELEMETRY_ANALYSIS_BIND` or
`TELEMETRY_ADMIN_BIND` to give analysis and administration their own ports.
`GET /health/live` is available on each active listener. On the ingestion
listener, `GET /health/ready` checks available journal capacity and can return
503 during contention. Use HTTPS at a local reverse proxy for network
access. [Separate listener ports](deployment.md#separate-listener-ports)

For local end-to-end testing with the SDK, use a matching `app_id`,
`endpoint: "http://127.0.0.1:4318"`, `allow_insecure_loopback: true`, and the
generated ingestion token. Use synthetic data with explicit consent.

The service enforces a 4 MiB compressed and expanded request limit where
gzip is enabled, 1,024 records per request, and a 10-second body read
deadline. Four shared slots cover request bodies and decoding. Up to
32 authenticated requests can wait for a decoder for up to 100 ms
before the server reads their body. The
writer queues up to 128 decoded requests, with a shared 16 MiB budget
that also covers the group being committed. Each request receives its
success response after the group's durable SQLite commit. By default,
the server allows 20 requests per app per one-second window. The journal
has logical limits of 250,000 records and 256 MiB. SQLite pages, indexes
and WAL files count separately toward disk usage. Incompatible records return
OTLP partial success with a rejected count. Resource/app identity mismatch
rejects the request. The JSON subset currently covers built-in SDK schemas.


## Download and alert credentials

Generate a distinct credential with `telemetry-server generate-analysis-token`.
In single-app mode, set `TELEMETRY_ANALYSIS_HASH_FILE` to the path containing
its hash. In fleet mode, use each app's `analysis_hashes` or issue a managed
analysis token through the admin interface. The read API requires a valid
analysis credential for the requested app. Pass the corresponding token
file to [telemetryctl](../../crates/telemetryctl/README.md) to sync Parquet.
For multiple apps, sync each app with its own analysis credential and cache.
The API serves application-scoped manifest pages, immutable ranged
downloads with ETags, app-scoped partition entries, schema metadata,
error summaries, and notification receipts. Download caches
contain telemetry and need operator-controlled access and deletion.

Delivery to ntfy is disabled unless `TELEMETRY_NTFY_ORIGIN` is set. Use an
approved HTTPS ntfy origin and a private `TELEMETRY_NTFY_TOPIC`. For
authenticated destinations, set `TELEMETRY_NTFY_TOKEN_FILE` to a protected
file containing the token. Alert content uses fixed text and a durable
correlation ID. External delivery can be repeated after an interrupted
receipt write.


## Disk budget

On Unix, the service checks available space on the journal and archive
filesystems. Set `TELEMETRY_DISK_QUOTA_BYTES` to enable file-by-file quota
measurement, including staging files. The optional quota reports pressure
at 80% and 90% and pauses ingestion at 95%. Its scan limit is 100,000
archive directory entries. For fleets with larger archives, use a
dedicated or quota-backed filesystem and omit this application-level
scan. `TELEMETRY_DISK_RESERVE_BYTES` defaults to
128 MiB of available capacity on each storage filesystem. Reaching that
reserve pauses ingestion and background writes. Filesystem allocation can change between samples.

Delivery markers are eligible for pruning after 31 days and only after
archive publication and journal reclamation.

Set `TELEMETRY_ARCHIVE_RETENTION_DAYS` to a positive whole number of days
to enable raw archive retirement. To override age for this app or one of its
categories, set `TELEMETRY_ARCHIVE_RETENTION_FILE` to a bounded JSON file.

```json
{
  "app_days": 90,
  "category_days": {"diagnostics": 180, "usage_session": 30},
  "apps": {
    "example.app": {
      "app_days": 60,
      "category_days": {"diagnostics": 120},
      "fingerprint_days": 365,
      "archive_quota_bytes": 1073741824,
      "category_quota_bytes": {"diagnostics": 268435456}
    }
  }
}
```

An app entry can override the shared app age and individual category ages.
The effective category age overrides the effective app age.
New archives group by app, category, received UTC day, and signal. Older
mixed files use the app or global age. The cutoff considers the most recent
server receipt in each file. A file with a record inside the window remains
active.

An explicit app or category byte quota applies to live Parquet files in
that scope. At 90% usage, the worker retires the oldest eligible files
toward 80%. It applies category rules before the overall app quota.
Shared journal, SQLite, staging and retained physical bytes count toward
the separate global disk budget.

A retired archive leaves the download manifest immediately. Its bytes remain
available to authorized downloads for five minutes before background
cleanup. A client with a read lease can finish its original snapshot for
up to 15 minutes. The CLI acquires and releases a lease automatically. Upgrade `telemetryctl` before enabling retirement. Legacy manifest
requests are rejected while retirement is enabled or the app has retired
archives.

Each recurring seal takes a snapshot of eligible journal sequences. Records
accepted during that seal stay available for the next window, which avoids
producing a series of small files under steady ingestion. The row target
for starting a seal grows with the configured fleet, from 8,192 to 65,536
pending rows. Sealing also starts when the 15-minute timer fires or either
logical journal budget reaches roughly 75% of capacity. Download freshness
includes the time needed to finish publishing a seal.

Set `TELEMETRY_ENABLE_COMPACTION=1` to let the background worker merge
pairs of small files from the same partition when journal work is drained
and disk headroom is available. The catalog publishes the replacement and
retires its inputs in one transaction. Compaction is off by default.

Set `TELEMETRY_ERROR_RETENTION_DAYS` or the per-app `fingerprint_days` override
to expire inactive error groups by their most recent server receipt. Pending notifications for an
expired group are closed when they have no live delivery claim. In-flight
deliveries keep their group until the claim ends. A new qualifying
occurrence creates a new group after expiry. Both age policies are disabled
by default.

Downloaded caches and backups have separate retention. See the
[deployment guide](deployment.md) for private state and admin setup.

## Applications and credentials

To serve multiple applications, set `TELEMETRY_APPS_FILE` to a JSON object
with an `apps` array. Each entry supplies `id`, `ingestion_hashes`, optional
`analysis_hashes`, and the corresponding `vocabulary` object. The service
accepts up to 1,024 apps and eight configured hash seeds per role and app,
with a 16 MiB app configuration limit. Distribute ingestion credentials
to the apps. Keep analysis credentials on trusted operator systems.
An entry can set `requests_per_second` between 1 and 200. The default is
20 requests per second per app, subject to the shared in-flight limit.
Generate seeds with the token subcommands and put only their hash values
in the configuration. The single-app environment remains supported.
Automated app registration and ingestion key rotation are available through
the [admin REST API](admin-api.md).

With admin enabled, the Tokens page issues and revokes app-scoped credentials.
The plaintext is shown once. New requests use the updated credential set.
Removing a hash seed disables that seed. Revoked credentials retain their
revocation across restarts. Deploy a new credential to the application
before revoking the old one. Use private state storage and protect backups.

For optional administrator TOTP, set `TELEMETRY_ADMIN_TOTP_FILE` to a protected
file containing the Base32 seed. Login then requires the password and a fresh
six-digit code. Enabling TOTP expires password-only sessions.

## Alert rules and scheduling

Set `TELEMETRY_ERROR_BURST_THRESHOLD` and optionally
`TELEMETRY_ERROR_BURST_WINDOW_MS` to detect repeated error fingerprints in an
aligned received-time window. Configure app-specific action failure rates,
release regression, or span duration in `TELEMETRY_ALERT_POLICIES_FILE`.
For example:

```json
{
  "example.app": {
    "failure_rate": {"action":"search.submit","window_ms":60000,"min_samples":20,"failure_bps":1000},
    "release_regression": {"action":"search.submit","platform":"linux","baseline":"1.0.0","current":"1.1.0","window_ms":60000,"min_samples_per_release":20,"increase_bps":500},
    "span_threshold": {"name":"document.ocr","window_ms":60000,"min_samples":10,"duration_threshold_ms":500}
  }
}
```

The failure denominator includes success and failure. Regression requires
adequate observations for both releases on the same action and platform.
`TELEMETRY_HEARTBEAT_TIMEOUT_MS` treats an explicitly consented
`lifecycle.checkpoint` as a heartbeat. The clock starts on the first received
checkpoint. `TELEMETRY_OPERATIONAL_ALERT_APP` selects which configured app
receives shared storage-pressure alerts. With
`TELEMETRY_INGESTION_ALERTS_PER_MINUTE`, it also receives an alert when
invalid or unauthorized ingestion requests reach that threshold. The
request counter keeps aggregate counts and does not keep credentials or
origin addresses.

Set `TELEMETRY_NTFY_QUIET_UTC=22-07` to defer deliveries during those UTC
hours. The outbox retains pending work under its configured retention.
Set `TELEMETRY_NTFY_COOLDOWN_SECONDS` between 1 and 86,400 to group repeated
alerts for a matching app, rule and fingerprint. One delivery can summarize
up to 100 additional queued alerts. The alert history links grouped receipts
to the primary receipt. First, returning, escalation and fatal alerts bypass
cooldown and follow the configured quiet hours.

## Quota eviction and remote settings

Set `TELEMETRY_ENABLE_QUOTA_EVICTION=1` with
`TELEMETRY_DISK_QUOTA_BYTES` to retire the oldest eligible archives beginning
at 90% of quota. The scheduler accounts for bytes already scheduled for
removal, honors leases, and retains deletion grace. Disabling eviction stops
new quota retirements. Earlier retirements can still finish.

Set `TELEMETRY_REMOTE_SETTINGS_FILE` to an array of versioned per-app settings.
An analysis credential can read its app's active policy through `GET /v1/config`.
Upload credentials authorize only ingestion. Keep analysis credentials on
trusted operator systems. Each
policy carries `schema_version`, `app_id`, `revision`,
`expires_at_unix_ms`, `upload_interval_ms`, and `batch_size`.
Trusted operators can fetch and distribute the policy through their existing
app configuration channel. Rust clients can apply the received policy
explicitly. Their consent, vocabulary, and workload ceilings stay in force.
Expired settings revert to local upload behavior.
