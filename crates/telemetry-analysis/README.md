# Local telemetry analysis

Analyze an app's local `telemetryctl sync` cache. The executable starts an
isolated Python subprocess with DuckDB only when a query has files to scan.
DuckDB is independent of the server and SDK builds. Install the official
Python package in a local virtual environment. Linux validation used DuckDB
1.4.5. Set `TELEMETRY_DUCKDB_PYTHON` to that environment's absolute Python
executable path. Otherwise the command uses `python3` on Unix or `python` on
Windows.

```sh
cargo build --locked -p telemetry-analysis
TELEMETRY_DUCKDB_PYTHON=/path/to/venv/bin/python \
    target/debug/telemetry-analysis summary --app example.app --cache ./local-cache

TELEMETRY_DUCKDB_PYTHON=/path/to/venv/bin/python \
    target/debug/telemetry-analysis compare --app example.app --cache ./local-cache \
    --baseline 1.0 --release 2.0 --from-ms 1767225600000 --to-ms 1769904000000
```

Omit the Unix-millisecond bounds to scan the entire selected snapshot. The
filter uses received time with an inclusive lower bound and exclusive upper
bound. Results contain counts of records and diagnostic errors per release
and signal. They contain no raw event payloads, and counts are not user
counts. The comparison also returns zeros for missing release/signal pairs.

The command holds the cache's shared sync lock and reads the committed
manifest. It verifies each selected regular file against the listed size
and BLAKE3 checksum. DuckDB permits only those local paths, runs fixed SQL
with bound arguments, and disables external access, extension loading,
and temporary spill. One query is bounded to 256 files, 512 MiB input,
a 128 MiB DuckDB memory setting, 200 result groups and a 30-second
deadline. On Linux the parent also monitors the worker through `/proc` and stops it if
a sample exceeds 512 MiB of resident memory. The cache should be a trusted local directory managed by
`telemetryctl`.

## Export event metadata

Export a received-time range to stdout as CSV or JSON Lines:

```sh
TELEMETRY_DUCKDB_PYTHON=/path/to/venv/bin/python \
    target/debug/telemetry-analysis export --app example.app --cache ./local-cache \
    --from-ms 1767225600000 --to-ms 1769904000000 --format jsonl > event-metadata.jsonl
```

Export includes app and SDK versions, signal, received and occurred timestamps,
platform, schema version, category, event type, and severity. It omits record
identities, arbitrary event properties, and raw payloads. CSV adds a leading
apostrophe to text that a spreadsheet could interpret as a formula. JSON
Lines preserves exact field values. An empty result produces a CSV header
or an empty JSON Lines stream.

Both bounds are required. The lower bound is inclusive and the upper bound
exclusive. All three formats accept optional `--release VERSION` and
`--category CATEGORY` for exact app-version and category filters. Category
values use the SDK's snake-case schema names, such as `performance` or
`diagnostics`. Export uses the same verified snapshot, database isolation, and
deadline as summary queries. The command emits at most 5,000 rows and
2 MiB. If a limit is exceeded, it returns an error before writing the export
to stdout. Narrow the time range to select fewer rows.

Use `--format parquet --output PATH` for the same filtered metadata in a
ZSTD-compressed Parquet file. The command creates a typed empty file if no
rows match. It stages on the destination filesystem, validates and syncs
the file, and then publishes it without replacing an existing path. The
destination directory must already exist and support hard links.

```sh
TELEMETRY_DUCKDB_PYTHON=/path/to/venv/bin/python \
    target/debug/telemetry-analysis export --app example.app --cache ./local-cache \
    --from-ms 1767225600000 --to-ms 1769904000000 \
    --format parquet --output ./event-metadata.parquet
```


## Measured span performance

```sh
TELEMETRY_DUCKDB_PYTHON=/path/to/venv/bin/python \
    target/debug/telemetry-analysis performance --app example.app --cache ./local-cache \
    --release 2.0 --from-ms 1767225600000 --to-ms 1769904000000
```

This reports the count, median, 95th percentile, mean, and maximum of
individual measured trace spans in milliseconds. Timestamps select received
time with an inclusive lower bound and exclusive upper bound. The release
and time bounds are optional. The query accepts mixed v1 and v2 archives,
prefers the v2 duration column, and reads only the known start and end
timestamps from a bounded legacy record when no typed duration exists.
Missing or invalid durations are excluded. Windowed histogram metrics are
outside this measurement. An empty selection returns zero samples and
null latency statistics.

## Observed workflow events

```sh
TELEMETRY_DUCKDB_PYTHON=/path/to/venv/bin/python \
    target/debug/telemetry-analysis workflow --app example.app --cache ./local-cache \
    --release 2.0 --from-ms 1767225600000 --to-ms 1769904000000
```

The report counts archived workflow start, step, and end events. End
outcomes count only explicit `complete`, `cancelled`, `failed`, and `timeout`
values, so their sum can be lower than the observed end count. The optional
release and received-time filters select records independently. Results
contain aggregate counts and cache metadata.
