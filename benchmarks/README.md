# Synthetic loopback ingestion benchmark

For a workload spread across many apps, use [the fleet benchmark and
operator guide](../docs/operations/fleet-capacity.md#measure-before-rollout).

Build a server binary, then supply it to the benchmark. The harness launches
a disposable service with SQLite WAL and a private temporary archive.

```sh
cargo build --release --locked -p telemetry-server
python3 benchmarks/ingest.py --server target/release/telemetry-server \
  --seconds 10 --batch-size 64 --workers 4 --rate 1000
```

Omit `--rate` for a saturated burst with the requested concurrency. The
server's configured rate limits still apply. The test makes no retry
attempts, and counts HTTP rejection and ambiguous transport failures
separately. Accepted-record counts come from OTLP acknowledgments.
Persisted-record counts come from a consistent journal and catalog snapshot,
with sealed rows counted once. A missing acknowledgment may coexist with a
durable commit.

Use `--idle` to sample memory and CPU after the service reaches readiness
without sending ingestion requests. Use `--server-cpu` to pin the server to
one available logical CPU on Linux.

Latency percentiles include a fresh loopback connection and cover HTTP success,
including partial success. On
Linux, CPU time and high-water RSS come from `/proc` on the single server
process. Disk bytes are a snapshot during the load test, including SQLite
sidecars and any already sealed files. A short run may finish before the
archive worker seals any files. Results describe the supplied binary,
hardware, and workload and do not establish VPS, fault-tolerance, or
retention acceptance.

Pass `--seal-after` to restart the disposable server and wait up to 60
seconds for the measured records to appear in reclaimed catalog entries.
The separate archive report includes row count, total Parquet file bytes,
and raw normalized UTF-8 JSON bytes. The compression ratio divides raw
JSON bytes by full Parquet file bytes, including schemas, metadata, and
additional typed columns. Ingestion latency, CPU, RSS, and disk measurements
come from the original process before the restart.

If `TELEMETRY_DUCKDB_PYTHON` or the current Python can import DuckDB, the
post-seal check reads the committed files for exact payload sizes.
With `zstd` available, it also measures level-3 compressed JSONL with one LF
per payload. If DuckDB is unavailable and the ingestion sample did not seal
any records, the exact JSON size comes from the live journal snapshot.
Otherwise the ratio is unavailable.
