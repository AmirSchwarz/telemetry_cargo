# Validation — 2026-11-16

Validated on Linux x86_64. The SDK is source-built and unpublished. This evidence applies to the initial client implementation; the original design's backend and production milestones remain outside it.

| Check | Command | Result |
|---|---|---|
| Rust workspace | `bash scripts/check.sh` | Passed: generated-schema drift, Rustfmt, all-feature workspace tests, memory-only facade tests and all-target/all-feature Clippy with warnings denied. |
| Stable compiler | `cargo +stable check --workspace --all-features --locked --offline` | Passed with Rust 1.96.0. Declared minimum 1.89 was not independently tested. |
| External Rust application | `cargo +stable run --offline --no-default-features` from a separate temporary consumer project | Passed against the facade by absolute path, outside this workspace; exercised actions, counters, spans, screens, workflows, aggregation and shutdown. |
| Native language bindings | `bash scripts/check-bindings.sh` | Passed against the release C library and debug Python/Node extensions: C ownership/concurrency smoke, three shared C-ABI conformance tests, Python and Node smoke, Go race/non-cgo tests, Dart analysis and isolate/FFI smoke. |
| Browser build | `PATH=/tmp/telemetry-wasm-tools/bin:$PATH bash packages/js/build-wasm.sh` | WASM release compilation and JavaScript glue generation passed with matching wasm-bindgen 0.2.129. |
| WASM behavior | `node packages/js/test/browser-smoke.mjs` | Passed using actual generated WASM under Node 22.21.0 and mocked HTTPS fetch. This is not a DOM/browser test. |
| TypeScript declarations | `tsc --noEmit --strict --lib ES2022,DOM --module nodenext --moduleResolution nodenext packages/js/index.d.ts packages/js/browser.d.ts` | Passed using an existing TypeScript 5.5.3 installation. No new npm dependency was added. |
| Schema package | `cargo package -p telemetry-schema --offline --allow-dirty` | Passed, including compilation of the extracted crate. Other packages remain unpublished source distributions. |

The current Rust workspace run passed 92 unit/integration tests and one documentation compilation test, including OTLP encoding, partial delivery, retries and shared ProtoJSON response parsing. The memory-only facade run separately passed five integration tests and its documentation test. The primary test compiler was Rust 1.102.0-nightly; the stable check above was additional verification.

Native script environment on this host:

```sh
GOCACHE=/tmp/telemetry-go-cache \
TELEMETRY_GO=/usr/local/go/bin/go \
TELEMETRY_DART=/opt/flutter/flutter/bin/cache/dart-sdk/bin/dart \
bash scripts/check-bindings.sh
```

Go was 1.26.3, Dart 3.10.4 and Python 3.12.3. Local socket tests required sandbox escalation: unrestricted runs passed after restricted runs failed with `Operation not permitted` while binding loopback sockets. No test was skipped to obtain the passing results.

Reviews found and verified fixes for persisted diagnostic session linkage, browser configuration mutation during initialization, independent browser flush deadlines, Go close deadlines behind active uploads, Python cleanup masking application exceptions, and collection after JavaScript shutdown starts. These checks do not establish a production security certification.

## OTLP and ClickStack integration

`bash scripts/check-otlp-collector.sh` passed against the official `otel/opentelemetry-collector-contrib:0.165.0` image. The SDK used its default OTLP/HTTP JSON exporter through the actual C ABI. The collector accepted **8 logs, 2 metric points and 1 span** on its standard OTLP endpoints and wrote all three signals through its file exporter. Assertions verified service identity, ERROR severity and redaction, signed delta metrics without unique labels, span IDs and durations, default-denied collection and consent withdrawal. The runner stops its temporary container and retains synthetic output under ignored `target/otlp-collector/`.

The final `scripts/check.sh`, stable workspace check and rebuilt `scripts/check-bindings.sh` passed after the response-parser correction. Native and browser exports now share exact ProtoJSON count decoding, including integral decimal/exponent forms and null-as-unset, with fractional underflow and rounding regressions. An independent two-record C-ABI fixture verified that legal partial-rejection representations report exactly one dropped record, rather than dropping the entire request.

The actual generated-WASM smoke passed with mocked OTLP responses, covering all three signals, no replay of accepted signals, raw ClickStack authorization, partial rejection, response limits, deadlines and consent changes between requests. TypeScript declarations passed strict checking. This remains a Node-hosted WASM check rather than a DOM/browser run. No new external runtime dependency was added; the existing Serde JSON dependency enables its `raw_value` feature for exact response parsing.

ClickStack's raw authorization header was verified in native HTTP and browser fixtures. Collector ingestion compatibility was established; a production ClickStack/ClickHouse database and UI were not deployed or tested. See [OpenTelemetry and ClickStack setup](opentelemetry.md).

Not established: other operating systems or architectures; Android/iOS application packaging; real browser/DOM behavior; Python wheel installation; signed or published releases; production gateway/database/dashboard/MCP E2E; native crash recovery; encrypted persistence; browser IndexedDB. See [the support matrix](support-matrix.md).

## Unified platform increment — 2026-12-03

| Check | Result |
|---|---|
| `bash scripts/check.sh` | Passed on Linux x86_64. Includes generated schemas, formatting, locked all-feature workspace tests, memory-only facade tests and all-target Clippy with warnings denied. |
| `bash scripts/check-bindings.sh` | Passed on the integrated checkout. C/Python/Node smoke, C ABI conformance, Go race and non-cgo tests, and Dart analysis and isolate/FFI smoke. |
| `cargo +1.89.0 check --offline --locked --workspace --all-features` | Passed using an isolated Rust 1.89.0 installation. Use the same target triple and lockfile to reproduce. |
| `bash scripts/check-server.sh` | Passed with DuckDB Python 1.4.5. The native C ABI recorded all three synthetic signals. The server recovered its WAL, archived the data, retained error/outbox state, and served a token-scoped archive. The CLI verified the sync, DuckDB inspected the Parquet, and MCP returned fixed aggregate results. A paired SQLite backup and Parquet copy restored into empty synthetic state and synced successfully. |
| `cargo tree --locked --offline -p telemetry-rust -p telemetry-ffi` | The default SDK dependency trees contain no server crate or Axum edge. |
| `systemd-analyze verify` | Passed static validation with a temporary copy pointing to the locally built server binary. The unit was not installed or started. |
| `bash scripts/check-otlp-collector.sh` and Docker build smoke | The current host's Docker Desktop daemon was unavailable. The older SDK Collector receipt above remains baseline evidence. |

The W0 native binding and Node-hosted WASM baseline passed from source
revision `9215c6e`. Scope for the integrated server check is local
Linux and synthetic data. The tests model interrupted seal boundaries and
include local service restart, backup and restore, and retryable backpressure.
Power loss, disk exhaustion, production-equivalent load, hosted ntfy delivery
and the native Windows/mobile/browser platform matrix remain open. See the
[implementation backlog](architecture/implementation-backlog.md) for per-package
acceptance gaps.

## Archive lifecycle continuation

On Linux, storage tests cover per-category/day partition selection, replay
of a pre-migration seal, retirement cleanup recovery, predecessor leases,
compaction intent boundaries, and a real SQLite `SQLITE_FULL` error induced
with a temporary page-count limit. The limit test confirms an incomplete
batch rolls back and can be retried after capacity returns.

The synthetic platform conformance adds process-kill recovery, a leased CLI
sync and local export, category-specific expiry, stale cursor rejection,
corrupt-retiree isolation, and fingerprint expiry with notification
delivery disabled. A Rust exporter integration also verifies gzip-capable
binary OTLP ingestion and durable metric retry deduplication. The Linux DuckDB worker uses an RSS watchdog and the
query memory/deadline limits. A low address-space clamp was removed after
reproducing allocator crashes with the installed wheel.

A six-second sample offered 1,000 records/s at batch size 64 with up to four
requests in flight. All 6,016 records were acknowledged and persisted,
with p95 13.016 ms and peak server RSS 17,204 KiB on a Linux i9-13900HX
host with 32 available logical CPUs. After restart the synthetic rows
sealed into 54,577 bytes of Parquet from 2,185,536 normalized JSON bytes.
This small repetitive workload uses an unpinned debug binary
(`f39d7de2dd3bd03ce9bcf3a108de163303ec9f00e9a7b3bb2d35eb745c6f814e`)
and leaves the 1-vCPU VPS acceptance gate open. See the
[benchmark harness](../benchmarks/README.md).

## Integrated acceptance evidence

| Check | Evidence |
|---|---|
| Workspace gates | `bash scripts/check.sh` passed schema drift checks, formatting, all-feature workspace tests, memory-only facade tests and all-target Clippy with warnings denied. `cargo +1.89.0 check --offline --locked --workspace --all-features` passed. The default SDK dependency trees for `telemetry-rust` and `telemetry-ffi` omit Axum and server crates. |
| Native binding conformance | `bash scripts/check-bindings.sh` rebuilt the Linux C, Python and Node libraries. Python/Node smoke, C ownership and concurrency, four shared C ABI conformance tests, Go race and non-cgo builds, and Dart analysis and isolate/FFI smoke passed. The command fixture exercises native metric-window opt-in, typed diagnostics, error grouping and registered context. |
| Server recovery and local analysis | `bash scripts/check-server.sh` exercises durable restart, checksummed Parquet, scoped CLI and MCP, backup restore and retirement. `cargo test --locked --offline -p telemetry-analysis -p telemetry-mcp --all-features -- --include-ignored` passed 12 analysis CLI tests with DuckDB 1.4.5 and 18 MCP tests, including exact filtered export, span statistics across two archive schemas and workflow outcomes. |
| Publication crash | `cargo test --locked --offline -p server-storage --test seal_process_kill` stops a child after Parquet rename and before the SQLite publication transaction. Restart recovered the accepted row once and preserved its retry identity. |
| Filesystem exhaustion | `bash scripts/check-filesystem-enospc.sh` passed in a networkless Linux QEMU guest with a dedicated 16 MiB ext4 disk. Kernel ENOSPC aborted ingestion atomically and prevented archive publication. After removing the filler and restarting, all three records sealed once and the retry identities remained valid. Receipt at `target/filesystem-enospc.Mym7oL/console.log`. |
| Notification delivery | `cargo test --locked --offline -p telemetry-server delivers_a_fixed_alert_over_verified_loopback_tls -- --ignored` passed. A temporary CA and leaf certificate authenticated a local synthetic HTTPS handler. The request used the fixed sanitized alert body. |
| systemd | The shipped unit passed static verification. A uniquely named transient user service returned HTTP 200 on readiness with `MemoryMax=512M`, `TasksMax=64`, `NoNewPrivileges=yes`, `UMask=0077` and private state. `systemctl --user show` reported `LoadState=not-found` after cleanup. Receipt at `target/synthetic-systemd-smoke.json`. |
| Browser | `bash packages/js/build-wasm.sh` with wasm-bindgen 0.2.129 and `node packages/js/test/browser-smoke.mjs` passed. Sandboxed headless Chromium 158.0.8127.107 also passed generated WASM and cross-origin synthetic OTLP logs, metrics and traces, including CORS, consent withdrawal, redaction and a retry after HTTP 503. Receipt at `target/chromium-wasm-conformance/run-xf79sou5/receipt.json`. [Chrome for Testing](https://googlechromelabs.github.io/chrome-for-testing/) |
| Android | Five native Rust SDK checks passed on a fresh read-only Android 14 x86_64 emulator using Rust 1.89.0 and Android NDK 27.0.12077973. Receipt at `target/android-native-conformance/session.v7IhGLiB/conformance.log`. |
| Windows | Fresh Windows 11 Pro VM build 26200. Rust 1.89.0 produced checksum-verified `x86_64-pc-windows-gnu` test executables. All five Rust SDK conformance tests and all 36 all-feature core tests passed, including SQLite persistence, consent, retry, metric windows and bounded remote settings. Receipts at `target/windows-conformance/final-sdk.log` and `target/windows-conformance/final-core.log`. |
| Release notices | `scripts/release-notices.py` collected declarations and shipped notices for 164 default server normal/build dependencies and 181 with Protobuf enabled. An integrated committed revision and a configured source host are needed to verify a live release pair. |

### Single-core synthetic server measurements

The locked release server ran with SQLite WAL synchronous FULL and one
logical CPU on a Linux x86_64 Intel Core i9-13900HX host. The server binary
SHA-256 was
`8e7e7aa8717790d76e3faee7c9f66fc730e19a0ff7cc00a5ce45703726835425`.
Each run used at most four concurrent requests and reconciled successful
acknowledgments against the journal and Parquet.

| Offer | Window and batch | Acknowledged and persisted | p50 / p95 / p99 | Peak RSS | CPU share of one core |
|---|---|---:|---|---:|---:|
| 1,000 records/s | 30 s, 64 | 30,016 | 1.213 / 4.065 / 10.519 ms | 34,000 KiB | 4% |
| 5,000 records/s | 12 s, 256 | 60,160 | 2.565 / 12.931 / 22.622 ms | 36,108 KiB | 19% |

The 5,000 records/s run with 64-record batches reached the server's default
20-requests-per-second app limit. It persisted 15,360 records and returned
HTTP 429 for the remaining requests. The 256-record run acknowledged all
60,160 records. The sustained run sealed 10,913,536 bytes of normalized
JSON into 496,621 bytes of Parquet after restart. Zstandard level 3 produced
87,753 bytes from the equivalent JSONL. The generated inputs repeat often
and favor compression. Receipts are
`target/synthetic-sustained-1000.json`, `target/synthetic-burst-5000.json`,
and `target/synthetic-burst-5000-batch256.json`. Reproduce with
`benchmarks/ingest.py --server target/release/telemetry-server --server-cpu 0
--workers 4 --seal-after` plus the duration, rate and batch size above.

The 90-second sample with the archive snapshot fix attempted 88,128 records
at a configured 1,000 records/s offer with 64-record batches. It acknowledged
and persisted 87,808 records and returned HTTP 429 for 320. Successful
requests had p50 6.237 ms, p95 157.759 ms and p99 526.377 ms. Peak RSS was
51,932 KiB and average server CPU was 5.05% of one core. The sample sealed
31,930,560 bytes of normalized JSON into 33 Parquet files totaling 1,038,875
bytes. The previous binary produced 384 files in a comparable 90-second
sample. The new server binary SHA-256 was
`e7d5c2ba71f02d3d3c9be77c12a6621c1a3d13922eab8388d53dc8a9b33d870f`.
Receipts at `target/synthetic-sustained-final.json` and
`target/synthetic-sustained-watermark.json`. The 15-second idle sample of
the previous binary measured 10,396 KiB peak RSS and 0.00% CPU at the
sampling resolution. Receipt at `target/synthetic-idle-final.json`.

The final binary ran a 60-second sample on logical CPU 4 with the SDK's
default 256-record batch size. It acknowledged and persisted all 60,160
records at 1,002.67 records/s. Successful request latency was 7.293 ms p50,
14.177 ms p95, and 30.249 ms p99. Peak RSS was 37,588 KiB and average
server CPU was 4.1% of one core. The sample sealed 21,869,056 normalized
JSON bytes into 24 Parquet files totaling 671,347 bytes. Comparable
Zstandard level-3 JSONL used 157,720 bytes. Receipt at
`target/synthetic-sustained-watermark-batch256.json`.

Remaining environment gates include isolated installation of the
system-wide unit, hardware power loss, native macOS/iOS, and
representative VPS load and hosted source verification. Local HTTPS
delivery uses synthetic alerts. Test against the intended ntfy provider
when a dedicated test destination is available.

## Docker and Collector follow-up

Docker Desktop engine 28.5.1 completed both checks after restart.

| Check | Result |
|---|---|
| `bash scripts/check-otlp-collector.sh` | `otel/opentelemetry-collector-contrib:0.165.0` accepted eight logs, two metric points, and one span from the C ABI SDK. The file exporter output passed the consent, redaction, and signal assertions. Receipt at `target/otlp-collector/run.lQqzas84/telemetry.json`. |
| `docker build -f deployment/docker/Dockerfile -t telemetry-server:codex-smoke .` | Locked release server and CLI built successfully. Local image ID `sha256:d63c92d393a9edeb84a966999fede376b04e175cbd98c2bcbf3e7240f2f038ce`. |
| `python3 tests/docker_server_conformance.py --image telemetry-server:codex-smoke` | The image ran as UID 65532 with a read-only root filesystem, a private data volume, and networking disabled apart from container loopback. It acknowledged one record per OTLP signal, denied archive access to the ingestion credential, and recovered all three records after restart. The bundled CLI downloaded and verified all three Parquet files. The test removed its container and volume. Receipt at `target/completion-docker-conformance.log`. |

## Multi-app HTTPS ingestion and download

`python3 tests/docker_multitenant_conformance.py target/production-release-2da9f55a1756 --output target/multitenant-conformance-2da9f55-verified`
passed against the source-bound Docker release. The test requires the
native FFI build, `telemetry-analysis`, and `TELEMETRY_DUCKDB_PYTHON` pointing
to Python with DuckDB available.

Six independent native SDK sessions generated synthetic OTLP for two apps.
The test submitted both apps' traffic concurrently using plain JSON and
gzip over loopback HTTPS. Each app downloaded 39 records in five Parquet
files, covering 30 logs, six signed metric points, and three spans.
Per-app CSV, JSONL, and Parquet exports each contained all 39 rows and
exactly 18 rows after filtering to diagnostics.

Archive verification covered INFO, WARN, ERROR, CRITICAL, and FATAL,
consented workflow linkage, and redaction. SDK TRACE and DEBUG counters
remained local. The server rejected unregistered vocabulary, denied
cross-app ingestion and reads, and kept ingestion-only and analysis-only
credentials separate. Replaying a log batch left counts unchanged.
HTTPS file bodies matched the CLI's checksum-verified downloads. Byte
ranges, ETags, and incremental sync were also verified. After SQLite
integrity checks and restore into a fresh Docker volume, each app again
downloaded five byte-identical Parquet files.

The local receipt at `target/multitenant-conformance-2da9f55-verified/receipt.json`
records the per-app results. The locked server suite with optional
Protobuf passed 30 tests, and its separate synthetic HTTPS alert-delivery
test passed.

## Fleet access and load

The [fleet capacity report](operations/fleet-capacity.md)
records the 1,000-app upload isolation checks, journal recovery, and archive
publication measurements. The earlier HTTPS rehearsal covers decoded
downloads and export formats with independent native SDK sessions.

## Admin REST provisioning

`python3 tests/admin_api_conformance.py --server target/debug/telemetry-server`
passed against a disposable loopback instance. It registered apps on an
empty shard, uploaded immediately, rotated and revoked scoped upload keys,
verified role separation and one-time key responses, and checked that
managed apps still accepted uploads after restart with the admin API
disabled. The workspace suite also verifies inherited worker policies and
transactional rollback if the first upload key cannot be saved.

## Separate listener ports

`python3 tests/separate_ports_conformance.py --server target/debug/telemetry-server`
passed against three loopback listeners. It verified OTLP upload, analysis
settings and checksummed Parquet download, and both admin interfaces.
Requests sent to the wrong port returned HTTP 404. The test also covered
credential checks on the correct listeners, duplicate and occupied ports,
rejection of non-loopback binds, and the disabled admin socket.
