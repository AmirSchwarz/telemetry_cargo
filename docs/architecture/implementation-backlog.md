# Telemetry platform implementation backlog

The starting point is `9215c6e`, Cargo workspace 0.1.0, edition 2021, and
declared minimum Rust 1.89. Default Cargo members are `telemetry-rust` and
`telemetry-ffi`. Rust apps use `telemetry_rust::init`. Native bindings use
the C ABI declared in `include/telemetry.h` or the PyO3 and N-API crates.
The browser binding uses WebAssembly. `schemas/generate.py --check` checks
the generated built-in registry assets.

The baseline implements OTLP/HTTP JSON for logs, metrics and standalone
spans, legacy JSON, per-category consent defaulting off, and an optional
SQLite client queue. The client already consumes partial-success responses,
applies retry backoff, and redacts diagnostic text. Legacy error records
carry their semantic code with OTLP severity 17. Metric increments carry
signed nonmonotonic DELTA points. See the
[SDK wire contract](../otlp-implementation-contract.md).

| Package | Implemented | Open acceptance gates |
| --- | --- | --- |
| W0 Baseline and contracts | SDK baseline, ADRs, golden SDK fixtures, approved AGPL transition, configurable and revision-bound source offer, Cargo notice inventory | Produce and verify a release binary and corresponding-source pair from a committed integrated revision. Review notices for each shipped artifact. |
| W1 Auth and OTLP | Per-app credentials, configured app registry and intake rate limits, allowlisted vocabularies, bounded JSON and gzip, optional binary Protobuf for documented SDK shapes, partial success | Further entity-specific quotas and generic OTLP coverage beyond the documented subset |
| W2 Journal, catalog and Parquet | Durable WAL acknowledgment and processing, typed ZSTD Parquet with metric temporality and histogram fields and typed span times, logical app/category/day/signal partitions, checksummed recoverable seals, recovery from Linux process kill and ext4 ENOSPC | Hardware power-loss validation |
| W3 Errors and alerts | BLAKE3 fingerprints, audited state transitions, release/platform dimensions, burst, failure rate, release regression, span duration, heartbeat, storage and ingestion alert rules, durable outbox, ntfy, UTC quiet hours and configurable repeat-alert cooldown with summaries | Delivery verified against a synthetic HTTPS receiver. An external provider test still needs a designated endpoint. |
| W4 Retention and compaction | App/category and fingerprint expiry, opt-in global quota eviction and explicit app/category archive quotas, sampled disk reserve, dedup pruning, revisioned retirements, durable read leases, predecessor grace, optional same-partition compaction with lineage | Continuous-load compaction scheduling and recovery drills on target storage |
| W5 SDK severity and transport | Structured reports with seven severity levels, registered grouping keys and context pairs, priority queue, opt-in 60-second counter and histogram windows, JSON gzip and Protobuf, stable metric delivery IDs, native JSON commands and a compiled C ABI fixture | Typed convenience methods in the language wrappers and equivalent browser aggregation/sampling commands |
| W6 Administration and read API | Argon2id bootstrap, sessions, CSRF, optional replay-protected TOTP, multi-app views, scoped token issue and revoke, error inbox, alerts/storage, filtered journal metadata, source offer, manifest leases and ranged downloads | Editing application and vocabulary configuration through the UI and additional settings/audit views. Optional server queries remain disabled. |
| W7 CLI, local analysis and MCP | Leased checksum sync and replacement handling, exact date/category/release-filtered CSV/JSONL/Parquet export, DuckDB comparison, span and workflow summaries, MCP app/schema/releases, aggregate tools and opt-in scoped sync and paged error groups | Verify the runbook against an operator-managed deployment |
| W8 Deployment and hardening | Container and systemd definitions, Docker image build and nonroot restart/download smoke, Collector interoperability, TLS/private-state setup, local SDK-to-MCP recovery, backup/restore, one-core synthetic benchmark and release-pair tooling | System unit installation in isolation, representative 1-vCPU VPS load and final artifact audit |
| W9 Platform and crash integration | Opt-in Unix Rust panic and unclean-exit markers, authenticated and locally bounded scheduling settings, SDK checks on Linux, Windows 11, an Android 14 emulator and real Chromium | macOS/iOS, additional platform adapters and native fatal crash markers |

The MVP ends at W8. W9, minidumps and server-side query execution have
separate acceptance gates. The baseline uses `scripts/check.sh`,
`scripts/check-bindings.sh` and `scripts/check-otlp-collector.sh`. Record
new runtime validation in the [validation report](../validation.md).
