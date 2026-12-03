# Fleet capacity and access

One server can register up to 1,024 apps. Give each instrumented app its own
ingestion credential. The server binds ingestion to that app and checks
the app identity in the request. Upload credentials cannot read settings,
manifests, files, errors, or alerts. Keep analysis credentials on trusted
operator systems. Each analysis credential can read its assigned app.
Administrators use `/admin/login` to inspect apps and issue scoped tokens.
See [application configuration](local-ingestion.md#applications-and-credentials)
and the [download CLI](../../crates/telemetryctl/README.md).

## Plan from events and request sizes

Size from fleet-wide average and peak records per second, the ordinary
records per request, compressed and expanded payload sizes, and the
retention period. A thousand configured apps is an identity capacity.
Peak load and retained storage depend on the activity of those apps.
Estimate the fleet rate from simultaneously active installations times
records per installation per second. Measure requests per second too.
Smaller batches increase request overhead at the same record rate.

For 1,000 apps with 1,000 active installations each, one upload per
installation per hour averages about 278 requests/s across the fleet.
One upload per minute averages about 16,667 requests/s. Multiply by the
number of signal requests an installation sends in that interval.
Size for the busiest apps and synchronized bursts in addition to the average.

An instance has one SQLite ingestion journal and four shared body and
decode slots. Validated requests enter a bounded queue and share a
durable commit. Each app defaults to 20 requests per second and can be
configured up to 200. The server returns
retryable HTTP 429 at that app's limit and HTTP 503 when shared capacity
or storage is under pressure. Use the SDK queue and retry settings to
size how much buffering clients can tolerate. Measure the fleet at real
client batch sizes, including app startup bursts and retry traffic.

Measure normalized Parquet bytes per record and archive files per day
using representative traffic. Add journal and WAL growth, compaction
space, reserve, and backups to the retention budget. Include SQLite
deduplication markers, which can remain for 31 days after delivery.
One archive file
covers one app, category, signal and received UTC day. A busy fleet can
create many small files at each seal window, even when the data volume
is modest.

For a large archive, use a dedicated filesystem with a free-space
reserve. The optional application-level byte quota scans the flat
archive directory and stops at 100,000 entries. Reserve-only mode
checks the filesystem without that scan. If one server reaches its
measured capacity or archive budget, split apps across independent
instances with their own journals, archives, credentials, and HTTPS
endpoints.

Assign each app to a shard and set the SDK endpoint for that app to its
shard's HTTPS URL. Maintain that mapping for the app's analysis credential
and CLI cache as well. Validate per-shard headroom with a representative
mix of busy apps and ordinary apps before routing production traffic.

## Measure before rollout

Use the [fleet benchmark](../../benchmarks/fleet_ingest.py) to measure
a disposable local instance. It verifies all configured synthetic
tenants, replays a stable event identity in each app, and reconciles
acknowledged row counts by app and signal with durable storage after
restart. With `--seal-after`, it waits for the archive catalog to catch
up and checks that every cataloged file exists at the expected size.
Use `--require-all` to fail a run that returns rejected or ambiguous
load responses. Check the attempted rate in the report to verify that
the load generator reached the target.

Use `--installations-per-app` to model individual uploads from a
population of clients and `--require-installation-coverage` to fail if
any modeled client sends no request. Installation IDs stay in the
benchmark schedule. To run independent shards, pass different
`--app-offset` values so each instance receives a distinct app range.
Give each benchmark shard its own scratch storage and keep the offered
rate within the client's ability to generate traffic.

```sh
python3 benchmarks/fleet_ingest.py --server target/release/telemetry-server \
  --apps 1000 --seconds 300 --rate 1000 --batch-size 64 --workers 4 \
  --require-all --seal-after --seal-timeout 240
```

Run the same workload on the target VPS and through its actual HTTPS
proxy before using the results as a production capacity estimate.
Exercise the configured storage quota and compaction policies with a
representative retained archive. Check that the journal backlog stays
bounded during sustained load and that the archive catches up after
bursts. The administrator's `/admin/storage` view shows the current
journal record and byte counts across the fleet.

## Baseline measurements before group commit

The test binary ran on one logical CPU of an Intel Core i9-13900HX,
with SQLite WAL synchronous FULL and plain HTTP JSON on loopback.
Each run configured 1,000 synthetic apps. The first run sent and replayed
the same log identity within each app. Every app retained exactly one
record, and all 1,000 records survived restart and were published into
1,000 Parquet files. Publication after readiness took 85.4 seconds.

| Target rate | Batch | Window | Acknowledged load records | Accepted rate | p95 HTTP 200 | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|
| 5,000 records/s | 128 | 25 s | 113,536 | 4,540/s | 198 ms | 27,876 KiB |
| 10,000 records/s | 256 | 25 s | 250,112 | 10,004/s | 39 ms | 26,640 KiB |

Both 25-second runs recovered every acknowledged record after restart and
recorded zero ambiguous or rejected records. The 10,000/s run had only
3,183 records sealed shortly after restart, out of 251,112 durable rows
including the reach pass. This measures a short ingestion burst with a
large journal backlog. The archive publication measurement is the
separate, one-record-per-app run above.

At an offered 10,001 records/s for 60 seconds, the first build accepted
252,160 records and returned HTTP 503 for 347,904. Reducing the worker's
pause while it had a backlog from 25 ms to 5 ms increased the accepted
count to 336,384 in the same profile. The updated build returned HTTP 503
for 263,680 records and persisted all accepted counts across all 1,000
apps. After restart, publication finished in 31.3 seconds and the catalog
contained 337,384 rows in 2,305 files, including the reach pass. This
profile exceeded the single instance's capacity.

At the plan's sustained target of 1,000 records/s, the updated build
accepted all 298,816 offered records in five minutes, or 996 records/s.
The load used 64-record batches and four client workers. Successful
requests measured 7.5 ms p50, 84.1 ms p95, and 217.4 ms p99. Peak RSS
was 29,576 KiB and average server CPU was 8.45% of one logical CPU.
The journal backlog fell to 4,992 records by the end of the run.
After restart, publication finished in 2.4 seconds with 299,816 rows
in 5,631 Parquet files, including the reach pass. Those files occupied
47,694,524 bytes before filesystem allocation overhead.

A 25-second burst using 256-record batches accepted all 131,328 offered
records at 5,253/s. It reached 513 apps during the burst itself, after
the initial reach pass checked all 1,000. Publication finished 29.7
seconds after restart. A second 25-second burst used 128-record batches
and reached all 1,000 apps during load. It offered 5,503 records/s,
accepted 5,334/s, and returned HTTP 503 for 4,224 records. The server
kept every acknowledged count after restart, and publication finished
in 103.6 seconds. Smaller batches and a broader spread of active apps
change the request rate and archive work at similar record rates.

A 60-second run with 256-record batches and all 1,000 apps offered
5,052 records/s. It accepted 301,568 records at 5,026/s and returned
HTTP 503 `ingestion busy` for six batches totaling 1,536 records. Every
acknowledged count survived restart. At the end of load the journal
still held 245,248 unsealed records, near its 250,000-record limit.
See `target/fleet-1000-5000rps-worker-60s.json`.

A 30-second single-record profile across all 1,000 apps offered 998
requests/s and accepted 249/s. All 22,464 rejected requests returned
HTTP 503 `ingestion busy`. The journal stayed below its row limit and
every acknowledged count survived restart. This profile needs a separate
capacity budget from the 64-record batches in the five-minute run.
See `target/fleet-1000-unbatched-30s.json`.

Receipts at `target/fleet-1000-reach.json`, `target/fleet-1000-5000rps.json`,
`target/fleet-1000-10000rps.json`, `target/fleet-1000-10000rps-60s.json` and
`target/fleet-1000-10000rps-worker-60s.json`. The five-minute receipt and
journal samples are at `target/fleet-1000-1000rps-300s.json` and
`target/fleet-1000-1000rps-samples.jsonl`. Burst receipts are at
`target/fleet-1000-5000rps-worker-25s.json` and
`target/fleet-1000-5000rps-wide-burst.json`. The workspace tests also verified
1,000 paired upload and analysis credentials and rejection of upload
credentials at all protected read routes.

## Group commit measurements

The final server build tested on the same Intel Core i9-13900HX accepted
56,914 one-record requests across 1,000 apps in 60 seconds. It ran on
one logical CPU with a journal on the host's NVMe-backed ext4 storage.
The offered and accepted rate was 948 requests/s with zero rejected or
ambiguous requests. Successful HTTP responses had p95 latency of 23.2 ms
and p99 of 59.1 ms. Peak server RSS was 34,788 KiB. All 57,914 unique
rows, including the reach pass, survived process restart. The 60-second
run finished before its first scheduled seal.

The workload modeled 4,000 installations per app and actually exercised
56,914 installations in the load window. Its receipt is
`target/fleet-scale-nvme-unbatched.json`. The earlier unbatched baseline
accepted 249/s with eight workers over 30 seconds. This run used 24
workers over 60 seconds, and both runs made new loopback connections.

Eight shards then exercised 1,000,000 synthetic installations, one
single-record upload each across 1,000 disjoint apps. Each shard had
125 apps, 125,000 installation uploads, one logical CPU, and separate
RAM-backed journal and archive storage. The strict 170-second test
accepted every upload with zero rejections or ambiguous responses.
All 1,001,000 unique rows, including reach records, survived process
restart and were published into 6,000 cataloged Parquet files. Each
archive caught up within 5.4 seconds of restart readiness. Per-shard
p95 HTTP latency ranged from 10.5 to 13.7 ms.

The eight-shard run averaged 5,882 uploads/s across the full window,
which included idle time after each shard reached its request cap.
The RAM-backed volumes isolate this test from physical disk latency.
Use the NVMe profiles and production storage tests when sizing disk
throughput and retained data. The eight receipts are under
`target/fleet-million-installations-final/`. The initial sharded run
returned 33,584 retryable 503s and produced 45,000 files. The final run
used bounded decoder waiting and larger seal snapshots.

A separate two-minute NVMe-backed shard run across 125 apps accepted
all 69,323 single-record uploads at the achieved rate of 577/s.
The load generator fell short of its 1,200/s target on the shared host.
The worker sealed 6,180 records during load. After restart it finished
publishing all 69,448 rows, including reach records, in 412 Parquet
files and took 44.7 seconds to catch up. Successful responses had
p95 latency of 100.5 ms. See `target/fleet-scale-nvme-shard-soak.json`.
