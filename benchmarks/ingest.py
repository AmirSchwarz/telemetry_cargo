#!/usr/bin/env python3
"""Measure a disposable local telemetry server with synthetic SDK-shaped JSON."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import copy
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import platform
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid


SIGNALS = ("logs", "metrics", "traces")
ROOT = Path(__file__).resolve().parents[1]
APP = "example.app"
REJECTED = {"logs": "rejectedLogRecords", "metrics": "rejectedDataPoints", "traces": "rejectedSpans"}
MAX_REQUESTS = 100_000
SEAL_TIMEOUT_SECONDS = 60
ARCHIVE_READ_TIMEOUT_SECONDS = 30


def options():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path, help="built telemetry-server executable")
    parser.add_argument("--seconds", type=float, default=5)
    parser.add_argument("--batch-size", type=int, default=32, help="records per one-signal request")
    parser.add_argument("--workers", type=int, default=4, help="maximum concurrent requests")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--rate", type=float, help="target offered events per second; omit to send bursts")
    mode.add_argument("--idle", action="store_true", help="measure the ready server without ingestion")
    parser.add_argument("--server-cpu", type=int, help="pin the disposable Linux server to one available logical CPU")
    parser.add_argument("--seal-after", action="store_true", help="restart and measure Parquet sealing separately")
    parser.add_argument("--fixture", type=Path, default=ROOT / "tests/fixtures/otlp-sdk-v1.json")
    config = parser.parse_args()
    if not 0.1 <= config.seconds <= 120:
        parser.error("--seconds must be between 0.1 and 120")
    if not 1 <= config.batch_size <= 512 or not 1 <= config.workers <= 16:
        parser.error("--batch-size must be 1–512 and --workers 1–16")
    if config.rate is not None and not 1 <= config.rate <= 50_000:
        parser.error("--rate must be between 1 and 50,000")
    if config.idle and config.seal_after:
        parser.error("--seal-after requires an ingestion workload")
    if config.server_cpu is not None and (
        not hasattr(os, "sched_getaffinity")
        or config.server_cpu not in os.sched_getaffinity(0)
        or shutil.which("taskset") is None
    ):
        parser.error("--server-cpu needs an available Linux CPU and taskset")
    config.server = config.server.resolve()
    return config


def payloads(fixture):
    log = fixture["/v1/logs"]["resourceLogs"][0]["scopeLogs"][0]
    metric = fixture["/v1/metrics"]["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]["sum"]
    span = fixture["/v1/traces"]["resourceSpans"][0]["scopeSpans"][0]
    return (log, "logRecords"), (metric, "dataPoints"), (span, "spans")


def request_body(fixture, signal, request_id, count, timestamp):
    document = copy.deepcopy(fixture[f"/v1/{signal}"])
    documents = dict(fixture)
    documents[f"/v1/{signal}"] = document
    location, key = payloads(documents)[SIGNALS.index(signal)]
    original = location[key][0]
    records = []
    for index in range(count):
        record = copy.deepcopy(original)
        if signal == "metrics":
            record["timeUnixNano"] = str(timestamp)
        else:
            unique = uuid.UUID(f"00112233-4455-4677-8899-{request_id * count + index:012x}")
            for attribute in record["attributes"]:
                if attribute["key"] == "telemetry.event_id":
                    attribute["value"]["stringValue"] = str(unique)
                    break
            if signal == "logs":
                record["timeUnixNano"] = str(timestamp)
            else:
                record["traceId"] = unique.hex
                record["spanId"] = unique.hex[16:]
                record["startTimeUnixNano"] = str(timestamp - 125_000)
                record["endTimeUnixNano"] = str(timestamp)
        records.append(record)
    location[key] = records
    return json.dumps(document, separators=(",", ":")).encode()


class Workload:
    def __init__(self, config, fixture, port, token):
        self.config = config
        self.fixture = fixture
        self.port = port
        self.token = token
        self.started = time.monotonic()
        self.until = self.started + config.seconds
        self.next_id = 0
        self.lock = threading.Lock()

    def ticket(self):
        with self.lock:
            now = time.monotonic()
            if now >= self.until or self.next_id >= MAX_REQUESTS:
                return None
            request_id = self.next_id
            run_at = now
            if self.config.rate is not None:
                run_at = max(now, self.started + request_id * self.config.batch_size / self.config.rate)
                if run_at >= self.until:
                    return None
            self.next_id += 1
        return request_id, run_at

    def send(self):
        status_counts = Counter()
        accepted = Counter()
        rejected = Counter()
        latencies = []
        raw_bytes = 0
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            while (ticket := self.ticket()) is not None:
                request_id, run_at = ticket
                delay = run_at - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                signal = SIGNALS[request_id % len(SIGNALS)]
                count = self.config.batch_size
                body = request_body(self.fixture, signal, request_id, count, time.time_ns())
                raw_bytes += len(body)
                start = time.perf_counter_ns()
                try:
                    connection.request(
                        "POST", f"/v1/{signal}", body,
                        {
                            "Content-Type": "application/json",
                            "Authorization": f"Bearer {self.token}",
                            "Connection": "close",
                        },
                    )
                    with connection.getresponse() as response:
                        data = response.read(64 * 1024 + 1)
                        if len(data) > 64 * 1024:
                            raise ValueError("oversized response")
                        if response.status == 200:
                            dropped = int(json.loads(data).get("partialSuccess", {}).get(REJECTED[signal], 0))
                            if not 0 <= dropped <= count:
                                raise ValueError("invalid partial success count")
                            accepted[signal] += count - dropped
                            rejected["partial_success"] += dropped
                            latencies.append(time.perf_counter_ns() - start)
                        else:
                            rejected[f"http_{response.status}"] += count
                        status_counts[str(response.status)] += 1
                except (OSError, http.client.HTTPException, ValueError):
                    rejected["ambiguous_transport_or_response"] += count
                    status_counts["ambiguous"] += 1
                    connection.close()
        finally:
            connection.close()
        return status_counts, accepted, rejected, latencies, raw_bytes


def nearest_rank_ms(values, percentile):
    if not values:
        return None
    return round(values[math.ceil(percentile * len(values)) - 1] / 1_000_000, 3)


def cpu_model():
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith(("model name", "Hardware")):
                return line.partition(":")[2].strip()
    except OSError:
        pass
    return platform.processor() or None


def proc_usage(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        fields = stat[stat.rindex(")") + 2:].split()
        seconds = (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
        status = Path(f"/proc/{pid}/status").read_text().splitlines()
        peak_kib = next(int(line.split()[1]) for line in status if line.startswith("VmHWM:"))
        return seconds, peak_kib
    except (OSError, ValueError, IndexError, StopIteration, AttributeError):
        return None, None


def snapshot(path, include_normalized_bytes=False):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        sealed = dict(db.execute(
            "SELECT signal, SUM(row_count) FROM ingestion_archive_files GROUP BY signal"
        ))
        pending = dict(db.execute(
            "SELECT signal, COUNT(*) FROM ingestion_journal WHERE archive_file_id IS NULL GROUP BY signal"
        ))
        stored = {signal: sealed.get(signal, 0) + pending.get(signal, 0) for signal in SIGNALS}
        raw_json = None
        if include_normalized_bytes and not sealed:
            raw_json = db.execute(
                "SELECT COALESCE(SUM(length(CAST(payload AS BLOB))), 0) FROM ingestion_journal"
                " WHERE archive_file_id IS NULL"
            ).fetchone()[0]
        return stored, sealed, pending, raw_json


def disk_usage(root):
    result = {}
    paths = [root / "journal.sqlite", root / "journal.sqlite-wal", root / "journal.sqlite-shm"]
    paths.extend((root / "archive").glob("*.parquet"))
    for path in paths:
        if path.is_file():
            stat = path.stat()
            kind = "parquet" if path.suffix == ".parquet" else path.name
            entry = result.setdefault(kind, {"files": 0, "bytes": 0, "allocated_bytes": None})
            entry["files"] += 1
            entry["bytes"] += stat.st_size
            if hasattr(stat, "st_blocks"):
                entry["allocated_bytes"] = (entry["allocated_bytes"] or 0) + stat.st_blocks * 512
    return result


def measure_archive(database, directory):
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute(
            "SELECT id, row_count, byte_size FROM ingestion_archive_files"
            " WHERE reclaimed = 1 ORDER BY id"
        ).fetchall()
    paths = [directory / f"archive-{file_id:020}.parquet" for file_id, _, _ in rows]
    if any(path.stat().st_size != expected for path, (_, _, expected) in zip(paths, rows)):
        raise RuntimeError("Archived file does not match the catalog byte size")
    return paths, sum(row_count for _, row_count, _ in rows), sum(size for _, _, size in rows)


def parquet_payload_sizes(paths):
    if not paths:
        return None
    python = os.environ.get("TELEMETRY_DUCKDB_PYTHON", sys.executable)
    job = {
        "paths": [str(path) for path in paths],
        "zstd": shutil.which("zstd"),
    }
    worker = r"""
import json
import subprocess
import sys
import tempfile
import duckdb

job = json.load(sys.stdin)
with duckdb.connect(':memory:', config={'threads': '1', 'memory_limit': '64MB'}) as db:
    query = "SELECT payload_json FROM read_parquet(?) ORDER BY sequence"
    with tempfile.TemporaryFile() as output:
        compressor = None
        if job["zstd"]:
            compressor = subprocess.Popen(
                [job["zstd"], "-q", "-3", "-c"],
                stdin=subprocess.PIPE, stdout=output, stderr=subprocess.DEVNULL,
            )
        rows = 0
        raw_bytes = 0
        cursor = db.execute(query, [job["paths"]])
        try:
            while batch := cursor.fetchmany(1024):
                for payload, in batch:
                    encoded = payload.encode("utf-8")
                    rows += 1
                    raw_bytes += len(encoded)
                    if compressor is not None:
                        compressor.stdin.write(encoded + b"\n")
            if compressor is not None:
                compressor.stdin.close()
                if compressor.wait(timeout=5) != 0:
                    raise RuntimeError("zstd failed")
            print(json.dumps({
                "rows": rows,
                "normalized_json_bytes": raw_bytes,
                "jsonl_zstd_bytes": output.tell() if compressor is not None else None,
            }))
        finally:
            if compressor is not None and compressor.poll() is None:
                compressor.kill()
                compressor.wait()
"""
    try:
        result = subprocess.run(
            [python, "-I", "-c", worker], input=json.dumps(job),
            text=True, capture_output=True, timeout=ARCHIVE_READ_TIMEOUT_SECONDS,
        )
        return json.loads(result.stdout) if result.returncode == 0 else None
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return None


def seal_after(config, root, port, environment, expected_rows, raw_json):
    started = time.monotonic()
    process = launch(config.server, root, port, environment, config.server_cpu)
    try:
        until = time.monotonic() + SEAL_TIMEOUT_SECONDS
        while True:
            paths, row_count, parquet_bytes = measure_archive(root / "journal.sqlite", root / "archive")
            if row_count >= expected_rows or time.monotonic() >= until or process.poll() is not None:
                break
            time.sleep(0.1)
    finally:
        stop(process)
    seal_elapsed = time.monotonic() - started
    complete = row_count == expected_rows
    decoded = parquet_payload_sizes(paths) if complete else None
    if decoded is not None and decoded["rows"] != row_count:
        raise RuntimeError("Parquet row count does not match the committed catalog")
    scanned_json = decoded["normalized_json_bytes"] if decoded else None
    if raw_json is not None and scanned_json is not None and raw_json != scanned_json:
        raise RuntimeError("Parquet normalized JSON bytes differ from the committed journal")
    exact_json = (scanned_json if scanned_json is not None else raw_json) if complete else None
    return {
        "complete": complete,
        "duration_seconds": round(seal_elapsed, 3),
        "reclaimed_catalog_rows": row_count,
        "parquet_files": len(paths),
        "parquet_bytes_including_metadata": parquet_bytes,
        "normalized_json_bytes": exact_json,
        "normalized_json_byte_source": (
            "sealed Parquet payload_json UTF-8 bytes" if complete and scanned_json is not None
            else "pre-seal SQLite payload UTF-8 bytes" if complete and raw_json is not None
            else None
        ),
        "raw_normalized_json_to_parquet_ratio": (
            round(exact_json / parquet_bytes, 4) if exact_json is not None and parquet_bytes else None
        ),
        "jsonl_zstd_bytes_level_3": decoded["jsonl_zstd_bytes"] if decoded else None,
    }


def launch(binary, root, port, environment, cpu):
    log = (root / "server.log").open("w+", encoding="utf-8")
    command = [binary] if cpu is None else ["taskset", "-c", str(cpu), binary]
    process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log, stderr=log, env=environment)
    try:
        deadline = time.monotonic() + 10
        while process.poll() is None and time.monotonic() < deadline:
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            try:
                connection.request("GET", "/health/ready")
                with connection.getresponse() as response:
                    if response.status == 200 and (
                        response.getheader("X-Telemetry-Source-Revision")
                        == environment["TELEMETRY_SOURCE_REVISION"]
                    ):
                        return process
            except (OSError, http.client.HTTPException):
                pass
            finally:
                connection.close()
            time.sleep(0.1)
        log.seek(0)
        raise RuntimeError(f"Local server startup failed: {log.read(4_096)}")
    except BaseException:
        stop(process)
        raise
    finally:
        log.close()


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(5)


def run(config, root):
    fixture_bytes = config.fixture.read_bytes()
    fixture = json.loads(fixture_bytes)
    with config.server.open("rb") as binary:
        binary_checksum = hashlib.file_digest(binary, "sha256").hexdigest()
    # Validate that the three source objects exist before the test starts.
    for location, key in payloads(fixture):
        assert len(location[key]) == 1, "expected the pinned one-record SDK fixture"
    archive = root / "archive"
    archive.mkdir(mode=0o700)
    tokens = subprocess.check_output(
        [config.server, "generate-ingestion-token"], text=True, timeout=10,
    )
    credentials = dict(line.split("=", 1) for line in tokens.splitlines())
    token = credentials["token"]
    (root / "ingest.hash").write_text(credentials["hash"], encoding="ascii")
    (root / "vocabulary.json").write_text(json.dumps({
        "releases": ["1.0.0"],
        "platforms": ["linux"],
        "sdk_versions": ["0.1.0"],
        "properties": {"error": {"code": ["import.failed"]}},
        "metrics": ["documents.imported"],
        "spans": ["document.ocr"],
    }), encoding="utf-8")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    environment = {key: value for key, value in os.environ.items() if not key.startswith("TELEMETRY_")}
    environment.update({
        "TELEMETRY_APP_ID": APP,
        "TELEMETRY_BIND": f"127.0.0.1:{port}",
        "TELEMETRY_INGESTION_HASH_FILE": str(root / "ingest.hash"),
        "TELEMETRY_VOCABULARY_FILE": str(root / "vocabulary.json"),
        "TELEMETRY_JOURNAL_PATH": str(root / "journal.sqlite"),
        "TELEMETRY_ARCHIVE_DIRECTORY": str(archive),
        "TELEMETRY_SOURCE_URL": "https://example.invalid/synthetic-source",
        "TELEMETRY_SOURCE_REVISION": uuid.uuid4().hex + uuid.uuid4().hex[:8],
    })
    process = launch(config.server, root, port, environment, config.server_cpu)
    try:
        cpu_start, _ = proc_usage(process.pid)
        workload = Workload(config, fixture, port, token)
        if config.idle:
            outcomes = []
        else:
            with ThreadPoolExecutor(max_workers=config.workers) as executor:
                outcomes = list(executor.map(lambda _: workload.send(), range(config.workers)))
        if config.rate is not None or config.idle:
            remaining = workload.until - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
        elapsed = time.monotonic() - workload.started
        cpu_end, peak_rss = proc_usage(process.pid)
        status_counts = Counter()
        acknowledged = Counter()
        rejected = Counter()
        latencies = []
        for statuses, accepted, failures, samples, _ in outcomes:
            status_counts.update(statuses)
            acknowledged.update(accepted)
            rejected.update(failures)
            latencies.extend(samples)
        latencies.sort()
        stored, sealed, pending, raw_json = snapshot(
            root / "journal.sqlite", include_normalized_bytes=config.seal_after,
        )
        expected = {signal: acknowledged[signal] for signal in SIGNALS}
        # A network failure can occur after commit, so keep its accounting explicit.
        unexplained = sum(stored[signal] - expected[signal] for signal in SIGNALS)
        receipt_consistent = all(stored[signal] >= expected[signal] for signal in SIGNALS) and (
            unexplained <= rejected["ambiguous_transport_or_response"]
        )
        cpu_seconds = cpu_end - cpu_start if cpu_start is not None and cpu_end is not None else None
        report = {
            "host": {
                "os": platform.platform(),
                "machine": platform.machine(),
                "cpu": cpu_model(),
                "logical_cpus": os.cpu_count(),
                "process_available_cpus": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
            },
            "config": {
                "server": str(config.server),
                "server_cpu": config.server_cpu,
                "server_sha256": binary_checksum,
                "sdk_fixture_sha256": hashlib.sha256(fixture_bytes).hexdigest(),
                "duration_seconds": config.seconds,
                "mode": "idle" if config.idle else ("sustained" if config.rate is not None else "burst"),
                "target_events_per_second": config.rate,
                "batch_size": config.batch_size,
                "max_in_flight_requests": config.workers,
                "max_request_count": MAX_REQUESTS,
                "seal_after": config.seal_after,
                "fsync": "SQLite WAL synchronous FULL",
            },
            "elapsed_seconds": round(elapsed, 3),
            "attempted_records": workload.next_id * config.batch_size,
            "request_bytes": sum(outcome[4] for outcome in outcomes),
            "response_counts": dict(status_counts),
            "acknowledged_records_by_signal": expected,
            "rejected_or_ambiguous_records_by_cause": dict(rejected),
            "persisted_records_by_signal": stored,
            "sealed_records_by_signal": sealed,
            "unsealed_records_by_signal": pending,
            "commits_without_ack": unexplained,
            "durability_accounting_consistent": receipt_consistent,
            "acknowledged_records_per_second": round(sum(acknowledged.values()) / elapsed, 2),
            "successful_request_latency_ms": {
                f"p{int(percentile * 100)}": nearest_rank_ms(latencies, percentile)
                for percentile in (0.50, 0.95, 0.99)
            },
            "server_cpu_seconds": round(cpu_seconds, 3) if cpu_seconds is not None else None,
            "server_cpu_percent_of_one_core": round(100 * cpu_seconds / elapsed, 2) if cpu_seconds is not None else None,
            "server_peak_rss_kib_since_startup": peak_rss,
            "disk_snapshot_while_running": disk_usage(root),
        }
    finally:
        stop(process)
    if config.seal_after:
        report["archive_followup"] = seal_after(
            config, root, port, environment, sum(stored.values()), raw_json,
        )
    return report


def main():
    config = options()
    with tempfile.TemporaryDirectory(prefix="telemetry-bench-") as directory:
        report = run(config, Path(directory))
    print(json.dumps(report, indent=2))
    if report.get("archive_followup", {}).get("complete") is False:
        raise SystemExit(1)
    if not report["durability_accounting_consistent"]:
        raise SystemExit(1)
    if not config.idle and not any(report["acknowledged_records_by_signal"].values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
