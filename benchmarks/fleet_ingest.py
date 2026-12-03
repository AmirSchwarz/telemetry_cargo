#!/usr/bin/env python3
"""Measure local OTLP ingestion across a fleet of synthetic applications."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import copy
from dataclasses import dataclass, field
import hashlib
import hmac
import http.client
import json
import math
import os
from pathlib import Path
import platform
import secrets
import shutil
import socket
import sqlite3
import tempfile
import threading
import time
import uuid

from ingest import (
    MAX_REQUESTS,
    REJECTED,
    ROOT,
    SIGNALS,
    cpu_model,
    disk_usage,
    launch,
    measure_archive,
    nearest_rank_ms,
    payloads,
    proc_usage,
    request_body,
    stop,
)


MAX_APPS = 1024
MAX_APP_INDEX = 9_999
MAX_INSTALLATIONS_PER_APP = 10_000
MAX_FLEET_REQUESTS = 1_000_000
MAX_RESPONSE_BYTES = 64 * 1024
TOKEN_HASH_DOMAIN = b"telemetry-server/ingestion-token/v1"
BACKPRESSURE_MESSAGES = {
    "decoders busy",
    "ingestion busy",
    "journal queue busy",
    "journal unavailable or full",
    "storage pressure",
}
RESOURCE_GROUPS = {
    "/v1/logs": "resourceLogs",
    "/v1/metrics": "resourceMetrics",
    "/v1/traces": "resourceSpans",
}


@dataclass(frozen=True)
class Tenant:
    app_id: str
    token: str = field(repr=False)
    fixture: dict = field(repr=False)


@dataclass
class Results:
    attempted: Counter = field(default_factory=Counter)
    accepted: Counter = field(default_factory=Counter)
    ambiguous: Counter = field(default_factory=Counter)
    rejected: Counter = field(default_factory=Counter)
    statuses: Counter = field(default_factory=Counter)
    unavailable: Counter = field(default_factory=Counter)
    latencies: list = field(default_factory=list)
    accepted_latencies: list = field(default_factory=list)
    request_bytes: int = 0

    def merge(self, other):
        for name in ("attempted", "accepted", "ambiguous", "rejected", "statuses", "unavailable"):
            getattr(self, name).update(getattr(other, name))
        self.latencies.extend(other.latencies)
        self.accepted_latencies.extend(other.accepted_latencies)
        self.request_bytes += other.request_bytes

    def report(self, elapsed):
        attempted = sum(self.attempted.values())
        attempted_requests = self.statuses.total()
        accepted = sum(self.accepted.values())
        ambiguous = sum(self.ambiguous.values())
        rejected = sum(self.rejected.values())
        if attempted != accepted + ambiguous + rejected:
            raise RuntimeError("The benchmark did not account for every attempted record")
        return {
            "elapsed_seconds": round(elapsed, 3),
            "attempted_records": attempted,
            "attempted_records_per_second": round(attempted / elapsed, 2),
            "attempted_requests": attempted_requests,
            "attempted_requests_per_second": round(attempted_requests / elapsed, 2),
            "attempted_requests_by_outcome": dict(sorted(self.statuses.items())),
            "tenant_ids_attempted": len({app for app, _ in self.attempted}),
            "acknowledged_records": accepted,
            "acknowledged_records_per_second": round(accepted / elapsed, 2),
            "acknowledged_records_by_signal": {
                signal: sum(count for (_, name), count in self.accepted.items() if name == signal)
                for signal in SIGNALS
            },
            "rejected_records_by_cause": dict(sorted(self.rejected.items())),
            "http_503_requests_by_reason": dict(sorted(self.unavailable.items())),
            "ambiguous_records": ambiguous,
            "request_bytes": self.request_bytes,
            "http_response_latency_ms": percentiles(self.latencies),
            "http_200_latency_ms": percentiles(self.accepted_latencies),
        }


def percentiles(values):
    ordered = sorted(values)
    return {
        f"p{int(percentile * 100)}": nearest_rank_ms(ordered, percentile)
        for percentile in (0.50, 0.95, 0.99)
    }


def options():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path, help="built telemetry-server executable")
    parser.add_argument("--apps", type=int, default=1000)
    parser.add_argument("--app-offset", type=int, default=0, help="first synthetic app index on this server")
    parser.add_argument(
        "--installations-per-app", type=int, default=1,
        help="synthetic installations per app in the round-robin load schedule",
    )
    parser.add_argument(
        "--max-requests", type=int, default=MAX_REQUESTS,
        help="cap sustained requests when modeling a large fleet",
    )
    parser.add_argument("--seconds", type=float, default=10, help="0 runs the wide reach pass only")
    parser.add_argument("--rate", type=float, default=1000, help="paced target sustained records per second")
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--workers", type=int, default=4, help="concurrent sustained requests")
    parser.add_argument("--reach-workers", type=int, default=2, help="concurrent reach/replay workers")
    parser.add_argument("--server-cpu", type=int, help="pin the disposable server to one Linux CPU")
    parser.add_argument("--source-revision", help="full embedded Git revision for source-bound binaries")
    parser.add_argument("--require-all", action="store_true", help="fail if any load record is rejected or ambiguous")
    parser.add_argument(
        "--require-installation-coverage", action="store_true",
        help="fail unless every modeled installation sends at least one request during load",
    )
    parser.add_argument("--seal-after", action="store_true", help="wait for catalog publication after restart")
    parser.add_argument("--seal-timeout", type=float, default=60, help="maximum wait for catalog publication")
    config = parser.parse_args()
    if not 1 <= config.apps <= MAX_APPS:
        parser.error(f"--apps must be between 1 and {MAX_APPS}")
    if not 0 <= config.app_offset <= MAX_APP_INDEX + 1 - config.apps:
        parser.error(f"--app-offset must be nonnegative and the last app index must be at most {MAX_APP_INDEX}")
    if not 1 <= config.installations_per_app <= MAX_INSTALLATIONS_PER_APP:
        parser.error(f"--installations-per-app must be between 1 and {MAX_INSTALLATIONS_PER_APP}")
    if not 1 <= config.max_requests <= MAX_FLEET_REQUESTS:
        parser.error(f"--max-requests must be between 1 and {MAX_FLEET_REQUESTS}")
    if config.require_installation_coverage and (
        config.seconds == 0 or config.apps * config.installations_per_app > config.max_requests
    ):
        parser.error("full installation coverage needs a sustained run and a request cap at least as large as the fleet")
    if not 0 <= config.seconds <= 900 or not 1 <= config.rate <= 50_000:
        parser.error("--seconds must be 0–900 and --rate must be 1–50,000")
    if not 1 <= config.batch_size <= 512 or not 1 <= config.workers <= 128 or not 1 <= config.reach_workers <= 4:
        parser.error("--batch-size must be 1–512, --workers 1–128 and --reach-workers 1–4")
    if not 0.1 <= config.seal_timeout <= 900:
        parser.error("--seal-timeout must be between 0.1 and 900 seconds")
    if config.source_revision is not None and (
        len(config.source_revision) not in (40, 64)
        or any(character not in "0123456789abcdef" for character in config.source_revision)
    ):
        parser.error("--source-revision must be a full lowercase Git object ID")
    if config.server_cpu is not None and (
        not hasattr(os, "sched_getaffinity")
        or config.server_cpu not in os.sched_getaffinity(0)
        or shutil.which("taskset") is None
    ):
        parser.error("--server-cpu needs an available Linux CPU and taskset")
    config.server = config.server.resolve()
    return config


def configure_fleet(path, fixture, count, offset):
    vocabulary = {
        "releases": ["1.0.0"],
        "platforms": ["linux"],
        "sdk_versions": ["0.1.0"],
        "properties": {"error": {"code": ["import.failed"]}},
        "metrics": ["documents.imported"],
        "spans": ["document.ocr"],
    }
    definitions = []
    tenants = []
    for index in range(offset, offset + count):
        app_id = f"fleet.app-{index:04}"
        token = secrets.token_hex(32)
        digest = hmac.new(TOKEN_HASH_DOMAIN, token.encode("ascii"), hashlib.sha256).hexdigest()
        definitions.append({"id": app_id, "ingestion_hashes": [digest], "vocabulary": vocabulary})
        app_fixture = copy.deepcopy(fixture)
        for path_name, resource_group in RESOURCE_GROUPS.items():
            resources = app_fixture[path_name][resource_group]
            for resource in resources:
                for attribute in resource["resource"]["attributes"]:
                    if attribute["key"] == "service.name":
                        attribute["value"]["stringValue"] = app_id
        tenants.append(Tenant(app_id, token, app_fixture))
    path.write_text(json.dumps({"apps": definitions}, separators=(",", ":")), encoding="utf-8")
    return tenants


def send(port, tenant, signal, count, body, results):
    scope = tenant.app_id, signal
    results.attempted[scope] += count
    results.request_bytes += len(body)
    start = time.perf_counter_ns()
    try:
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
            connection.request(
                "POST", f"/v1/{signal}", body,
                {
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {tenant.token}",
                    "Connection": "close",
                },
            )
            with connection.getresponse() as response:
                data = response.read(MAX_RESPONSE_BYTES + 1)
                if len(data) > MAX_RESPONSE_BYTES:
                    raise ValueError("oversized response")
                elapsed = time.perf_counter_ns() - start
                status = response.status
                if status == 200:
                    document = json.loads(data)
                    partial = document.get("partialSuccess", {}) if isinstance(document, dict) else None
                    if not isinstance(partial, dict):
                        raise ValueError("invalid success response")
                    raw = partial.get(REJECTED[signal], 0)
                    if type(raw) is not int and (not isinstance(raw, str) or not raw.isascii() or not raw.isdecimal()):
                        raise ValueError("invalid rejected count")
                    dropped = int(raw)
                    if not 0 <= dropped <= count:
                        raise ValueError("rejected count out of range")
                    results.accepted[scope] += count - dropped
                    if dropped:
                        results.rejected["partial_success"] += dropped
                    results.accepted_latencies.append(elapsed)
                else:
                    results.rejected[f"http_{status}"] += count
                    if status == 503:
                        results.unavailable[unavailable_reason(data)] += 1
                results.statuses[str(status)] += 1
                results.latencies.append(elapsed)
    except (OSError, http.client.HTTPException, ValueError):
        results.ambiguous[scope] += count
        results.statuses["ambiguous_transport_or_response"] += 1


def unavailable_reason(data):
    try:
        response = json.loads(data)
    except ValueError:
        return "other"
    if isinstance(response, dict):
        message = response.get("message")
        if isinstance(message, str) and message in BACKPRESSURE_MESSAGES:
            return message
    return "other"


def reach(port, tenants, workers):
    started = time.monotonic()
    timestamp = time.time_ns()

    def run(tenant):
        first, replay = Results(), Results()
        # Reuse the same event ID across tenants to confirm deduplication
        # requires the owning app. Each replay keeps its original wire bytes.
        body = request_body(tenant.fixture, "logs", 0, 1, timestamp)
        send(port, tenant, "logs", 1, body, first)
        if first.accepted.total() == 1:
            send(port, tenant, "logs", 1, body, replay)
        return first, replay

    first, replay = Results(), Results()
    with ThreadPoolExecutor(max_workers=workers) as executor:
        for tenant_first, tenant_replay in executor.map(run, tenants):
            first.merge(tenant_first)
            replay.merge(tenant_replay)
    return first, replay, time.monotonic() - started


def sustained(port, tenants, config):
    started = time.monotonic()
    until = started + config.seconds
    interval = config.batch_size / config.rate
    installations = len(tenants) * config.installations_per_app
    next_at = started
    next_id = 0
    tickets = threading.Lock()

    def ticket():
        nonlocal next_at, next_id
        with tickets:
            reserved = max(next_at, time.monotonic())
            if reserved >= until or next_id >= config.max_requests:
                return None
            request_id = next_id
            next_id += 1
            next_at = reserved + interval
            return reserved, request_id

    def run():
        results = Results()
        while (item := ticket()) is not None:
            scheduled, request_id = item
            delay = scheduled - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            # Each request models one installation, with one new connection.
            # Rotate across apps before selecting the next installation per app.
            # The installation index stays in the load schedule, outside OTLP.
            installation_index = request_id % installations
            index = installation_index % len(tenants)
            round_number = request_id // len(tenants)
            tenant = tenants[index]
            signal = SIGNALS[(round_number + index) % len(SIGNALS)]
            body = request_body(tenant.fixture, signal, request_id + 1, config.batch_size, time.time_ns())
            send(port, tenant, signal, config.batch_size, body, results)
        return results

    combined = Results()
    with ThreadPoolExecutor(max_workers=config.workers) as executor:
        jobs = [executor.submit(run) for _ in range(config.workers)]
        for job in jobs:
            combined.merge(job.result())
    remaining = until - time.monotonic()
    if remaining > 0:
        time.sleep(remaining)
    return combined, time.monotonic() - started


def catalog_snapshot(path):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        archived = Counter({
            (app, signal): count for app, signal, count in db.execute(
                "SELECT app_id, signal, SUM(row_count) FROM ingestion_archive_files GROUP BY app_id, signal"
            )
        })
        journaled = Counter({
            (app, signal): count for app, signal, count in db.execute(
                "SELECT app_id, signal, COUNT(*) FROM ingestion_journal"
                " WHERE archive_file_id IS NULL GROUP BY app_id, signal"
            )
        })
        files = db.execute("SELECT COUNT(*) FROM ingestion_archive_files").fetchone()[0]
    return archived + journaled, archived, files


def account(acknowledged, ambiguous, persisted):
    missing = sum((acknowledged - persisted).values())
    extra = sum((persisted - acknowledged).values())
    unexplained = sum((persisted - (acknowledged + ambiguous)).values())
    return {
        "durable_rows": persisted.total(),
        "unique_acknowledged_records": acknowledged.total(),
        "missing_acknowledged_records": missing,
        "persisted_without_acknowledgment": extra,
        "unexplained_persisted_records": unexplained,
        "consistent": missing == 0 and unexplained == 0,
    }


def run(config, root):
    fixture_file = ROOT / "tests" / "fixtures" / "otlp-sdk-v1.json"
    fixture_bytes = fixture_file.read_bytes()
    fixture = json.loads(fixture_bytes)
    if any(len(location[key]) != 1 for location, key in payloads(fixture)):
        raise RuntimeError("Expected the pinned one-record SDK fixture")
    apps_file = root / "apps.json"
    tenants = configure_fleet(apps_file, fixture, config.apps, config.app_offset)
    archive = root / "archive"
    archive.mkdir(mode=0o700)
    database = root / "journal.sqlite"
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    environment = {key: value for key, value in os.environ.items() if not key.startswith("TELEMETRY_")}
    environment.update({
        "TELEMETRY_APPS_FILE": str(apps_file),
        "TELEMETRY_BIND": f"127.0.0.1:{port}",
        "TELEMETRY_JOURNAL_PATH": str(database),
        "TELEMETRY_ARCHIVE_DIRECTORY": str(archive),
        "TELEMETRY_SOURCE_URL": "https://example.invalid/synthetic-source",
        "TELEMETRY_SOURCE_REVISION": config.source_revision or uuid.uuid4().hex + uuid.uuid4().hex[:8],
    })
    startup = time.monotonic()
    process = launch(config.server, root, port, environment, config.server_cpu)
    startup_elapsed = time.monotonic() - startup
    try:
        initial, replay, reach_elapsed = reach(port, tenants, config.reach_workers)
        reach_snapshot, _, _ = catalog_snapshot(database)
        cpu_start, _ = proc_usage(process.pid)
        workload, load_elapsed = sustained(port, tenants, config) if config.seconds else (Results(), None)
        cpu_end, peak_rss = proc_usage(process.pid)
        before_restart, sealed_before, files_before = catalog_snapshot(database)
        active_disk = disk_usage(root)
    finally:
        stop(process)

    restarted = time.monotonic()
    process = launch(config.server, root, port, environment, config.server_cpu)
    try:
        reopen_elapsed = time.monotonic() - restarted
        durable, sealed_after, files_after = catalog_snapshot(database)
        seal = None
        if config.seal_after:
            sealing = time.monotonic()
            while sealed_after != durable and time.monotonic() - sealing < config.seal_timeout:
                time.sleep(0.25)
                durable, sealed_after, files_after = catalog_snapshot(database)
            archives, verified_rows, verified_bytes = measure_archive(database, archive)
            seal = {
                "elapsed_after_readiness_seconds": round(time.monotonic() - sealing, 3),
                "complete": durable == sealed_after and verified_rows == durable.total(),
                "reclaimed_catalog_rows": verified_rows,
                "parquet_files_checked_on_disk": len(archives),
                "parquet_bytes": verified_bytes,
            }
    finally:
        stop(process)

    expected_reach = Counter({(tenant.app_id, "logs"): 1 for tenant in tenants})
    replay_verified = reach_snapshot == initial.accepted == replay.accepted == expected_reach
    persistence = account(initial.accepted + workload.accepted, initial.ambiguous + workload.ambiguous, durable)
    persistence["unchanged_after_restart"] = durable == before_restart
    persistence["tenant_ids_with_durable_rows"] = len({app for app, _ in durable})
    with config.server.open("rb") as binary:
        binary_sha256 = hashlib.file_digest(binary, "sha256").hexdigest()
    cpu_seconds = cpu_end - cpu_start if cpu_end is not None and cpu_start is not None else None
    modeled_installations = config.apps * config.installations_per_app
    load = workload.report(load_elapsed) if load_elapsed else None
    if load is not None:
        load["distinct_installations_attempted"] = min(load["attempted_requests"], modeled_installations)
        load["installation_coverage_complete"] = load["distinct_installations_attempted"] == modeled_installations
        load["request_cap_reached"] = load["attempted_requests"] == config.max_requests
    return {
        "host": {
            "os": platform.platform(),
            "architecture": platform.machine(),
            "cpu": cpu_model(),
            "logical_cpus": os.cpu_count(),
            "available_logical_cpus": (
                len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
            ),
        },
        "config": {
            "server_sha256": binary_sha256,
            "sdk_fixture_sha256": hashlib.sha256(fixture_bytes).hexdigest(),
            "apps": config.apps,
            "app_offset": config.app_offset,
            "first_app_id": tenants[0].app_id,
            "last_app_id": tenants[-1].app_id,
            "installations_per_app": config.installations_per_app,
            "modeled_installations": modeled_installations,
            "max_sustained_requests": config.max_requests,
            "server_cpu": config.server_cpu,
            "sustained_seconds": config.seconds,
            "target_sustained_records_per_second": config.rate,
            "batch_size": config.batch_size,
            "sustained_workers": config.workers,
            "reach_workers": config.reach_workers,
            "transport": "loopback HTTP JSON; new connection per request",
            "fsync": "SQLite WAL synchronous FULL",
        },
        "startup_seconds": round(startup_elapsed, 3),
        "restart_readiness_seconds": round(reopen_elapsed, 3),
        "reach_and_replay": {
            "initial": initial.report(reach_elapsed),
            "replayed": replay.report(reach_elapsed),
            "exactly_one_durable_log_per_tenant": replay_verified,
        },
        "sustained": load,
        "persistence": persistence,
        "storage_while_running": {
            "sealed_rows": sealed_before.total(),
            "parquet_files": files_before,
            "observed_disk": active_disk,
        },
        "storage_after_restart": {"sealed_rows": sealed_after.total(), "parquet_files": files_after},
        "seal_after_restart": seal,
        "server_peak_rss_kib_since_startup": peak_rss,
        "server_cpu_seconds_during_sustained": (
            round(cpu_seconds, 3) if load_elapsed and cpu_seconds is not None else None
        ),
        "server_cpu_percent_of_one_core_during_sustained": (
            round(cpu_seconds * 100 / load_elapsed, 2) if load_elapsed and cpu_seconds is not None else None
        ),
    }


def main():
    config = options()
    with tempfile.TemporaryDirectory(prefix="telemetry-fleet-") as directory:
        report = run(config, Path(directory))
    print(json.dumps(report, indent=2))
    load = report["sustained"]
    if (
        not report["reach_and_replay"]["exactly_one_durable_log_per_tenant"]
        or not report["persistence"]["consistent"]
        or not report["persistence"]["unchanged_after_restart"]
        or config.require_all and load is not None and load["attempted_records"] != load["acknowledged_records"]
        or config.require_installation_coverage and (load is None or not load["installation_coverage_complete"])
        or report["seal_after_restart"] is not None and not report["seal_after_restart"]["complete"]
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
