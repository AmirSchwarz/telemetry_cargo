"""Exercise the native SDK, durable loopback server, Parquet, sync and MCP."""

import argparse
from contextlib import closing, contextmanager
import http.client
import json
import os
from pathlib import Path
import socket
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid

from otlp_collector_conformance import NativeSdk


APP = "platform.conformance"
RELEASE = "1.0.0"
SECRET = "synthetic-private-diagnostic /private/customer-file.pdf nobody@example.invalid"


def run(arguments, **kwargs):
    result = subprocess.run(arguments, text=True, capture_output=True, timeout=90, **kwargs)
    if result.returncode:
        raise AssertionError(f"{Path(arguments[0]).name} failed: {result.stderr.strip()}")
    return result.stdout


def token_pair(server, command):
    values = dict(line.split("=", 1) for line in run([server, command]).splitlines())
    assert len(values.get("token", "")) == 64 and len(values.get("hash", "")) == 64
    return values["token"], values["hash"]


def write_private(path, value):
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        output.write(value + "\n")


def unused_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(port, route, token=None, body=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if body is not None:
        headers["Content-Type"] = "application/json"
    try:
        connection.request("POST" if body is not None else "GET", route, body, headers)
        with connection.getresponse() as response:
            return response.status, dict(response.getheaders()), response.read(1024 * 1024)
    finally:
        connection.close()


@contextmanager
def local_server(binary, environment, port, log_path, *, hard_stop=False):
    with log_path.open("w+", encoding="utf-8") as log:
        process = subprocess.Popen(
            [binary],
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=log,
        )
        try:
            until = time.monotonic() + 15
            while time.monotonic() < until and process.poll() is None:
                try:
                    status, headers, _ = request(port, "/health/ready")
                    if (
                        status == 200
                        and headers.get("x-telemetry-source-revision")
                        == environment["TELEMETRY_SOURCE_REVISION"]
                    ):
                        break
                except (OSError, http.client.HTTPException):
                    pass
                time.sleep(0.1)
            else:
                log.seek(0)
                raise AssertionError(f"Local server startup failed: {log.read(4_096)}")
            yield
        finally:
            if process.poll() is None:
                if hard_stop:
                    process.kill()
                else:
                    process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def export_synthetic(library, endpoint, ingestion_token):
    sdk = NativeSdk(library, {
        "app_id": APP,
        "app_version": RELEASE,
        "endpoint": endpoint,
        "ingestion_token": ingestion_token,
        "allow_insecure_loopback": True,
        "flush_interval_ms": 60_000,
    })
    try:
        sdk.call("capture_error", code="import.failed", message=SECRET)
        assert sdk.call("diagnostics")["queue_depth"] == 0
        for category in ("usage_aggregate", "diagnostics", "performance"):
            sdk.call("set_consent", category=category, enabled=True)
        sdk.call("action", id="search.submit", result="success")
        sdk.call("capture_error", code="import.failed", message=SECRET)
        sdk.call("increment", name="documents.imported", amount=-1.5)
        sdk.call("span", name="document.ocr", duration_ms=0.125)
        sdk.call("flush", timeout_ms=10_000)
        diagnostics = sdk.call("diagnostics")
        assert diagnostics["queue_depth"] == 0 and diagnostics["dropped"] == 0
        sdk.call("shutdown", timeout_ms=1000)
    finally:
        sdk.destroy()


def get_manifest(port, read_token):
    until = time.monotonic() + 12
    while time.monotonic() < until:
        status, _, body = request(port, f"/api/v1/sync/manifest?app={APP}", read_token)
        if status == 200:
            manifest = json.loads(body)
            if sum(file["row_count"] for file in manifest["files"]) == 4:
                return manifest
        time.sleep(0.1)
    raise AssertionError("Restarted server did not publish the four committed records")


def inspect_parquet(cache, manifest, ingestion_token, read_token):
    python = os.environ.get("TELEMETRY_DUCKDB_PYTHON", sys.executable)
    query = """
import duckdb
import json
import sys

files, app, secret, ingest, read = json.load(sys.stdin)
connection = duckdb.connect(':memory:', config={'threads': '1', 'memory_limit': '64MB'})
rows = connection.execute(
    "SELECT app_id, signal, payload_json FROM read_parquet(?) ORDER BY sequence", [files]
).fetchall()
assert len(rows) == 4
payloads = {}
for row_app, signal, payload in rows:
    assert row_app == app
    assert all(value not in payload for value in (secret, ingest, read, 'customer-file.pdf'))
    payloads.setdefault(signal, []).append(json.loads(payload))

error = next(row for row in payloads["logs"] if row["event_type"] == "error")
assert error["properties"]["code"] == "import.failed"
assert error["properties"]["message"] == "[redacted]"
assert error["severity_number"] == 17
metric, = payloads["metrics"]
assert metric["metric"]["amount"] == -1.5
assert metric["metric"]["aggregation_temporality"] == "delta"
assert metric["metric"]["is_monotonic"] is False
span, = payloads["traces"]
assert span["span"]["end_time_unix_nano"] - span["span"]["start_time_unix_nano"] == 125_000
"""
    run(
        [python, "-I", "-c", query],
        input=json.dumps([
            [str(cache / file["name"]) for file in manifest["files"]],
            APP,
            SECRET,
            ingestion_token,
            read_token,
        ]),
    )


def inspect_mcp(binary, cache, ingestion_token, read_token):
    metadata = {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
    }
    requests = [
        {"id": 1, "method": "server/discover", "params": {"_meta": metadata}},
        {"id": 2, "method": "tools/list", "params": {"_meta": metadata}},
        {"id": 3, "method": "tools/call", "params": {
            "_meta": metadata, "name": "telemetry_summary", "arguments": {},
        }},
        {"id": 4, "method": "tools/call", "params": {
            "_meta": metadata, "name": "telemetry_compare",
            "arguments": {"baseline": "0.9.0", "release": RELEASE},
        }},
    ]
    text = run(
        [binary, "--app", APP, "--cache", str(cache)],
        input="".join(json.dumps({"jsonrpc": "2.0", **item}) + "\n" for item in requests),
    )
    assert all(value not in text for value in (SECRET, ingestion_token, read_token, "customer-file.pdf"))
    replies = [json.loads(line) for line in text.splitlines()]
    assert [reply["id"] for reply in replies] == [1, 2, 3, 4]
    assert "2026-07-28" in replies[0]["result"]["supportedVersions"]
    names = {tool["name"] for tool in replies[1]["result"]["tools"]}
    assert {"telemetry_summary", "telemetry_compare"} <= names

    summary = replies[2]["result"]
    assert summary["isError"] is False, summary["content"]
    assert summary["structuredContent"]["app_id"] == APP
    rows = {
        row["signal"]: (row["records"], row["diagnostic_errors"])
        for row in summary["structuredContent"]["rows"]
    }
    assert rows == {"logs": (2, 1), "metrics": (1, 0), "traces": (1, 0)}

    comparison = replies[3]["result"]
    assert comparison["isError"] is False, comparison["content"]
    totals = {"0.9.0": 0, RELEASE: 0}
    for row in comparison["structuredContent"]["rows"]:
        totals[row["app_version"]] += row["records"]
    assert totals == {"0.9.0": 0, RELEASE: 4}


def inspect_mcp_remote(binary, root, endpoint, expected_files, ingestion_token, read_token):
    cache = root / "mcp-sync"
    cache.mkdir(mode=0o700)
    token_file = root / "read.token"
    metadata = {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
    }
    requests = [
        {"jsonrpc": "2.0", "id": index, "method": "tools/call",
         "params": {"_meta": metadata, "name": name, "arguments": {}}}
        for index, name in enumerate(("telemetry_sync", "telemetry_list_errors"), 1)
    ]
    text = run([
        binary, "--app", APP, "--cache", str(cache), "--endpoint", endpoint,
        "--token-file", str(token_file), "--allow-insecure-loopback",
    ], input="".join(json.dumps(item) + "\n" for item in requests))
    for private in (SECRET, ingestion_token, read_token, str(cache), str(token_file), endpoint):
        assert private not in text
    sync, groups = [json.loads(line)["result"] for line in text.splitlines()]
    assert sync["isError"] is False, sync
    assert sync["structuredContent"]["files"] == expected_files
    assert sync["structuredContent"]["downloaded"] == expected_files
    assert groups["isError"] is False, groups
    evidence = groups["structuredContent"]
    assert evidence["next_after"] is None
    assert [(row["status"], row["count"]) for row in evidence["errors"]] == [("new", 1)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("library", "server", "ctl", "mcp"):
        parser.add_argument(f"--{argument}", required=True, type=Path)
    options = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="telemetry-platform-test-") as directory:
        root = Path(directory).resolve()
        archive = root / "archive"
        archive.mkdir(mode=0o700)
        cache = root / "cache"
        cache.mkdir(mode=0o700)
        database = root / "journal.sqlite"
        ingestion_token, ingestion_hash = token_pair(options.server, "generate-ingestion-token")
        read_token, read_hash = token_pair(options.server, "generate-analysis-token")
        write_private(root / "ingest.hash", ingestion_hash)
        write_private(root / "read.hash", read_hash)
        write_private(root / "read.token", read_token)
        platform = {"darwin": "macos", "win32": "windows"}.get(sys.platform, sys.platform)
        (root / "vocabulary.json").write_text(json.dumps({
            "releases": [RELEASE],
            "sdk_versions": ["0.1.0"],
            "platforms": [platform],
            "properties": {
                "action": {"id": ["search.submit"]},
                "error": {"code": ["import.failed"]},
            },
            "metrics": ["documents.imported"],
            "spans": ["document.ocr"],
        }), encoding="utf-8")
        port = unused_port()
        environment = {key: value for key, value in os.environ.items() if not key.startswith("TELEMETRY_")}
        environment.update({
            "TELEMETRY_BIND": f"127.0.0.1:{port}",
            "TELEMETRY_APP_ID": APP,
            "TELEMETRY_VOCABULARY_FILE": str(root / "vocabulary.json"),
            "TELEMETRY_SOURCE_REVISION": uuid.uuid4().hex + uuid.uuid4().hex[:8],
            "TELEMETRY_SOURCE_URL": "https://example.invalid/synthetic-source",
            "TELEMETRY_JOURNAL_PATH": str(database),
            "TELEMETRY_ARCHIVE_DIRECTORY": str(archive),
            "TELEMETRY_INGESTION_HASH_FILE": str(root / "ingest.hash"),
            "TELEMETRY_ANALYSIS_HASH_FILE": str(root / "read.hash"),
        })
        endpoint = f"http://127.0.0.1:{port}"
        with local_server(options.server, environment, port, root / "first.log", hard_stop=True):
            assert request(port, f"/api/v1/sync/manifest?app={APP}", ingestion_token)[0] == 401
            assert request(port, "/v1/logs", read_token, "{}")[0] == 401
            assert request(port, "/api/v1/sync/manifest?app=wrong.app", read_token)[0] == 403
            export_synthetic(options.library, endpoint, ingestion_token)

        with local_server(options.server, environment, port, root / "restarted.log"):
            manifest = get_manifest(port, read_token)
            assert manifest["app_id"] == APP and manifest["next_after"] is None
            assert {file["signal"] for file in manifest["files"]} == {"logs", "metrics", "traces"}
            sync = [
                options.ctl, "sync", "--app", APP, "--endpoint", endpoint, "--cache", str(cache),
                "--token-file", str(root / "read.token"), "--allow-insecure-loopback",
            ]
            run(sync)
            cache_manifest = (cache / "manifest.json").read_bytes()
            run(sync)
            assert (cache / "manifest.json").read_bytes() == cache_manifest
            inspect_parquet(cache, manifest, ingestion_token, read_token)
            inspect_mcp(options.mcp, cache, ingestion_token, read_token)
            inspect_mcp_remote(
                options.mcp, root, endpoint, len(manifest["files"]), ingestion_token, read_token
            )
            exported = run([
                options.ctl, "export", "--app", APP, "--cache", str(cache),
                "--from-ms", "1", "--to-ms", str(int(time.time() * 1000) + 60_000),
                "--format", "jsonl",
            ])
            assert len(exported.splitlines()) == 4
            assert all(value not in exported for value in (SECRET, ingestion_token, read_token))
            backup_database = root / "backup.sqlite"
            with closing(sqlite3.connect(database)) as source, closing(sqlite3.connect(backup_database)) as backup:
                source.backup(backup)
                assert backup.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            backup_archive = root / "backup-archive"
            backup_archive.mkdir(mode=0o700)
            for item in manifest["files"]:
                shutil.copyfile(archive / item["name"], backup_archive / item["name"])

        connection = sqlite3.connect(database)
        try:
            assert connection.execute("SELECT count, status FROM error_groups").fetchall() == [(1, "new")]
            outbox = connection.execute("SELECT rule, attempts, delivered_at FROM error_notifications")
            assert outbox.fetchall() == [("new", 0, None)]
        finally:
            connection.close()

        # Restore the matching state and archive into the same paths while
        # the synthetic service is stopped. Preserve the pre-restore files
        # separately in the test directory.
        database.rename(root / "before-restore.sqlite")
        for suffix in ("-wal", "-shm"):
            sidecar = Path(str(database) + suffix)
            if sidecar.exists():
                sidecar.rename(root / ("before-restore.sqlite" + suffix))
        archive.rename(root / "before-restore-archive")
        shutil.copyfile(backup_database, database)
        shutil.copytree(backup_archive, archive)
        with local_server(options.server, environment, port, root / "restored.log"):
            assert get_manifest(port, read_token) == manifest
            restored_sync = sync.copy()
            restored_sync[restored_sync.index("--cache") + 1] = str(root / "restored-cache")
            run(restored_sync)

            # Backdate the synthetic catalog enough to trigger the default
            # age and keep the diagnostics file inside its override window.
            past_ms = int(time.time() * 1000) - 2 * 86_400_000
            with closing(sqlite3.connect(database)) as setup:
                setup.execute(
                    "UPDATE ingestion_archive_files SET min_received_at=?, max_received_at=?",
                    (past_ms, past_ms),
                )
                setup.commit()
            retention_environment = dict(environment, TELEMETRY_ARCHIVE_RETENTION_DAYS="1")
            duplicate = subprocess.run(
                [options.server],
                env=retention_environment,
                capture_output=True,
                timeout=10,
            )
            assert duplicate.returncode != 0
            assert len(get_manifest(port, read_token)["files"]) == len(manifest["files"])

        policy_file = root / "retention.json"
        policy_file.write_text(json.dumps({"category_days": {"diagnostics": 3}}), encoding="utf-8")
        category_environment = dict(retention_environment, TELEMETRY_ARCHIVE_RETENTION_FILE=str(policy_file))
        with local_server(options.server, category_environment, port, root / "category-retention.log"):
            route = f"/api/v1/partitions?app={APP}"
            status, _, page = request(port, route, read_token)
            assert status == 200
            partitions = json.loads(page)["partitions"]
            assert [(item["category"], item["row_count"]) for item in partitions] == [
                ("diagnostics", 1)
            ]

        with local_server(options.server, retention_environment, port, root / "retained.log"):
            route = f"/api/v1/sync/manifest?app={APP}"
            assert request(port, route, read_token)[0] == 409
            status, _, page = request(port, route + "&snapshot=1", read_token)
            assert status == 200
            current = json.loads(page)
            assert current["files"] == []
            assert current["through_id"] == manifest["through_id"]
            assert current["revision"] > manifest["revision"]
            run(restored_sync)
            active = json.loads((root / "restored-cache" / "manifest.json").read_bytes())
            assert active["files"] == [] and active["through_id"] == 0
            assert (archive / manifest["files"][0]["name"]).is_file()

        # Damage only a disposable retired fixture and make its grace due.
        # Its checksum failure should preserve the file without blocking
        # new journal work or error expiry when no notifier is configured.
        retired = manifest["files"][0]
        damaged_file = archive / retired["name"]
        with damaged_file.open("ab") as output:
            output.write(b"synthetic-damage")
        with closing(sqlite3.connect(database)) as setup:
            setup.execute(
                "UPDATE ingestion_archive_files SET delete_after_unix_ms=0 WHERE id=?",
                (retired["id"],),
            )
            setup.execute(
                "UPDATE error_groups SET first_occurred=?, last_occurred=?, last_received=?, status_since=?",
                (past_ms, past_ms, past_ms, past_ms),
            )
            setup.commit()
        error_policy = dict(retention_environment, TELEMETRY_ERROR_RETENTION_DAYS="1")
        with local_server(options.server, error_policy, port, root / "damaged-retiree.log"):
            error_route = f"/api/v1/errors?app={APP}"
            status, _, page = request(port, error_route, read_token)
            assert status == 200 and json.loads(page)["errors"] == []
            assert damaged_file.is_file()
            export_synthetic(options.library, endpoint, ingestion_token)
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                status, _, page = request(port, error_route, read_token)
                if status == 200 and json.loads(page)["errors"]:
                    assert json.loads(page)["errors"][0]["count"] == 1
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("Corrupt retiree stalled SDK journal processing")

    print("Validated native SDK → durable restart → Parquet → scoped sync → DuckDB/MCP → backup restore → archive retirement.")


if __name__ == "__main__":
    main()
