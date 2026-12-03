"""Verify that ingestion, analysis, and admin own distinct localhost listeners."""

import argparse
from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import uuid

from admin_api_conformance import ADMIN_API, VOCABULARY, upload
from server_platform_conformance import local_server, request, run, token_pair, write_private


APP = "ports.conformance"
SOURCE_URL = "https://example.invalid/synthetic-source"


def distinct_ports():
    # Hold all sockets until the OS has selected three different ports.
    with ExitStack() as stack:
        listeners = [
            stack.enter_context(closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)))
            for _ in range(3)
        ]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return tuple(listener.getsockname()[1] for listener in listeners)


def expect(port, path, status, token=None):
    observed, headers, body = request(port, path, token)
    assert observed == status, (port, path, status, observed)
    return {name.lower(): value for name, value in headers.items()}, body


def build_environment(root, server, ports):
    archive = root / "archive"
    archive.mkdir(mode=0o700)
    ingestion, ingestion_hash = token_pair(server, "generate-ingestion-token")
    analysis, analysis_hash = token_pair(server, "generate-analysis-token")
    admin = dict(
        line.split("=", 1) for line in run([server, "generate-admin-api-token"]).splitlines()
    )
    apps_file = root / "apps.json"
    write_private(apps_file, json.dumps({"apps": [{
        "id": APP,
        "vocabulary": VOCABULARY,
        "ingestion_hashes": [ingestion_hash],
        "analysis_hashes": [analysis_hash],
    }]}))
    admin_file = root / "admin.hash"
    write_private(admin_file, admin["hash"])
    settings_file = root / "settings.json"
    settings = {
        "schema_version": 1,
        "app_id": APP,
        "revision": 1,
        "expires_at_unix_ms": int(time.time() * 1_000) + 60_000,
        "upload_interval_ms": 10_000,
        "batch_size": 100,
    }
    write_private(settings_file, json.dumps([settings]))
    environment = {key: value for key, value in os.environ.items() if not key.startswith("TELEMETRY_")}
    environment.update({
        "TELEMETRY_BIND": f"127.0.0.1:{ports[0]}",
        "TELEMETRY_ANALYSIS_BIND": f"127.0.0.1:{ports[1]}",
        "TELEMETRY_ADMIN_BIND": f"127.0.0.1:{ports[2]}",
        "TELEMETRY_JOURNAL_PATH": str(root / "journal.sqlite"),
        "TELEMETRY_ARCHIVE_DIRECTORY": str(archive),
        "TELEMETRY_SOURCE_URL": SOURCE_URL,
        "TELEMETRY_SOURCE_REVISION": uuid.uuid4().hex + uuid.uuid4().hex[:8],
        "TELEMETRY_APPS_FILE": str(apps_file),
        "TELEMETRY_REMOTE_SETTINGS_FILE": str(settings_file),
        "TELEMETRY_ADMIN_API_HASH_FILE": str(admin_file),
        "TELEMETRY_ENABLE_ADMIN": "1",
    })
    return environment, ingestion, analysis, admin["token"], settings


def check_same_port_and_cross_port_routes(ports, environment, ingestion, analysis, admin, settings):
    input_port, analysis_port, admin_port = ports
    for port in ports:
        headers, body = expect(port, "/health/live", 200)
        assert body == b"live"
        assert headers["x-telemetry-source-revision"] == environment["TELEMETRY_SOURCE_REVISION"]
        assert headers["link"].startswith(f"<{SOURCE_URL}>;")
        _, body = expect(port, "/", 200)
        assert SOURCE_URL.encode() in body
        expect(port, "/health/ready", 200 if port == input_port else 404)

    upload(input_port, APP, ingestion)
    for token in (analysis, admin):
        upload(input_port, APP, token, 401)
    for port in (analysis_port, admin_port):
        upload(port, APP, ingestion, 404)

    _, body = expect(analysis_port, "/api/v1/apps", 200, analysis)
    assert json.loads(body) == {"apps": [APP]}
    _, body = expect(analysis_port, "/v1/config", 200, analysis)
    assert json.loads(body) == settings
    for token in (ingestion, admin):
        expect(analysis_port, "/api/v1/apps", 401, token)
        expect(analysis_port, "/v1/config", 401, token)
    for port in (input_port, admin_port):
        expect(port, "/api/v1/apps", 404, analysis)
        expect(port, f"/api/v1/sync/manifest?app={APP}", 404, analysis)
        expect(port, "/v1/config", 404, analysis)

    path = f"{ADMIN_API}/apps"
    _, body = expect(admin_port, path, 200, admin)
    assert json.loads(body) == {"apps": [APP]}
    expect(admin_port, "/admin/login", 200)
    for token in (ingestion, analysis):
        expect(admin_port, path, 401, token)
    for port in (input_port, analysis_port):
        expect(port, path, 404, admin)
        expect(port, "/admin/login", 404)


def check_archived_upload(ports, analysis):
    input_port, analysis_port, admin_port = ports
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        _, body = expect(analysis_port, f"/api/v1/sync/manifest?app={APP}", 200, analysis)
        files = json.loads(body)["files"]
        if files:
            break
        time.sleep(0.1)
    else:
        raise AssertionError("Restarted server did not publish the uploaded log")
    file, = files
    assert file["app_id"] == APP and file["row_count"] == 1
    path = f"/api/v1/files/{file['id']}?app={APP}"
    headers, parquet = expect(analysis_port, path, 200, analysis)
    assert len(parquet) == file["byte_size"] and parquet.startswith(b"PAR1") and parquet.endswith(b"PAR1")
    assert headers["etag"] == f'"{file["blake3"]}"'
    for port in (input_port, admin_port):
        expect(port, path, 404, analysis)


def reject_startup(server, environment, diagnostic):
    process = subprocess.run([server], env=environment, capture_output=True, timeout=5)
    assert process.returncode != 0, "Startup accepted invalid listener settings"
    assert diagnostic in process.stderr, process.stderr.decode(errors="replace")


def check_rejected_binds(server, environment):
    for variable, address, diagnostic in (
        ("TELEMETRY_ANALYSIS_BIND", environment["TELEMETRY_BIND"], b"distinct"),
        ("TELEMETRY_ADMIN_BIND", environment["TELEMETRY_ANALYSIS_BIND"], b"distinct"),
        ("TELEMETRY_ANALYSIS_BIND", "0.0.0.0:14319", b"TELEMETRY_ANALYSIS_BIND must be loopback"),
        ("TELEMETRY_ADMIN_BIND", "0.0.0.0:14320", b"TELEMETRY_ADMIN_BIND must be loopback"),
    ):
        reject_startup(server, dict(environment, **{variable: address}), diagnostic)

    input_port, analysis_port, admin_port = distinct_ports()
    occupied = dict(
        environment,
        TELEMETRY_BIND=f"127.0.0.1:{input_port}",
        TELEMETRY_ANALYSIS_BIND=f"127.0.0.1:{analysis_port}",
        TELEMETRY_ADMIN_BIND=f"127.0.0.1:{admin_port}",
    )
    with closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as blocker:
        blocker.bind(("127.0.0.1", admin_port))
        blocker.listen()
        reject_startup(server, occupied, b"TELEMETRY_ADMIN_BIND")
        for port in (input_port, analysis_port):
            with closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as probe:
                probe.bind(("127.0.0.1", port))


def check_disabled_admin(server, environment, analysis, log_path):
    input_port, analysis_port, admin_port = distinct_ports()
    disabled = dict(
        environment,
        TELEMETRY_BIND=f"127.0.0.1:{input_port}",
        TELEMETRY_ANALYSIS_BIND=f"127.0.0.1:{analysis_port}",
        TELEMETRY_ADMIN_BIND=f"127.0.0.1:{admin_port}",
    )
    disabled.pop("TELEMETRY_ENABLE_ADMIN")
    disabled.pop("TELEMETRY_ADMIN_API_HASH_FILE")
    with local_server(server, disabled, input_port, log_path):
        expect(analysis_port, "/api/v1/apps", 200, analysis)
        with closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as probe:
            probe.bind(("127.0.0.1", admin_port))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    server = parser.parse_args().server.resolve()
    with tempfile.TemporaryDirectory(prefix="telemetry-separate-ports-") as directory:
        root = Path(directory).resolve()
        ports = distinct_ports()
        environment, ingestion, analysis, admin, settings = build_environment(root, server, ports)
        with local_server(server, environment, ports[0], root / "server.log"):
            check_same_port_and_cross_port_routes(
                ports, environment, ingestion, analysis, admin, settings
            )
            run([server, "healthcheck"], env=environment)
        with local_server(server, environment, ports[0], root / "restarted.log"):
            check_archived_upload(ports, analysis)
        check_rejected_binds(server, environment)
        check_disabled_admin(server, environment, analysis, root / "admin-disabled.log")
    print("Validated separate localhost listeners, role isolation, and bind validation.")


if __name__ == "__main__":
    main()
