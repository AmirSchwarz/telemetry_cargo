#!/usr/bin/env python3
"""Verify synthetic native SDK traffic and scoped downloads through Docker HTTPS."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import gzip
import http.client
import json
from pathlib import Path
import shutil
import tempfile
import time

from docker_deployment_rehearsal import (
    ROOT, STATE, command, container, docker, generate_token, proxy_container,
    read_bundle, request, verify_sqlite, wait_ready,
)
from multitenant_download_checks import synthetic_expectation, verify_downloads
from multitenant_traffic import (
    FORBIDDEN_MARKERS, SDK_PLATFORM, SDK_VERSION, capture_multitenant_traffic, vocabulary_for,
)


MANIFEST = "/api/v1/sync/manifest"
PARTIAL_FIELDS = {
    "/v1/logs": "rejectedLogRecords",
    "/v1/metrics": "rejectedDataPoints",
    "/v1/traces": "rejectedSpans",
}


def setup_credentials(apps, config, image):
    pairs = {}
    entries = []
    for app, traffic in apps.items():
        writers = [generate_token(image, "ingestion") for _ in range(2)]
        reader, read_hash = generate_token(image, "analysis")
        pairs[app] = ([token for token, _ in writers], reader)
        entries.append({
            "id": app,
            "ingestion_hashes": [digest for _, digest in writers],
            "analysis_hashes": [read_hash],
            "vocabulary": vocabulary_for(traffic.app_version),
            "requests_per_second": 100,
        })
    config.mkdir(mode=0o755)
    path = config / "apps.json"
    path.write_text(json.dumps({"apps": entries}), encoding="utf-8")
    path.chmod(0o644)
    return pairs


def https_request(port, tls, method, path, token, body=None, headers=None):
    request_headers = {"Authorization": f"Bearer {token}"}
    if body is not None:
        request_headers["Content-Type"] = "application/json"
    request_headers.update(headers or {})
    with closing(http.client.HTTPSConnection("127.0.0.1", port, context=tls, timeout=5)) as client:
        client.request(method, path, body=body, headers=request_headers)
        with client.getresponse() as response:
            data = response.read(8 * 1024 * 1024 + 1)
            assert len(data) <= 8 * 1024 * 1024
            return response.status, response.headers, data


def send_app_traffic(port, tls, app, traffic, writers):
    used_writers = set()
    for index, packet in enumerate(traffic.requests):
        use_gzip = index % 2 == 0
        writer = index % len(writers)
        used_writers.add(writer)
        body = gzip.compress(packet.body) if use_gzip else packet.body
        status, _, reply = https_request(
            port, tls, "POST", packet.path, writers[writer], body,
            {"Content-Encoding": "gzip"} if use_gzip else None,
        )
        assert status == 200 and not json.loads(reply).get("partialSuccess"), (app, packet.path, status)
    assert len(used_writers) == len(writers)


def submit_traffic(port, tls, apps, credentials):
    with ThreadPoolExecutor(max_workers=len(apps)) as executor:
        sends = [
            executor.submit(send_app_traffic, port, tls, app, traffic, credentials[app][0])
            for app, traffic in apps.items()
        ]
        for send in sends:
            send.result()
    for app, traffic in apps.items():
        writers, reader = credentials[app]
        packet = next(packet for packet in traffic.requests if packet.path == "/v1/logs")
        status, _, reply = request(port, tls, "POST", packet.path, writers[0], packet.body)
        assert status == 200 and not json.loads(reply).get("partialSuccess"), "Log replay failed"
        assert request(port, tls, "POST", packet.path, reader, packet.body)[0] == 401
        assert request(port, tls, "GET", f"{MANIFEST}?app={app}", writers[0])[0] == 401

        # A registered app with an unregistered metric gets an explicit OTLP rejection.
        bad = json.loads((ROOT / "tests/fixtures/otlp-sdk-v1.json").read_bytes())["/v1/metrics"]
        resource = bad["resourceMetrics"][0]
        for item in resource["resource"]["attributes"]:
            if item["key"] == "service.name":
                item["value"]["stringValue"] = app
            if item["key"] == "service.version":
                item["value"]["stringValue"] = traffic.app_version
        resource["scopeMetrics"][0]["metrics"][0]["name"] = "telemetry.unregistered.synthetic"
        status, _, reply = request(port, tls, "POST", "/v1/metrics", writers[0], json.dumps(bad))
        assert status == 200 and json.loads(reply)["partialSuccess"][PARTIAL_FIELDS["/v1/metrics"]] == "1"

        for other in apps.keys() - {app}:
            assert request(port, tls, "POST", packet.path, credentials[other][0][0], packet.body)[0] == 403
            assert request(port, tls, "GET", f"{MANIFEST}?app={other}", reader)[0] == 403


def archive_manifest(port, tls, app, reader, expected):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        status, _, body = request(port, tls, "GET", f"{MANIFEST}?app={app}", reader)
        assert status == 200, (app, status)
        manifest = json.loads(body)
        totals = Counter()
        for file in manifest["files"]:
            assert file["app_id"] == app
            totals[file["signal"]] += file["row_count"]
        assert all(signal in expected and count <= expected[signal] for signal, count in totals.items())
        if totals == expected:
            assert manifest["next_after"] is None
            return manifest["files"]
        time.sleep(0.25)
    raise RuntimeError(f"The published rows for {app} did not match the synthetic workload.")


def download_cache(server, app, reader, destination, expected_files, *, restored=False):
    token_file = f"/tmp/{app}.token"
    cache = f"{STATE}/{'restored-' if restored else ''}cache-{app}"
    docker(
        "exec", "-i", server, "sh", "-ec",
        'umask 077; cat > "$1"', "sh", token_file, data=reader.encode(),
    )
    args = (
        "exec", server, "telemetryctl", "sync", "--app", app, "--endpoint", "http://127.0.0.1:4318",
        "--cache", cache, "--token-file", token_file, "--allow-insecure-loopback", "--json",
    )
    initial = json.loads(docker(*args).stdout)
    repeated = json.loads(docker(*args).stdout)
    assert initial["files"] == initial["downloaded"] == expected_files
    assert repeated["files"] == expected_files and repeated["downloaded"] == 0
    destination.mkdir(mode=0o700)
    docker("cp", f"{server}:{cache}/.", str(destination))
    return initial


def verify_api_scopes(port, tls, app, reader, files, downloaded, credentials, sessions):
    status, _, body = request(port, tls, "GET", "/api/v1/apps", reader)
    assert status == 200 and json.loads(body) == {"apps": [app]}
    status, _, body = request(port, tls, "GET", f"/api/v1/errors?app={app}", reader)
    assert status == 200, (app, status)
    errors = json.loads(body)["errors"]
    assert sum(group["count"] for group in errors) == 4 * sessions
    assert "fatal" in {group["highest_severity"] for group in errors}
    status, _, body = request(port, tls, "GET", f"/api/v1/alerts?app={app}", reader)
    assert status == 200, (app, status)
    alerts = json.loads(body)["alerts"]
    assert "fatal" in {receipt["rule"] for receipt in alerts}

    for file in files:
        path = f"/api/v1/files/{file['id']}"
        status, headers, payload = https_request(port, tls, "GET", f"{path}?app={app}", reader)
        assert status == 200 and payload == (downloaded / file["name"]).read_bytes()
        etag = f'"{file["blake3"]}"'
        assert headers["ETag"] == etag
        status, _, payload = https_request(
            port, tls, "GET", f"{path}?app={app}", reader, headers={"If-None-Match": etag},
        )
        assert status == 304 and payload == b""
        status, headers, payload = https_request(
            port, tls, "GET", f"{path}?app={app}", reader, headers={"Range": "bytes=0-3"},
        )
        assert status == 206 and payload == b"PAR1" and headers["Content-Range"].startswith("bytes 0-3/")
        for other in credentials.keys() - {app}:
            other_reader = credentials[other][1]
            assert request(port, tls, "GET", f"{path}?app={app}", other_reader)[0] == 403
            assert request(port, tls, "GET", f"{path}?app={other}", other_reader)[0] == 404
    return {"error_groups": len(errors), "error_records": 4 * sessions, "alert_receipts": len(alerts)}


def check_restore(stack, server, settings, proxy, port, tls, directory, output, downloads, credentials, receipts):
    docker("stop", "--time", "3", server)
    backup = docker("cp", f"{server}:{STATE}/.", "-").stdout
    with tempfile.TemporaryDirectory(prefix="integrity.", dir=directory) as path:
        verify_sqlite(backup, Path(path))
    restored = container(stack, *settings)
    docker("cp", "--archive", "-", f"{restored}:{STATE}", data=backup)
    docker("start", restored)
    wait_ready(port, tls, restored, proxy)
    for app, previous in downloads.items():
        reader = credentials[app][1]
        files = archive_manifest(port, tls, app, reader, receipts[app]["archived_records"])
        assert files == previous, (app, "catalog mismatch after restore")
        restored_cache = directory / f"restored-{app}"
        receipts[app]["restored_sync"] = download_cache(
            restored, app, reader, restored_cache, len(files), restored=True,
        )
        for file in files:
            name = file["name"]
            assert (restored_cache / name).read_bytes() == (output / app / name).read_bytes()


def run(options, directory, output):
    revision, _, image, source_digest = read_bundle(options.bundle)
    if docker("image", "inspect", image, check=False).returncode:
        command("docker", "load", "--input", str(options.bundle / "telemetry-image.tar.gz"), timeout=180)
    assert docker("image", "inspect", "--format", "{{.Id}}", image).stdout.decode().strip() == image
    apps = capture_multitenant_traffic(options.library)
    config = directory / "config"
    credentials = setup_credentials(apps, config, image)
    fixture_tokens = tuple(token for writers, reader in credentials.values() for token in (*writers, reader))
    public = directory / "public"
    source_path = f"/corresponding-source/{revision}/telemetry-source.tar.gz"
    archive = public / source_path[1:]
    archive.parent.mkdir(parents=True)
    shutil.copyfile(options.bundle / "telemetry-source.tar.gz", archive)
    archive.chmod(0o644)
    with ExitStack() as stack:
        proxy, port, tls = proxy_container(stack, directory, public)
        settings = (
            "--network", f"container:{proxy}", "--read-only",
            "--memory", "512m", "--pids-limit", "64", "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges",
            "--tmpfs", "/tmp:rw,nosuid,nodev,noexec,size=16m",
            "--mount", f"type=bind,src={config},dst=/test-config,readonly",
            "--env", "TELEMETRY_APPS_FILE=/test-config/apps.json",
            "--env", "TELEMETRY_BIND=127.0.0.1:4318",
            "--env", f"TELEMETRY_SOURCE_URL=https://127.0.0.1:{port}{source_path}",
            "--env", f"TELEMETRY_SOURCE_REVISION={revision}", image,
        )
        server = container(stack, *settings)
        docker("start", server)
        wait_ready(port, tls, server, proxy)
        status, _, served_digest = request(port, tls, "GET", source_path, source_hash=True)
        assert status == 200 and served_digest == source_digest
        submit_traffic(port, tls, apps, credentials)
        docker("restart", "--time", "3", server)
        wait_ready(port, tls, server, proxy)

        receipts = {}
        downloads = {}
        for app, traffic in apps.items():
            reader = credentials[app][1]
            sessions = len(traffic.sessions)
            expected = {"logs": 10 * sessions, "metrics": 2 * sessions, "traces": sessions}
            files = archive_manifest(port, tls, app, reader, expected)
            downloads[app] = files
            downloaded = output / app
            sync_receipt = download_cache(server, app, reader, downloaded, len(files))
            api_receipt = verify_api_scopes(port, tls, app, reader, files, downloaded, credentials, sessions)
            expectation = synthetic_expectation(
                app, traffic.app_version, traffic.sessions, forbidden_strings=FORBIDDEN_MARKERS + fixture_tokens,
                platform=SDK_PLATFORM, sdk_version=SDK_VERSION,
            )
            verification = verify_downloads(
                downloaded, expectation, analysis_command=[str(options.analysis)],
                exports_dir=output / f"{app}-exports",
            )
            receipts[app] = {
                "sessions": sessions, "archived_records": expected, "sync": sync_receipt,
                "api": api_receipt, "verification": verification,
            }
        check_restore(stack, server, settings, proxy, port, tls, directory, output, downloads, credentials, receipts)
    return {
        "revision": revision, "image_id": image, "encodings": ["json", "gzip"],
        "restored_integrity_check": "ok", "apps": receipts,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--library", type=Path, default=ROOT / "target/debug/libtelemetry_ffi.so")
    parser.add_argument("--analysis", type=Path, default=ROOT / "target/debug/telemetry-analysis")
    parser.add_argument("--output", type=Path, required=True, help="new directory for verified downloads")
    options = parser.parse_args()
    options.output = options.output.resolve()
    options.output.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="docker-multitenant.", dir=options.output) as directory:
        receipt = run(options, Path(directory), options.output)
    text = json.dumps(receipt, indent=2) + "\n"
    (options.output / "receipt.json").write_text(text, encoding="utf-8")
    print(text, end="")


if __name__ == "__main__":
    main()
