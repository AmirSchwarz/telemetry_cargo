#!/usr/bin/env python3
"""Rehearse a release bundle behind TLS with synthetic data and a fresh restore."""

import argparse
from contextlib import ExitStack, closing
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import ssl
import subprocess
import tarfile
import tempfile
import time

from docker_server_conformance import APP, ROOT, docker, generate_token


ARTIFACTS = {
    "telemetry-image.tar.gz",
    "telemetry-source.tar.gz",
    "source-revision.txt",
    "image-tag.txt",
    "image-id.txt",
}
PROXY_IMAGE = "nginx:stable-alpine"
STATE = "/var/lib/telemetry"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_bundle(bundle):
    checksums = {}
    for line in (bundle / "SHA256SUMS").read_text().splitlines():
        match = re.fullmatch(r"([0-9a-f]{64})  ([a-z0-9.-]+)", line)
        if not match:
            raise RuntimeError("Invalid bundle checksum entry.")
        expected, filename = match.groups()
        if filename not in ARTIFACTS or filename in checksums:
            raise RuntimeError(f"Unexpected bundle file {filename}.")
        if digest(bundle / filename) != expected:
            raise RuntimeError(f"Checksum mismatch for {filename}.")
        checksums[filename] = expected
    if checksums.keys() != ARTIFACTS:
        raise RuntimeError("The release bundle is incomplete.")
    revision = (bundle / "source-revision.txt").read_text().strip()
    tag = (bundle / "image-tag.txt").read_text().strip()
    image = (bundle / "image-id.txt").read_text().strip()
    if not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", revision):
        raise RuntimeError("Invalid bundle source revision.")
    if not re.fullmatch(rf"telemetry-server:{revision}-(?:amd64|arm64)", tag):
        raise RuntimeError("Invalid bundle image tag.")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
        raise RuntimeError("Invalid bundle image ID.")
    return revision, tag, image, checksums["telemetry-source.tar.gz"]


def command(*args, timeout=30):
    return subprocess.run(args, capture_output=True, check=True, timeout=timeout)


def tls_material(directory):
    ca, key = directory / "ca.pem", directory / "ca.key"
    leaf, leaf_key = directory / "leaf.pem", directory / "leaf.key"
    csr, ext = directory / "leaf.csr", directory / "leaf.ext"
    ext.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        "subjectAltName=IP:127.0.0.1\n"
        "subjectKeyIdentifier=hash\n"
        "authorityKeyIdentifier=keyid,issuer\n"
    )
    command(
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=Telemetry rehearsal CA", "-keyout", str(key), "-out", str(ca),
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        "-addext", "subjectKeyIdentifier=hash",
    )
    command(
        "openssl", "req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=127.0.0.1",
        "-keyout", str(leaf_key), "-out", str(csr),
    )
    command(
        "openssl", "x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(key),
        "-set_serial", "1", "-days", "1", "-extfile", str(ext), "-out", str(leaf),
    )
    ca.chmod(0o600)
    key.unlink()
    return ca, leaf, leaf_key


def container(stack, *args):
    identifier = docker("create", "--pull", "never", *args).stdout.decode().strip()
    stack.callback(docker, "rm", "--force", "--volumes", identifier)
    return identifier


def proxy_container(stack, directory, public):
    ca, leaf, leaf_key = tls_material(directory)
    default = directory / "tls.conf"
    default.write_text(
        "server {\n"
        "    listen 443 ssl;\n"
        "    server_name 127.0.0.1;\n"
        "    ssl_certificate /etc/nginx/rehearsal/leaf.pem;\n"
        "    ssl_certificate_key /etc/nginx/rehearsal/leaf.key;\n"
        "    include /etc/nginx/rehearsal/telemetrics.locations.conf;\n"
        "}\n"
    )
    include = ROOT / "deployment/nginx/telemetrics.locations.conf"
    if docker("image", "inspect", PROXY_IMAGE, check=False).returncode:
        command("docker", "pull", PROXY_IMAGE, timeout=180)
    proxy = container(
        stack, "--publish", "127.0.0.1::443/tcp",
        "--mount", f"type=bind,src={default},dst=/etc/nginx/conf.d/default.conf,readonly",
        "--mount", f"type=bind,src={leaf},dst=/etc/nginx/rehearsal/leaf.pem,readonly",
        "--mount", f"type=bind,src={leaf_key},dst=/etc/nginx/rehearsal/leaf.key,readonly",
        "--mount", f"type=bind,src={include},dst=/etc/nginx/rehearsal/telemetrics.locations.conf,readonly",
        "--mount", f"type=bind,src={public},dst=/srv/telemetrics/public,readonly",
        PROXY_IMAGE,
    )
    docker("start", proxy)
    published = docker("port", proxy, "443/tcp").stdout.decode().strip()
    # The test must never send an OTLP payload to any other host.
    match = re.fullmatch(r"127\.0\.0\.1:(\d+)", published)
    if not match:
        raise RuntimeError("The rehearsal proxy failed to bind to host loopback only.")
    return proxy, int(match.group(1)), ssl.create_default_context(cafile=str(ca))


def make_server(stack, proxy, config, image, revision, source_url):
    return container(
        stack, "--network", f"container:{proxy}", "--read-only",
        "--memory", "512m", "--pids-limit", "64", "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges",
        "--tmpfs", "/tmp:rw,nosuid,nodev,noexec,size=16m",
        "--mount", f"type=bind,src={config},dst=/test-config,readonly",
        "--env", "TELEMETRY_BIND=127.0.0.1:4318",
        "--env", f"TELEMETRY_APP_ID={APP}",
        "--env", "TELEMETRY_INGESTION_HASH_FILE=/test-config/ingest.hash",
        "--env", "TELEMETRY_ANALYSIS_HASH_FILE=/test-config/read.hash",
        "--env", "TELEMETRY_VOCABULARY_FILE=/test-config/vocabulary.json",
        "--env", f"TELEMETRY_SOURCE_URL={source_url}",
        "--env", f"TELEMETRY_SOURCE_REVISION={revision}", image,
    )


def request(port, tls, method, path, token=None, body=None, *, source_hash=False):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if body is not None:
        headers["Content-Type"] = "application/json"
    with closing(http.client.HTTPSConnection("127.0.0.1", port, context=tls, timeout=5)) as client:
        client.request(method, path, body=body, headers=headers)
        with client.getresponse() as response:
            content = hashlib.file_digest(response, "sha256").hexdigest() if source_hash else response.read()
            return response.status, response.headers, content


def wait_ready(port, tls, server, proxy):
    deadline = time.monotonic() + 15
    status = None
    while time.monotonic() < deadline:
        try:
            status = request(port, tls, "GET", "/health/ready")[0]
            if status == 200:
                return
        except OSError as error:
            status = str(error)
        time.sleep(0.25)
    for label, identifier in (("server", server), ("proxy", proxy)):
        logs = docker("logs", "--tail", "20", identifier, check=False)
        print(f"{label} logs\n{(logs.stdout + logs.stderr).decode(errors='replace')}", flush=True)
    raise RuntimeError(f"The HTTPS service did not become ready. Last result was {status}.")


def wait_for_archive(port, tls, read_token):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        status, _, body = request(port, tls, "GET", f"/api/v1/sync/manifest?app={APP}", read_token)
        assert status == 200, status
        files = json.loads(body)["files"]
        if {file["signal"] for file in files} == {"logs", "metrics", "traces"}:
            assert len(files) == 3 and sum(file["row_count"] for file in files) == 3
            return
        time.sleep(0.25)
    raise RuntimeError("The HTTPS manifest did not contain all three signals.")


def sync(container_id, token):
    docker(
        "exec", "-i", container_id, "sh", "-ec",
        "umask 077; cat > /tmp/rehearsal.token", data=token.encode(),
    )
    receipt = docker(
        "exec", container_id, "telemetryctl", "sync", "--app", APP, "--endpoint",
        "http://127.0.0.1:4318", "--cache", "/tmp/rehearsal-cache",
        "--token-file", "/tmp/rehearsal.token", "--allow-insecure-loopback", "--json",
    )
    result = json.loads(receipt.stdout)
    assert result["files"] == 3 and result["downloaded"] == 3
    return result


def verify_sqlite(backup, output):
    allowed = {"journal.sqlite", "journal.sqlite-shm", "journal.sqlite-wal"}
    with tarfile.open(fileobj=io.BytesIO(backup), mode="r:") as state:
        for member in state:
            if member.isfile() and member.name.lstrip("./") in allowed:
                with state.extractfile(member) as original:
                    (output / member.name.lstrip("./")).write_bytes(original.read())
    with closing(sqlite3.connect((output / "journal.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]


def private_file(path, contents):
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as stream:
        stream.write(contents)


def rehearsal(bundle, directory, *, keep=False, check_binding=True):
    revision, _, image, source_digest = read_bundle(bundle)
    if docker("image", "inspect", image, check=False).returncode:
        command("docker", "load", "--input", str(bundle / "telemetry-image.tar.gz"), timeout=180)
    assert docker("image", "inspect", "--format", "{{.Id}}", image).stdout.decode().strip() == image

    ingest_token, ingest_hash = generate_token(image, "ingestion")
    read_token, read_hash = generate_token(image, "analysis")
    config = directory / "config"
    config.mkdir(mode=0o755)
    (config / "ingest.hash").write_text(ingest_hash)
    (config / "read.hash").write_text(read_hash)
    (config / "vocabulary.json").write_text(json.dumps({
        "releases": ["1.0.0"],
        "sdk_versions": ["0.1.0"],
        "platforms": ["linux"],
        "properties": {"error": {"code": ["import.failed"]}},
        "metrics": ["documents.imported"],
        "spans": ["document.ocr"],
    }))
    for path in config.iterdir():
        path.chmod(0o644)
    fixture = json.loads((ROOT / "tests/fixtures/otlp-sdk-v1.json").read_bytes())

    public = directory / "public"
    source_path = f"/corresponding-source/{revision}/telemetry-source.tar.gz"
    archive = public / source_path[1:]
    archive.parent.mkdir(parents=True)
    shutil.copyfile(bundle / "telemetry-source.tar.gz", archive)
    archive.chmod(0o644)

    with ExitStack() as staging, ExitStack() as temporary:
        proxy, port, tls = proxy_container(staging, directory, public)
        source_url = f"https://127.0.0.1:{port}{source_path}"
        if check_binding:
            wrong_revision = ("1" if revision[0] == "0" else "0") + revision[1:]
            negative = make_server(temporary, proxy, config, image, wrong_revision, source_url)
            docker("start", negative)
            assert docker("wait", negative).stdout.strip() == b"1"
            assert b"source revision" in docker("logs", negative).stderr.lower()
        first = make_server(temporary, proxy, config, image, revision, source_url)
        docker("start", first)
        wait_ready(port, tls, first, proxy)
        assert docker("exec", first, "id", "-u").stdout.strip() == b"65532"
        status, headers, _ = request(port, tls, "GET", "/")
        assert status == 200 and headers["X-Telemetry-Source-Revision"] == revision
        assert headers["Link"].startswith(f"<{source_url}>")
        status, _, served_digest = request(port, tls, "GET", source_path, source_hash=True)
        assert status == 200 and served_digest == source_digest
        assert request(port, tls, "GET", "/admin")[0] == 404
        assert request(port, tls, "GET", "/admin/login")[0] == 404
        for path, body in fixture.items():
            status, _, reply = request(port, tls, "POST", path, ingest_token, json.dumps(body).encode())
            assert status == 200 and not json.loads(reply).get("partialSuccess"), (path, status)
        assert request(port, tls, "GET", f"/api/v1/sync/manifest?app={APP}", ingest_token)[0] == 401

        docker("restart", "--time", "3", first)
        wait_ready(port, tls, first, proxy)
        wait_for_archive(port, tls, read_token)
        downloaded = sync(first, read_token)

        docker("stop", "--time", "3", first)
        backup = docker("cp", f"{first}:{STATE}/.", "-").stdout
        with tempfile.TemporaryDirectory(prefix="integrity.", dir=directory) as path:
            verify_sqlite(backup, Path(path))
        restored = make_server(staging, proxy, config, image, revision, source_url)
        docker("cp", "--archive", "-", f"{restored}:{STATE}", data=backup)
        docker("start", restored)
        wait_ready(port, tls, restored, proxy)
        wait_for_archive(port, tls, read_token)
        restored_download = sync(restored, read_token)
        receipt = {
            "revision": revision,
            "image_id": image,
            "https_source_sha256": source_digest,
            "archive_records": 3,
            "before_restore": downloaded,
            "after_restore": restored_download,
            "sqlite_integrity_check": "ok",
        }
        if keep:
            ingress_file = directory / "ingestion.token"
            analysis_file = directory / "analysis.token"
            private_file(ingress_file, ingest_token + "\n")
            private_file(analysis_file, read_token + "\n")
            receipt["staging"] = {
                "https_url": f"https://127.0.0.1:{port}",
                "source_url": source_url,
                "ca_certificate": str(directory / "ca.pem"),
                "ingestion_token_file": str(ingress_file),
                "analysis_token_file": str(analysis_file),
                "cleanup_container_ids": [restored, proxy],
            }
            private_file(directory / "receipt.json", json.dumps(receipt, indent=2) + "\n")
            staging.pop_all()
        print(json.dumps(receipt, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path, help="directory produced by build-docker-release.sh")
    parser.add_argument(
        "--keep-directory", type=Path,
        help="new directory for a running loopback staging instance and its private receipt",
    )
    options = parser.parse_args()
    if options.keep_directory:
        directory = options.keep_directory.absolute()
        directory.mkdir(mode=0o700)
        rehearsal(options.bundle.resolve(), directory, keep=True)
        return
    target = ROOT / "target"
    target.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="docker-rehearsal.", dir=target) as path:
        rehearsal(options.bundle.resolve(), Path(path))


if __name__ == "__main__":
    main()
