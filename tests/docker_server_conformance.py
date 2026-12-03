#!/usr/bin/env python3
"""Verify the built server image with disposable state and synthetic OTLP."""

import argparse
import http.client
import io
import json
from pathlib import Path
import subprocess
import tempfile
import time
import uuid


ROOT = Path(__file__).resolve().parents[1]
APP = "example.app"
PORT = 4318


def docker(*args, data=None, check=True):
    return subprocess.run(
        ["docker", *args], input=data, capture_output=True, check=check, timeout=30
    )


def generate_token(image, role):
    output = docker(
        "run", "--rm", "--pull", "never", "--network", "none",
        image, f"generate-{role}-token",
    )
    values = dict(line.split("=", 1) for line in output.stdout.decode().splitlines())
    return values["token"], values["hash"]


class ResponseStream:
    def __init__(self, data):
        self.data = data

    def makefile(self, _mode):
        return io.BytesIO(self.data)


def request(container, method, path, token, body=b""):
    headers = (
        f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
        f"Authorization: Bearer {token}\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n\r\n"
    )
    output = docker(
        "exec", "-i", container, "bash", "-ec",
        f"exec 3<>/dev/tcp/127.0.0.1/{PORT}; cat >&3; cat <&3",
        data=headers.encode() + body,
    )
    reply = http.client.HTTPResponse(ResponseStream(output.stdout))
    reply.begin()
    return reply.status, json.loads(reply.read(64 * 1024) or b"null")


def wait_ready(container):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if docker(
            "exec", container, "telemetry-server", "healthcheck", check=False
        ).returncode == 0:
            return
        time.sleep(0.25)
    raise RuntimeError("The test container did not become ready.")


def verify(image, config):
    image = docker("image", "inspect", "--format", "{{.Id}}", image).stdout.decode().strip()
    ingest_token, ingest_hash = generate_token(image, "ingestion")
    read_token, read_hash = generate_token(image, "analysis")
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
    config.chmod(0o755)
    for path in config.iterdir():
        path.chmod(0o644)
    fixture_path = ROOT / "tests/fixtures/otlp-sdk-v1.json"
    fixture = json.loads(fixture_path.read_bytes())
    revision = uuid.uuid4().hex + uuid.uuid4().hex[:8]
    container = docker(
        "create", "--pull", "never", "--network", "none", "--read-only",
        "--memory", "512m", "--pids-limit", "64", "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges",
        "--mount", f"type=bind,src={config},dst=/test-config,readonly",
        "--env", f"TELEMETRY_BIND=127.0.0.1:{PORT}",
        "--env", f"TELEMETRY_APP_ID={APP}",
        "--env", "TELEMETRY_INGESTION_HASH_FILE=/test-config/ingest.hash",
        "--env", "TELEMETRY_ANALYSIS_HASH_FILE=/test-config/read.hash",
        "--env", "TELEMETRY_VOCABULARY_FILE=/test-config/vocabulary.json",
        "--env", "TELEMETRY_SOURCE_URL=https://example.invalid/synthetic-source",
        "--env", f"TELEMETRY_SOURCE_REVISION={revision}", image,
    ).stdout.decode().strip()
    try:
        docker("start", container)
        wait_ready(container)
        assert docker("exec", container, "id", "-u").stdout.strip() == b"65532"
        for path, body in fixture.items():
            status, reply = request(container, "POST", path, ingest_token, json.dumps(body).encode())
            assert status == 200 and not reply.get("partialSuccess"), (path, status)
        manifest_path = f"/api/v1/sync/manifest?app={APP}"
        assert request(container, "GET", manifest_path, ingest_token)[0] == 401

        docker("restart", "--time", "3", container)
        wait_ready(container)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            status, manifest = request(container, "GET", manifest_path, read_token)
            assert status == 200, status
            files = manifest["files"]
            if {file["signal"] for file in files} == {"logs", "metrics", "traces"}:
                break
            time.sleep(0.25)
        else:
            raise RuntimeError("The restarted server did not publish all three signals.")
        assert len(files) == 3 and sum(file["row_count"] for file in files) == 3

        docker(
            "exec", "-i", container, "sh", "-ec",
            "umask 077; cat > /var/lib/telemetry/read.token",
            data=read_token.encode(),
        )
        receipt = docker(
            "exec", container, "telemetryctl", "sync", "--app", APP, "--endpoint",
            f"http://127.0.0.1:{PORT}", "--cache", "/var/lib/telemetry/smoke-cache",
            "--token-file", "/var/lib/telemetry/read.token", "--allow-insecure-loopback", "--json",
        )
        result = json.loads(receipt.stdout)
        assert result["files"] == 3 and result["downloaded"] == 3
        print(json.dumps({"image_id": image, "archive_records": 3, "sync": result}, indent=2))
    except Exception:
        logs = docker("logs", "--tail", "20", container, check=False)
        print(logs.stdout.decode(errors="replace") + logs.stderr.decode(errors="replace"))
        raise
    finally:
        docker("rm", "--force", "--volumes", container)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, help="already-built telemetry-server image")
    options = parser.parse_args()
    target = ROOT / "target"
    target.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="docker-conformance.", dir=target) as path:
        verify(options.image, Path(path))


if __name__ == "__main__":
    main()
