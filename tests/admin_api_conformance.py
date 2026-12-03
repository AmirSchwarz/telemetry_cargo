"""Verify app provisioning and ingestion-key management over localhost HTTP."""

import argparse
from contextlib import closing
import http.client
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import uuid

from server_platform_conformance import local_server, run, token_pair, unused_port, write_private


ADMIN_API = "/admin/api/v1"
APP = "rest.managed"
OTHER_APP = "rest.second"
STATIC_APP = "rest.configured"
VOCABULARY = {
    "releases": ["1.0.0"],
    "platforms": ["linux"],
    "sdk_versions": ["0.1.0"],
    "properties": {"error": {"code": ["import.failed"]}},
}
FIXTURE = Path(__file__).with_name("fixtures") / "otlp-sdk-v1.json"


def request(port, method, route, expected_status, token=None, body=None, admin=False):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if body is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(body).encode()
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
        connection.request(method, route, body, headers)
        with connection.getresponse() as response:
            data = response.read(1024 * 1024 + 1)
            assert response.status == expected_status, (
                method, route, expected_status, response.status
            )
            assert len(data) <= 1024 * 1024
            if admin:
                cache_control = response.getheader("Cache-Control", "")
                assert "no-store" in cache_control, (method, route, response.status)
                if expected_status == 401:
                    assert response.getheader("WWW-Authenticate") == "Bearer"
    return json.loads(data) if data else None


def apps(port, admin_token, expected):
    reply = request(port, "GET", f"{ADMIN_API}/apps", 200, admin_token, admin=True)
    assert reply == {"apps": sorted(expected)}


def create_app(port, admin_token, app_id):
    reply = request(
        port, "POST", f"{ADMIN_API}/apps", 201, admin_token,
        {"id": app_id, "vocabulary": VOCABULARY, "requests_per_second": 50},
        admin=True,
    )
    return issued_token(reply, app_id)


def token_route(app_id):
    return f"{ADMIN_API}/apps/{app_id}/tokens"


def issued_token(reply, app_id):
    assert set(reply) == {"app_id", "id", "token"}
    assert reply["app_id"] == app_id
    assert isinstance(reply["id"], int) and reply["id"] > 0
    assert len(reply["token"]) == 64 and len(bytes.fromhex(reply["token"])) == 32
    return reply["id"], reply["token"]


def token_states(port, admin_token, app_id):
    reply = request(port, "GET", token_route(app_id), 200, admin_token, admin=True)
    assert set(reply) == {"tokens", "next_after"} and reply["next_after"] is None
    states = {}
    for row in reply["tokens"]:
        assert set(row) == {"id", "app_id", "role", "state"}
        assert row["app_id"] == app_id and row["role"] == "ingestion"
        states[row["id"]] = row["state"]
    return states


def upload(port, app_id, token, expected_status=200):
    body = json.loads(FIXTURE.read_bytes())["/v1/logs"]
    resource = body["resourceLogs"][0]
    for attribute in resource["resource"]["attributes"]:
        if attribute["key"] == "service.name":
            attribute["value"]["stringValue"] = app_id
    record = resource["scopeLogs"][0]["logRecords"][0]
    for attribute in record["attributes"]:
        if attribute["key"] == "telemetry.event_id":
            attribute["value"]["stringValue"] = str(uuid.uuid4())
    reply = request(port, "POST", "/v1/logs", expected_status, token, body)
    if expected_status == 200:
        assert not reply.get("partialSuccess"), "Synthetic OTLP log was rejected"


def exercise_provisioning(port, admin_token):
    app_route = f"{ADMIN_API}/apps"
    new_app = {"id": APP, "vocabulary": VOCABULARY}
    request(port, "POST", app_route, 400, admin_token, {**new_app, "id": ".."}, admin=True)
    request(port, "GET", app_route, 401, admin=True)
    request(port, "POST", app_route, 401, "invalid", new_app, admin=True)
    apps(port, admin_token, [])
    request(
        port, "POST", app_route, 400, admin_token,
        dict(new_app, requests_per_second=0), admin=True,
    )
    apps(port, admin_token, [])
    contract = request(port, "GET", f"{ADMIN_API}/openapi.json", 200, admin_token, admin=True)
    assert "openapi" in contract and "paths" in contract

    original_id, original_token = create_app(port, admin_token, APP)
    upload(port, APP, original_token)
    request(port, "GET", app_route, 401, original_token, admin=True)
    request(port, "POST", app_route, 401, original_token, new_app, admin=True)
    request(port, "POST", token_route(APP), 401, original_token, admin=True)
    request(port, "POST", app_route, 409, admin_token, new_app, admin=True)
    assert token_states(port, admin_token, APP) == {original_id: "active"}
    apps(port, admin_token, [APP])
    upload(port, APP, admin_token, 401)
    for token in (admin_token, original_token):
        request(port, "GET", "/api/v1/apps", 401, token)

    _, other_token = create_app(port, admin_token, OTHER_APP)
    upload(port, OTHER_APP, original_token, 403)
    request(
        port, "DELETE", f"{token_route(OTHER_APP)}/{original_id}", 404, admin_token, admin=True
    )
    upload(port, APP, original_token)

    replacement_id, replacement = issued_token(
        request(port, "POST", token_route(APP), 201, admin_token, admin=True), APP
    )
    assert replacement_id != original_id and replacement != original_token
    upload(port, APP, replacement)
    request(port, "DELETE", f"{token_route(APP)}/{original_id}", 204, admin_token, admin=True)
    upload(port, APP, original_token, 401)
    assert token_states(port, admin_token, APP) == {
        original_id: "revoked",
        replacement_id: "active",
    }
    return original_id, original_token, replacement_id, replacement, other_token


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    server = parser.parse_args().server.resolve()
    with tempfile.TemporaryDirectory(prefix="telemetry-admin-api-") as directory:
        root = Path(directory).resolve()
        archive = root / "archive"
        archive.mkdir(mode=0o700)
        database = root / "journal.sqlite"
        admin_key = dict(
            line.split("=", 1) for line in run([server, "generate-admin-api-token"]).splitlines()
        )
        admin_token = admin_key["token"]
        assert admin_token.startswith("admin_") and len(admin_key["hash"]) == 64
        hash_file = root / "admin.hash"
        write_private(hash_file, admin_key["hash"])
        port = unused_port()
        environment = {key: value for key, value in os.environ.items() if not key.startswith("TELEMETRY_")}
        environment.update({
            "TELEMETRY_BIND": f"127.0.0.1:{port}",
            "TELEMETRY_JOURNAL_PATH": str(database),
            "TELEMETRY_ARCHIVE_DIRECTORY": str(archive),
            "TELEMETRY_SOURCE_URL": "https://example.invalid/synthetic-source",
            "TELEMETRY_SOURCE_REVISION": uuid.uuid4().hex + uuid.uuid4().hex[:8],
        })
        enabled = dict(environment, TELEMETRY_ADMIN_API_HASH_FILE=str(hash_file))
        first_log = root / "first.log"
        with local_server(server, enabled, port, first_log, hard_stop=True):
            original_id, original, replacement_id, replacement, other_token = exercise_provisioning(
                port, admin_token
            )

        _, static_ingestion_hash = token_pair(server, "generate-ingestion-token")
        analysis, analysis_hash = token_pair(server, "generate-analysis-token")
        app_file = root / "static-apps.json"
        write_private(app_file, json.dumps({"apps": [{
            "id": STATIC_APP,
            "vocabulary": VOCABULARY,
            "ingestion_hashes": [static_ingestion_hash],
            "analysis_hashes": [analysis_hash],
        }]}))
        second_log = root / "second.log"
        with local_server(server, dict(enabled, TELEMETRY_APPS_FILE=str(app_file)), port, second_log):
            apps(port, admin_token, [APP, OTHER_APP, STATIC_APP])
            assert request(port, "GET", "/api/v1/apps", 200, analysis) == {"apps": [STATIC_APP]}
            request(port, "GET", f"{ADMIN_API}/apps", 401, analysis, admin=True)
            upload(port, APP, replacement)
            upload(port, OTHER_APP, other_token)
            upload(port, APP, original, 401)
            assert token_states(port, admin_token, APP) == {
                original_id: "revoked",
                replacement_id: "active",
            }
            with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as connection:
                analysis_id, = connection.execute(
                    "SELECT id FROM service_credentials WHERE app_id = ? AND role = 'analysis'",
                    (STATIC_APP,),
                ).fetchone()
            request(
                port, "DELETE", f"{token_route(STATIC_APP)}/{analysis_id}", 404,
                admin_token, admin=True,
            )
            request(port, "GET", "/api/v1/apps", 200, analysis)

        disabled_log = root / "disabled.log"
        with local_server(server, environment, port, disabled_log):
            request(port, "GET", f"{ADMIN_API}/apps", 404, admin_token)
            upload(port, APP, replacement)
            upload(port, APP, original, 401)
        for path in (first_log, second_log, disabled_log):
            log = path.read_text(encoding="utf-8")
            for secret in (admin_token, original, replacement, other_token, analysis):
                assert secret not in log, "Credential leaked into server log"
    print("Validated admin-only REST provisioning, rotation, scoped revoke and restart persistence.")


if __name__ == "__main__":
    main()
