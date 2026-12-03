#!/usr/bin/env python3
"""Capture bounded synthetic OTLP from independent native SDK sessions."""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import platform
from queue import Empty, Queue
from threading import Thread
import uuid

from otlp_collector_conformance import NativeSdk, attributes


DEFAULT_APPS = {"simulation.alpha": "1.2.0", "simulation.beta": "2.3.0"}
SDK_VERSION = "0.1.0"
SDK_PLATFORM = "macos" if platform.system() == "Darwin" else platform.system().lower()
FORBIDDEN_MARKERS = (
    "native-synthetic-private-marker",
    "synthetic-private-report.pdf",
    "telemetry-fixture@example.invalid",
    "simulation.disabled.action",
    "simulation.discarded.action",
)
SIGNALS = {
    "/v1/logs": ("resourceLogs", "scopeLogs", "logRecords"),
    "/v1/metrics": ("resourceMetrics", "scopeMetrics", "metrics"),
    "/v1/traces": ("resourceSpans", "scopeSpans", "spans"),
}
LOCAL_COUNTS = {"trace": 1, "debug": 1, "info_sampled_out": 0, "warn_sampled_out": 0}
WIRE_SEVERITIES = {
    "info": (9, "INFO"),
    "warn": (13, "WARN"),
    "error": (17, "ERROR"),
    "critical": (21, "CRITICAL"),
    "fatal": (24, "FATAL"),
}


@dataclass(frozen=True)
class CapturedRequest:
    app_id: str
    path: str
    body: bytes


@dataclass(frozen=True)
class SessionReceipt:
    session_id: str
    workflow_id: str
    trace_id: str
    span_id: str
    local_diagnostic_counts: Mapping[str, int]


@dataclass(frozen=True)
class AppTraffic:
    app_version: str
    requests: tuple[CapturedRequest, ...]
    sessions: tuple[SessionReceipt, ...]


def vocabulary_for(app_version: str) -> dict:
    """Return the server's allowed identifiers for this synthetic app version."""
    return {
        "releases": [app_version],
        "sdk_versions": [SDK_VERSION],
        "platforms": [SDK_PLATFORM],
        "properties": {
            "action": {"id": ["search.submit"]},
            "error": {
                "code": ["import.failed"],
                "component": ["documents"],
                "operation": ["import"],
            },
            "workflow.start": {"name": ["document.import"]},
            "workflow.step": {"step": ["files_selected"]},
        },
        "metrics": ["documents.imported"],
        "spans": ["document.ocr"],
    }


def collector_handler(prefix: str, captured: Queue[CapturedRequest]):
    class Collector(BaseHTTPRequestHandler):
        def log_message(self, _format, *args):
            pass

        def do_POST(self):
            path = self.path.removeprefix(prefix)
            if not self.path.startswith(prefix) or path not in SIGNALS:
                self.send_error(404)
                return
            if self.headers.get_content_type() != "application/json":
                self.send_error(415)
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                self.send_error(400)
                return
            if not 0 < length <= 256 * 1024:
                self.send_error(413)
                return
            self.connection.settimeout(5)
            body = self.rfile.read(length)
            key = SIGNALS[path][0]
            try:
                resources = json.loads(body)[key]
                app_ids = {
                    attributes(resource["resource"]["attributes"])["service.name"]
                    for resource in resources
                }
                (app_id,) = app_ids
            except (KeyError, TypeError, ValueError):
                self.send_error(400)
                return
            captured.put_nowait(CapturedRequest(app_id, path, body))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

    return Collector


def generate_session(library, endpoint, app_id, app_version):
    sdk = NativeSdk(library, {
        "app_id": app_id,
        "app_version": app_version,
        "endpoint": endpoint,
        "allow_insecure_loopback": True,
        "flush_interval_ms": 60_000,
    })
    try:
        sdk.call("action", id=FORBIDDEN_MARKERS[3], result="success")
        assert sdk.call("diagnostics")["queue_depth"] == 0
        for category in ("usage_aggregate", "diagnostics", "usage_session", "performance"):
            sdk.call("set_consent", category=category, enabled=True)
        sdk.call("set_diagnostic_sampling", info_every=1, warn_every=1)
        sdk.call("action", id="search.submit", result="success")
        sdk.call("capture_error", code="import.failed", message=" ".join(FORBIDDEN_MARKERS[:3]))
        for severity in ("trace", "debug", *WIRE_SEVERITIES):
            sdk.call(
                "report_diagnostic" if severity in ("trace", "debug", "info", "warn") else "report_error",
                report={
                    "code": "import.failed",
                    "component": "documents",
                    "operation": "import",
                    "severity": severity,
                    "recoverability": "recoverable",
                },
            )
        counts = sdk.call("local_diagnostic_counts")
        assert counts == LOCAL_COUNTS
        workflow = sdk.call("workflow_start", name="document.import")["id"]
        sdk.call("workflow_step", id=workflow, step="files_selected")
        sdk.call("workflow_end", id=workflow, outcome="complete")
        sdk.call("increment", name="documents.imported", amount=3)
        sdk.call("increment", name="documents.imported", amount=-1)
        sdk.call("span", name="document.ocr", duration_ms=12.5)
        sdk.call("flush", timeout_ms=10_000)
        assert sdk.call("diagnostics")["queue_depth"] == 0
        sdk.call("action", id=FORBIDDEN_MARKERS[4], result="success")
        sdk.call("set_consent", category="usage_aggregate", enabled=False)
        sdk.call("shutdown", timeout_ms=1000)
        return workflow, counts
    finally:
        sdk.destroy()


def inspect_session(requests, app_id, app_version, workflow, counts):
    records = {path: [] for path in SIGNALS}
    for request in requests:
        assert request.app_id == app_id
        assert all(marker.encode() not in request.body for marker in FORBIDDEN_MARKERS)
        resource_key, scope_key, record_key = SIGNALS[request.path]
        for resource in json.loads(request.body)[resource_key]:
            identity = attributes(resource["resource"]["attributes"])
            assert identity["service.name"] == app_id
            assert identity["service.version"] == app_version
            assert identity["telemetry.platform"] == SDK_PLATFORM
            assert identity["telemetry.sdk.version"] == SDK_VERSION
            for scope in resource[scope_key]:
                records[request.path].extend(scope[record_key])

    logs = records["/v1/logs"]
    assert Counter(log["body"]["stringValue"] for log in logs) == {
        "action": 1, "error": 6, "workflow.start": 1, "workflow.step": 1, "workflow.end": 1,
    }
    session_ids, severities = set(), {}
    workflows = {
        "workflow.start": ("name", "document.import"),
        "workflow.step": ("step", "files_selected"),
        "workflow.end": ("outcome", "complete"),
    }
    for log in logs:
        assert log["severityNumber"] not in (1, 5)
        labels = attributes(log["attributes"])
        event = log["body"]["stringValue"]
        if event in workflows:
            property_name, expected = workflows[event]
            assert labels[f"telemetry.property.{property_name}"] == expected
            assert labels["telemetry.workflow_id"] == workflow
            session_ids.add(labels["telemetry.session_id"])
            continue
        assert "telemetry.session_id" not in labels
        assert "telemetry.workflow_id" not in labels
        if event == "action":
            assert labels["telemetry.property.id"] == "search.submit"
            assert labels["telemetry.property.result"] == "success"
            continue
        assert labels["telemetry.property.code"] == "import.failed"
        severity = labels.get("telemetry.property.severity")
        if severity is None:
            assert log["severityNumber"] == 17
            assert labels["telemetry.property.message"] == "[redacted]"
            continue
        assert labels["telemetry.property.component"] == "documents"
        assert labels["telemetry.property.operation"] == "import"
        assert labels["telemetry.property.recoverability"] == "recoverable"
        assert severity not in severities
        severities[severity] = (log["severityNumber"], log["severityText"])
    assert severities == WIRE_SEVERITIES
    (session_id,) = session_ids
    assert uuid.UUID(session_id).version == 4
    assert uuid.UUID(workflow).version == 4

    (counter,) = records["/v1/metrics"]
    assert counter["name"] == "telemetry.documents.imported"
    assert counter["sum"]["aggregationTemporality"] == 1
    assert not counter["sum"]["isMonotonic"]
    points = counter["sum"]["dataPoints"]
    assert [point["asDouble"] for point in points] == [3, -1]
    for point in points:
        labels = attributes(point["attributes"])
        assert "telemetry.session_id" not in labels
        assert "telemetry.workflow_id" not in labels

    (span,) = records["/v1/traces"]
    assert span["name"] == "document.ocr"
    assert int(span["endTimeUnixNano"]) - int(span["startTimeUnixNano"]) == 12_500_000
    assert "telemetry.session_id" not in attributes(span["attributes"])
    assert len(span["traceId"]) == 32 and len(span["spanId"]) == 16
    return SessionReceipt(session_id, workflow, span["traceId"], span["spanId"], counts)


def capture_multitenant_traffic(
    library: str | Path, *, sessions_per_app: int = 3, app_versions: Mapping[str, str] = DEFAULT_APPS,
) -> dict[str, AppTraffic]:
    """Generate and verify native traffic locally, then return raw OTLP for HTTPS replay."""
    if len(app_versions) != 2 or len(set(app_versions.values())) != 2:
        raise ValueError("Two apps with distinct versions are required.")
    if not 2 <= sessions_per_app <= 8:
        raise ValueError("The synthetic rehearsal requires two to eight sessions per app.")
    prefix = f"/capture-{uuid.uuid4().hex}"
    captured: Queue[CapturedRequest] = Queue(maxsize=len(app_versions) * sessions_per_app * 8)
    with ThreadingHTTPServer(("127.0.0.1", 0), collector_handler(prefix, captured)) as receiver:
        endpoint = f"http://127.0.0.1:{receiver.server_port}{prefix}"
        worker = Thread(target=receiver.serve_forever, daemon=True)
        worker.start()
        try:
            traffic = {}
            for app_id, app_version in app_versions.items():
                requests, sessions = [], []
                for _ in range(sessions_per_app):
                    workflow, counts = generate_session(library, endpoint, app_id, app_version)
                    packets = []
                    while True:
                        try:
                            packets.append(captured.get_nowait())
                        except Empty:
                            break
                    sessions.append(inspect_session(packets, app_id, app_version, workflow, counts))
                    requests.extend(packets)
                traffic[app_id] = AppTraffic(app_version, tuple(requests), tuple(sessions))
        finally:
            receiver.shutdown()
            worker.join()
    sessions = [session for app in traffic.values() for session in app.sessions]
    for key in ("session_id", "workflow_id", "trace_id", "span_id"):
        assert len({getattr(session, key) for session in sessions}) == len(sessions)
    return traffic


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--library", type=Path, required=True)
    parser.add_argument("--sessions-per-app", type=int, default=3)
    args = parser.parse_args()
    traffic = capture_multitenant_traffic(args.library, sessions_per_app=args.sessions_per_app)
    print(json.dumps({
        app_id: {"version": app.app_version, "requests": len(app.requests), "sessions": len(app.sessions)}
        for app_id, app in traffic.items()
    }, indent=2))


if __name__ == "__main__":
    main()
