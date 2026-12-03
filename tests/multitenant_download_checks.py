"""Verify one synthetic tenant's downloaded archive and local export receipts."""

from collections import Counter
import csv
import io
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import uuid


MANIFEST_LIMIT = 1024 * 1024
FILE_LIMIT = 512
ROW_LIMIT = 2000
ARCHIVE_BYTES_LIMIT = 64 * 1024 * 1024
SIGNALS = ("logs", "metrics", "traces")
EXPORT_FIELDS = (
    "app_id", "app_version", "signal", "received_at_unix_ms",
    "occurred_at_unix_nano", "platform", "sdk_version", "schema_version",
    "category", "event_type", "severity_number",
)
INTEGER_EXPORT_FIELDS = frozenset({
    "received_at_unix_ms", "occurred_at_unix_nano", "schema_version", "severity_number"
})
SEVERITIES = {"info": 9, "warn": 13, "error": 17, "critical": 21, "fatal": 24}
ARCHIVE_NAME = re.compile(r"archive-[0-9]{20}\.parquet\Z")


class VerificationError(RuntimeError):
    """An archive assertion failed, with no row data in its message."""


def require(condition, reason):
    if not condition:
        raise VerificationError(reason)


def synthetic_expectation(
    app_id, release, sessions, *, forbidden_strings=(), platform="linux", sdk_version="0.1.0"
):
    """Return expected normalized records for the shared native SDK fixture.

    Each session may be a mapping or an object with session_id, workflow_id,
    trace_id, and span_id. Session/trace identities are verified but never
    included in the receipt.
    """
    sessions = tuple(sessions)
    require(sessions, "Expected at least one synthetic SDK session.")
    records = []

    def add(signal, event, category, *, severity=None, count=1, payload=None, typed=None):
        records.append({
            "signal": signal, "event_type": event, "category": category,
            "app_version": release, "severity_number": severity, "count": count,
            "payload": payload or {}, "typed": typed or {},
        })

    add("logs", "action", "usage_aggregate", severity=9, count=len(sessions),
        payload={"properties": {"id": "search.submit", "result": "success"}})
    add("logs", "error", "diagnostics", severity=17, count=len(sessions),
        payload={"properties": {"code": "import.failed", "message": "[redacted]"}})
    for level, severity in SEVERITIES.items():
        add("logs", "diagnostic" if level in {"info", "warn"} else "error", "diagnostics",
            severity=severity, count=len(sessions), payload={"properties": {
                "code": "import.failed", "component": "documents", "operation": "import",
                "recoverability": "recoverable", "severity": level,
            }})
    for amount in (3, -1):
        add("metrics", "metric.increment", "usage_aggregate", count=len(sessions),
            payload={"metric": {
                "name": "documents.imported", "amount": amount,
                "aggregation_temporality": "delta", "is_monotonic": False,
            }}, typed={
                "metric_name": "documents.imported", "metric_amount": amount,
                "metric_aggregation_temporality": "delta", "metric_is_monotonic": False,
            })

    def identity(session, name):
        return session[name] if isinstance(session, dict) else getattr(session, name)

    for session in sessions:
        linkage = {name: identity(session, name) for name in ("session_id", "workflow_id")}
        for event, properties in (
            ("workflow.start", {"name": "document.import"}),
            ("workflow.step", {"step": "files_selected"}),
            ("workflow.end", {"outcome": "complete"}),
        ):
            add("logs", event, "usage_session", severity=9,
                payload={**linkage, "properties": properties})
        span = {
            "name": "document.ocr", "trace_id": identity(session, "trace_id"),
            "span_id": identity(session, "span_id"), "kind": 1,
        }
        add("traces", "span", "performance", payload={"span": span}, typed={
            "span_name": span["name"], "span_trace_id": span["trace_id"],
            "span_id": span["span_id"], "span_kind": span["kind"], "span_duration_nano": 12_500_000,
        })

    return {
        "app_id": app_id, "platform": platform, "sdk_version": sdk_version,
        "records": records, "forbidden_strings": tuple(forbidden_strings),
        "export_filter": {"release": release, "category": "diagnostics"},
    }


def verify_downloads(cache, expectation, *, analysis_command=None, python=None, exports_dir=None):
    """Verify one committed cache and optionally all three CLI export formats.

    analysis_command is an argv prefix for telemetryctl or telemetry-analysis.
    python is a host executable with DuckDB installed. It can also be selected
    by TELEMETRY_DUCKDB_PYTHON. Pass a per-app exports_dir to retain the six
    verified artifacts. The returned receipt contains counts only.
    """
    require(exports_dir is None or analysis_command, "Retained exports require a local export command.")
    python = python or os.environ.get("TELEMETRY_DUCKDB_PYTHON") or sys.executable
    python = str(Path(shutil.which(python) or python).absolute())
    arguments = {
        "cache": str(Path(cache).resolve()), "expectation": expectation,
        "analysis_command": [os.fspath(arg) for arg in analysis_command] if analysis_command else [],
        "python": python,
        "exports_dir": str(Path(exports_dir).resolve()) if exports_dir is not None else None,
    }
    try:
        completed = subprocess.run(
            [python, "-I", str(Path(__file__).resolve()), "--worker"],
            input=json.dumps(arguments), text=True, capture_output=True, timeout=120,
        )
    except (OSError, subprocess.TimeoutExpired):
        raise VerificationError("DuckDB archive verification worker could not finish.") from None
    if completed.returncode != 0:
        details = completed.stderr.strip()
        if re.fullmatch(r"verification failed: [A-Za-z0-9 .()/-]{1,200}", details):
            raise VerificationError(details)
        raise VerificationError("DuckDB archive verification worker failed.")
    try:
        receipt = json.loads(completed.stdout)
    except ValueError:
        raise VerificationError("Archive verification receipt was invalid.") from None
    require(isinstance(receipt, dict), "Archive verification receipt was invalid.")
    return receipt


def read_manifest(cache, app):
    with (cache / "manifest.json").open("rb") as source:
        encoded = source.read(MANIFEST_LIMIT + 1)
    require(len(encoded) <= MANIFEST_LIMIT, "Fixture cache manifest exceeds its limit.")
    manifest = json.loads(encoded)
    files = manifest["files"]
    require(manifest["app_id"] == app, "Cache manifest has the wrong tenant.")
    require(0 < len(files) <= FILE_LIMIT, "Cache manifest has an unexpected file count.")
    shards = {}
    last_id = total_bytes = 0
    for item in files:
        archive_id, name = item["id"], item["name"]
        require(
            type(archive_id) is int and last_id < archive_id and ARCHIVE_NAME.fullmatch(name)
            and name == f"archive-{archive_id:020}.parquet",
            "Cache manifest has an invalid or repeated archive name.",
        )
        require(item["app_id"] == app and item["signal"] in SIGNALS,
                "Cache manifest contains an out-of-scope archive.")
        require(type(item["row_count"]) is int and item["row_count"] > 0,
                "Cache manifest contains an invalid archive row count.")
        path = cache / name
        info = path.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_size == item["byte_size"] > 0,
                "Downloaded archive is missing or disagrees with its manifest size.")
        total_bytes += info.st_size
        last_id = archive_id
        shards[str(path)] = item
    require(total_bytes <= ARCHIVE_BYTES_LIMIT, "Fixture archives exceed their size limit.")
    require(manifest["through_id"] == last_id, "Cache manifest does not describe a complete snapshot.")
    return shards


def rows_for(database, sql, parameters):
    cursor = database.execute(sql, parameters)
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def matches(source, expected):
    return all(
        key in source and (
            isinstance(source[key], dict) and matches(source[key], value)
            if isinstance(value, dict) else source[key] == value
        )
        for key, value in expected.items()
    )


def contains_forbidden(value, markers):
    if isinstance(value, str):
        return any(marker in value for marker in markers)
    if isinstance(value, dict):
        return any(contains_forbidden(key, markers) or contains_forbidden(item, markers)
                   for key, item in value.items())
    if isinstance(value, (tuple, list)):
        return any(contains_forbidden(item, markers) for item in value)
    return False


def random_uuid(value):
    if not isinstance(value, str):
        return False
    try:
        parsed = uuid.UUID(value)
        return parsed.version == 4 and str(parsed) == value
    except ValueError:
        return False


def check_rows(rows, shards, expectation):
    records = expectation["records"]
    expected = Counter()
    for spec in records:
        require(type(spec["count"]) is int and spec["count"] > 0,
                "Expected record count is invalid.")
        expected[spec["signal"]] += spec["count"]
    require(Counter(row["signal"] for row in rows) == expected,
            "Downloaded rows disagree with expected signal counts.")
    require(Counter(row["filename"] for row in rows) == Counter(
        {name: item["row_count"] for name, item in shards.items()}
    ), "Downloaded rows disagree with per-file manifest counts.")

    markers = tuple(marker for marker in expectation.get("forbidden_strings", ()) if marker)
    event_ids = set()
    sequences = set()
    normalized = []
    severity_counts = Counter()
    for row in rows:
        app = expectation["app_id"]
        signal = row["signal"]
        require(row["app_id"] == app and shards[row["filename"]]["signal"] == signal,
                "Downloaded rows contain another tenant or an archive signal mismatch.")
        require(row["platform"] == expectation["platform"]
                and row["sdk_version"] == expectation["sdk_version"]
                and row["schema_version"] == 1, "Archived SDK metadata did not match the fixture.")
        require(row["sequence"] > 0 and row["sequence"] not in sequences,
                "Archived sequence is invalid or repeated.")
        sequences.add(row["sequence"])

        payload = json.loads(row["payload_json"])
        require(isinstance(payload, dict), "Archived normalized payload is invalid.")
        require(not contains_forbidden(payload, markers)
                and not contains_forbidden({
                    key: value for key, value in row.items() if key != "filename"
                }, markers), "Private fixture data appeared in the archive.")
        require(all(payload.get(key) == row[key] for key in EXPORT_FIELDS
                    if key not in {"signal", "received_at_unix_ms"}),
                "Typed archive columns disagree with the normalized payload.")
        require(row["received_at_unix_ms"] > 0 and row["occurred_at_unix_nano"] > 0,
                "Archived event timestamps are invalid.")
        if signal == "metrics":
            require(row["event_id"] is None and "event_id" not in payload,
                    "Unkeyed metrics contain an unexpected event identity.")
        else:
            require(random_uuid(row["event_id"]) and row["event_id"] == payload.get("event_id")
                    and row["event_id"] not in event_ids,
                    "Archive event identity is missing or reused.")
            event_ids.add(row["event_id"])
        if row["category"] == "usage_session":
            require(random_uuid(payload.get("session_id")) and random_uuid(payload.get("workflow_id")),
                    "Workflow linkage is missing or invalid.")
        else:
            require("session_id" not in payload and "workflow_id" not in payload,
                    "Session or workflow linkage escaped its consent category.")
        if row["category"] == "diagnostics":
            severity = row["severity_number"]
            properties = payload["properties"]
            label = properties.get("severity")
            require(signal == "logs" and severity in SEVERITIES.values(),
                    "Unexpected diagnostic severity was archived.")
            require(
                (label is None and severity == 17 and properties.get("message") == "[redacted]")
                or (SEVERITIES.get(label) == severity and "message" not in properties),
                "Diagnostic severity or redaction differs from the native fixture.",
            )
            severity_counts[str(severity)] += 1
        if signal == "traces":
            span = payload["span"]
            require(row["span_duration_nano"] ==
                    span["end_time_unix_nano"] - span["start_time_unix_nano"] >= 0,
                    "Typed span duration disagrees with the normalized trace.")
        normalized.append(payload)

    matched = set()
    base_fields = ("app_version", "signal", "category", "event_type", "severity_number")
    for number, spec in enumerate(records, start=1):
        candidates = [
            index for index, row in enumerate(rows)
            if all(row[field] == spec[field] for field in base_fields)
            and matches(normalized[index], spec.get("payload", {}))
            and matches(row, spec.get("typed", {}))
        ]
        require(len(candidates) == spec["count"] and matched.isdisjoint(candidates),
                f"Archived records did not match expectation {number}.")
        matched.update(candidates)
    require(len(matched) == len(rows), "Archive contains unchecked records.")
    return {
        "rows": len(rows), "files": len(shards), "signals": dict(expected),
        "diagnostic_severities": dict(severity_counts),
    }


def local_export(command, cache, app, first, last, format, python, *, filters=(), output=None):
    args = [*command, "export", "--cache", str(cache), "--app", app,
            "--from-ms", str(first), "--to-ms", str(last), "--format", format, *filters]
    if output is not None:
        args.extend(("--output", str(output)))
    try:
        process = subprocess.run(args, capture_output=True, timeout=35,
                                 env={**os.environ, "TELEMETRY_DUCKDB_PYTHON": python})
    except (OSError, subprocess.TimeoutExpired):
        raise VerificationError("Local export command could not finish.") from None
    require(process.returncode == 0, f"Local {format} export failed.")
    if output is not None:
        require(not process.stdout, "File export unexpectedly wrote output to stdout.")
        return None
    return process.stdout.decode("utf-8")


def export_counter(rows):
    for row in rows:
        require(tuple(row.keys()) == EXPORT_FIELDS, "Local export metadata columns changed.")
    return Counter(tuple(row[field] for field in EXPORT_FIELDS) for row in rows)


def parse_csv(text):
    reader = csv.DictReader(io.StringIO(text))
    require(tuple(reader.fieldnames or ()) == EXPORT_FIELDS, "Local CSV header changed.")
    rows = []
    for row in reader:
        require(None not in row and None not in row.values(), "Local CSV row shape is invalid.")
        rows.append({
            key: (int(value) if key in INTEGER_EXPORT_FIELDS else value) if value else None
            for key, value in row.items()
        })
    return rows


def inspect_exports(database, cache, rows, expectation, command, python, exports_dir):
    app = expectation["app_id"]
    markers = tuple(marker for marker in expectation.get("forbidden_strings", ()) if marker)
    first = min(row["received_at_unix_ms"] for row in rows)
    last = max(row["received_at_unix_ms"] for row in rows) + 1
    metadata = [{field: row[field] for field in EXPORT_FIELDS} for row in rows]
    selected = expectation["export_filter"]
    release, category = selected["release"], selected["category"]
    filtered = [row for row in metadata if row["app_version"] == release and row["category"] == category]
    require(0 < len(filtered) < len(rows), "Export filter does not distinguish fixture records.")

    counts = {}
    staged = []
    destination = Path(exports_dir) if exports_dir is not None else None
    if destination is not None:
        destination.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="telemetry-export-check-", dir=destination) as directory:
        for scope, filters, expected in (
            ("all", (), metadata), ("filtered", ("--release", release, "--category", category), filtered),
        ):
            scoped_counts = {}
            reference = export_counter(expected)
            for format in ("csv", "jsonl", "parquet"):
                stage = Path(directory) / f"{scope}.{format}"
                output = stage if format == "parquet" else None
                text = local_export(command, cache, app, first, last, format, python,
                                    filters=filters, output=output)
                if output is not None:
                    parsed = rows_for(database, "SELECT * FROM read_parquet(?) LIMIT 2001", [str(output)])
                elif format == "csv":
                    parsed = parse_csv(text)
                else:
                    parsed = [json.loads(line) for line in text.splitlines()]
                require(not contains_forbidden(parsed, markers), "Private fixture data appeared in an export.")
                require(export_counter(parsed) == reference, f"Local {format} export rows differ from the archive.")
                scoped_counts[format] = len(parsed)
                if destination is not None:
                    if text is not None:
                        with stage.open("xb") as stream:
                            stream.write(text.encode("utf-8"))
                    staged.append(stage)
            counts[scope] = scoped_counts

        absent_release = "not-a-fixture-release"
        require(all(row["app_version"] != absent_release for row in rows),
                "Absent release probe unexpectedly exists in the fixture.")
        for start, until, filters in (
            (first, last, ("--release", absent_release)), (last, last + 1, ()),
        ):
            text = local_export(command, cache, app, start, until, "jsonl", python, filters=filters)
            require(not text, "An empty release or received-time selection exported records.")
        if destination is not None:
            require(not any((destination / path.name).exists() for path in staged),
                    "A retained export already exists.")
            for path in staged:
                path.chmod(0o600)
                os.link(path, destination / path.name)
    return counts


def worker(arguments):
    import duckdb

    cache = Path(arguments["cache"])
    expectation = arguments["expectation"]
    expected_rows = sum(spec["count"] for spec in expectation["records"])
    require(0 < expected_rows <= ROW_LIMIT, "Fixture row count exceeds the verification limit.")
    shards = read_manifest(cache, expectation["app_id"])
    config = {
        "threads": "1", "memory_limit": "64MB", "max_temp_directory_size": "0B",
        "autoinstall_known_extensions": "false", "autoload_known_extensions": "false",
    }
    with duckdb.connect(config=config) as database:
        rows = rows_for(
            database,
            "SELECT * EXCLUDE (received_at_unix_ms), "
            "epoch_ms(received_at_unix_ms) AS received_at_unix_ms "
            "FROM read_parquet(?, union_by_name = true, filename = true) LIMIT ?",
            [list(shards), expected_rows + 1],
        )
        require(len(rows) == expected_rows, "Physical archive row count differs from the fixture.")
        receipt = check_rows(rows, shards, expectation)
        if arguments["analysis_command"]:
            receipt["exports"] = inspect_exports(
                database, cache, rows, expectation, arguments["analysis_command"], arguments["python"],
                arguments["exports_dir"],
            )
        return receipt


if __name__ == "__main__":
    if sys.argv[1:] != ["--worker"]:
        raise SystemExit("Import verify_downloads from the Docker regression driver.")
    try:
        result = worker(json.load(sys.stdin))
    except VerificationError as error:
        print(f"verification failed: {error}", file=sys.stderr)
        raise SystemExit(1) from None
    except Exception as error:
        print(f"verification failed: Archive worker failed in {type(error).__name__}.", file=sys.stderr)
        raise SystemExit(1) from None
    print(json.dumps(result, sort_keys=True))
