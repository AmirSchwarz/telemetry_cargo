import csv
import io
import json
import sys

MAX_INPUT = 2 * 1024 * 1024
MAX_SUMMARY_ROWS = 200
MAX_EXPORT_ROWS = 5000
MAX_EXPORT_BYTES = 2 * 1024 * 1024
SIGNALS = ("logs", "metrics", "traces")
EXPORT_COLUMNS = (
    ("app_id", "VARCHAR", "app_id"),
    ("app_version", "VARCHAR", "app_version"),
    ("signal", "VARCHAR", "signal"),
    ("received_at_unix_ms", "BIGINT", "epoch_ms(received_at_unix_ms)"),
    ("occurred_at_unix_nano", "UBIGINT", "occurred_at_unix_nano"),
    ("platform", "VARCHAR", "platform"),
    ("sdk_version", "VARCHAR", "sdk_version"),
    ("schema_version", "UINTEGER", "schema_version"),
    ("category", "VARCHAR", "category"),
    ("event_type", "VARCHAR", "event_type"),
    ("severity_number", "UTINYINT", "severity_number"),
)
EXPORT_FIELDS = tuple(name for name, _, _ in EXPORT_COLUMNS)
FILTER = """
    FROM read_parquet(?, union_by_name = true)
    WHERE app_id = ? AND signal IN ('logs', 'metrics', 'traces')
      AND epoch_ms(received_at_unix_ms) >= ?
      AND epoch_ms(received_at_unix_ms) < ?
"""

try:
    import duckdb
except ImportError:
    sys.exit(12)


def selection(request):
    row_filter = FILTER
    parameters = [request["paths"], request["app"], request["from_ms"], request["to_ms"]]
    if request["release_filter"] is not None:
        row_filter += " AND app_version = ?"
        parameters.append(request["release_filter"])
    if request["category_filter"] is not None:
        row_filter += " AND category = ?"
        parameters.append(request["category_filter"])
    return row_filter, parameters


def summary(database, row_filter, parameters, versions):
    sql = """
        SELECT app_version, signal, count(*),
               count(*) FILTER (WHERE signal = 'logs' AND severity_number >= 17)
    """ + row_filter
    if versions is not None:
        sql += " AND app_version IN (?, ?)"
        parameters.extend(versions)
    sql += " GROUP BY app_version, signal ORDER BY app_version NULLS FIRST, signal LIMIT 201"
    groups = database.execute(sql, parameters).fetchall()
    if len(groups) > MAX_SUMMARY_ROWS:
        sys.exit(15)
    if versions is not None:
        present = {(version, signal): (rows, errors) for version, signal, rows, errors in groups}
        groups = [
            (version, signal, *present.get((version, signal), (0, 0)))
            for version in versions
            for signal in SIGNALS
        ]
    rows = [
        dict(app_version=version, signal=signal, records=count, diagnostic_errors=errors)
        for version, signal, count, errors in groups
    ]
    print(json.dumps(rows, separators=(",", ":"), ensure_ascii=False))


def csv_value(value):
    if isinstance(value, str) and (
        value.startswith(("\t", "\r", "\n")) or value.lstrip().startswith(("=", "+", "-", "@"))
    ):
        return "'" + value
    return value


def export(database, row_filter, parameters, output_format):
    if output_format not in ("csv", "jsonl"):
        sys.exit(13)
    columns = ", ".join(expression for _, _, expression in EXPORT_COLUMNS)
    sql = "SELECT " + columns + row_filter + " ORDER BY received_at_unix_ms, sequence LIMIT 5001"
    result = database.execute(sql, parameters)
    written = 0

    def write(line):
        nonlocal written
        encoded = line.encode("utf-8")
        written += len(encoded)
        if written > MAX_EXPORT_BYTES:
            sys.exit(16)
        sys.stdout.buffer.write(encoded)

    if output_format == "csv":
        line = io.StringIO(newline="")
        writer = csv.writer(line, lineterminator="\r\n")
        writer.writerow(EXPORT_FIELDS)
        write(line.getvalue())

    count = 0
    while batch := result.fetchmany(128):
        for row in batch:
            count += 1
            if count > MAX_EXPORT_ROWS:
                sys.exit(16)
            if output_format == "csv":
                line.seek(0)
                line.truncate(0)
                writer.writerow(csv_value(value) for value in row)
                write(line.getvalue())
            else:
                record = dict(zip(EXPORT_FIELDS, row))
                write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")


def parquet_export(database, row_filter, parameters, destination):
    has_files = bool(parameters[0])
    columns = ", ".join(
        f"CAST({expression if has_files else 'NULL'} AS {kind}) AS {name}"
        for name, kind, expression in EXPORT_COLUMNS
    )
    sql = "CREATE TEMP TABLE bounded_export AS SELECT " + columns
    if has_files:
        sql += row_filter + " ORDER BY received_at_unix_ms, sequence LIMIT 5001"
        database.execute(sql, parameters)
    else:
        database.execute(sql + " WHERE FALSE")

    bad_fields = " OR ".join(
        f"octet_length(encode({name})) > 128"
        for name, kind, _ in EXPORT_COLUMNS if kind == "VARCHAR"
    )
    rows, oversized = database.execute(
        "SELECT count(*), count(*) FILTER (WHERE " + bad_fields + ") FROM bounded_export"
    ).fetchone()
    if rows > MAX_EXPORT_ROWS or oversized:
        sys.exit(16)
    database.execute(
        "COPY bounded_export TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [destination]
    )
    shape = database.execute(
        "DESCRIBE SELECT * FROM read_parquet(?)", [destination]
    ).fetchall()
    if [(row[0], row[1]) for row in shape] != [
        (name, kind) for name, kind, _ in EXPORT_COLUMNS
    ]:
        sys.exit(13)
    if database.execute("SELECT count(*) FROM read_parquet(?)", [destination]).fetchone() != (rows,):
        sys.exit(13)


def performance(database, row_filter, parameters):
    shape = database.execute(
        "DESCRIBE SELECT * FROM read_parquet(?, union_by_name = true)", [parameters[0]]
    ).fetchall()
    typed = (
        "TRY_CAST(span_duration_nano AS UBIGINT)"
        if any(column[0] == "span_duration_nano" for column in shape)
        else "NULL::UBIGINT"
    )
    sql = f"""
        WITH candidates AS (
            SELECT {typed} AS typed_ns, payload_json
    """ + row_filter + """
            AND signal = 'traces' AND category = 'performance' AND event_type = 'span'
        ), bounds AS (
            SELECT typed_ns, CASE WHEN typed_ns IS NULL AND strlen(payload_json) <= 4096
                THEN json_extract_string(
                TRY_CAST(payload_json AS JSON),
                ['$.span.start_time_unix_nano', '$.span.end_time_unix_nano']
            ) END AS timestamps
            FROM candidates
        ), parsed AS (
            SELECT typed_ns,
                   CASE WHEN regexp_full_match(timestamps[1], '[0-9]{1,20}')
                       THEN TRY_CAST(timestamps[1] AS UBIGINT) END AS start_ns,
                   CASE WHEN regexp_full_match(timestamps[2], '[0-9]{1,20}')
                       THEN TRY_CAST(timestamps[2] AS UBIGINT) END AS end_ns
            FROM bounds
        ), samples AS (
            SELECT CAST(coalesce(
                typed_ns, CASE WHEN end_ns >= start_ns THEN end_ns - start_ns END
            ) AS DOUBLE) / 1000000.0 AS duration_ms
            FROM parsed
        )
        SELECT count(duration_ms), quantile_cont(duration_ms, 0.5),
               quantile_cont(duration_ms, 0.95), avg(duration_ms), max(duration_ms)
        FROM samples
    """
    count, p50, p95, mean, maximum = database.execute(sql, parameters).fetchone()
    print(json.dumps(dict(
        span_samples=count, p50_ms=p50, p95_ms=p95, mean_ms=mean, max_ms=maximum
    ), separators=(",", ":"), allow_nan=False))


def workflow(database, row_filter, parameters):
    sql = """
        WITH events AS (
            SELECT event_type,
                   CASE WHEN event_type = 'workflow.end' AND strlen(payload_json) <= 4096
                       THEN json_extract_string(TRY_CAST(payload_json AS JSON), '$.properties.outcome')
                   END AS outcome
    """ + row_filter + """
            AND signal = 'logs' AND category = 'usage_session'
            AND event_type IN ('workflow.start', 'workflow.step', 'workflow.end')
        )
        SELECT count(*) FILTER (WHERE event_type = 'workflow.start'),
               count(*) FILTER (WHERE event_type = 'workflow.step'),
               count(*) FILTER (WHERE event_type = 'workflow.end'),
               count(*) FILTER (WHERE outcome = 'complete'),
               count(*) FILTER (WHERE outcome = 'cancelled'),
               count(*) FILTER (WHERE outcome = 'failed'),
               count(*) FILTER (WHERE outcome = 'timeout')
        FROM events
    """
    starts, steps, ends, complete, cancelled, failed, timeout = database.execute(sql, parameters).fetchone()
    print(json.dumps(dict(
        observed_starts=starts, observed_steps=steps, observed_ends=ends,
        end_outcomes=dict(complete=complete, cancelled=cancelled, failed=failed, timeout=timeout),
    ), separators=(",", ":")))


try:
    raw = sys.stdin.buffer.read(MAX_INPUT + 1)
    if len(raw) > MAX_INPUT:
        sys.exit(13)
    request = json.loads(raw)
    paths = request["paths"]
    destination = request["parquet_destination"]
    with duckdb.connect(
        config={
            "threads": "1",
            "memory_limit": "128MiB",
            "max_temp_directory_size": "0B",
            "autoinstall_known_extensions": "false",
            "autoload_known_extensions": "false",
        }
    ) as database:
        allowed_paths = paths if destination is None else paths + [destination]
        database.execute("SET allowed_paths = ?", [allowed_paths])
        database.execute("SET enable_external_access = false")
        database.execute("SET lock_configuration = true")
        row_filter, parameters = selection(request)
        output_format = request["export"]
        if destination is not None:
            parquet_export(database, row_filter, parameters, destination)
        elif output_format is not None:
            export(database, row_filter, parameters, output_format)
        elif request["performance"]:
            performance(database, row_filter, parameters)
        elif request["workflow"]:
            workflow(database, row_filter, parameters)
        else:
            summary(database, row_filter, parameters, request["versions"])
except Exception:
    sys.exit(13)
