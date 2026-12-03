#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

telemetry_duckdb_python="${TELEMETRY_DUCKDB_PYTHON:-$(command -v python3)}"
if ! "$telemetry_duckdb_python" -I -c 'import duckdb' >/dev/null 2>&1; then
  printf '%s\n' 'The conformance check requires Python with DuckDB. Set TELEMETRY_DUCKDB_PYTHON to its absolute executable path.' >&2
  exit 1
fi
export TELEMETRY_DUCKDB_PYTHON="$telemetry_duckdb_python"
export PYTHONDONTWRITEBYTECODE=1

cargo build --locked -p telemetry-ffi -p telemetry-server -p telemetryctl -p telemetry-analysis -p telemetry-mcp
telemetry_target="$(cargo metadata --locked --format-version 1 --no-deps | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')"
case "$(uname -s)" in
  Linux) telemetry_library="$telemetry_target/debug/libtelemetry_ffi.so" ;;
  Darwin) telemetry_library="$telemetry_target/debug/libtelemetry_ffi.dylib" ;;
  *) printf '%s\n' 'Run tests/server_platform_conformance.py with your native FFI library and executable paths.' >&2; exit 1 ;;
esac
python3 tests/server_platform_conformance.py \
  --library "$telemetry_library" \
  --server "$telemetry_target/debug/telemetry-server" \
  --ctl "$telemetry_target/debug/telemetryctl" \
  --mcp "$telemetry_target/debug/telemetry-mcp"
