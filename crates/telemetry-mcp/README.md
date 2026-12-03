# Local telemetry MCP

Build the MCP server and analysis executable together so they are installed as
siblings. Create a verified cache with `telemetryctl sync` before using the tools.

```sh
cargo build --locked -p telemetry-mcp -p telemetry-analysis
```

Configure the client to launch the executable with a fixed application and
absolute cache directory:

```json
{
  "command": "/absolute/path/to/telemetry-mcp",
  "args": ["--app", "example.app", "--cache", "/absolute/path/to/cache"]
}
```

If needed, supply `TELEMETRY_DUCKDB_PYTHON` as a trusted local configuration
setting pointing to the Python executable with DuckDB installed.

| Tool | Result |
| --- | --- |
| `telemetry_summary` | Record and diagnostic counts by release and signal |
| `telemetry_compare` | Counts by signal for two named releases |
| `telemetry_list_releases` | Distinct release labels observed in the cache |
| `telemetry_query` | Counts filtered by an exact release and signal |
| `telemetry_error_counts` | Observed log and diagnostic error counts by release |
| `telemetry_performance_summary` | Sample count, p50, p95, mean, and maximum duration for observed spans |
| `telemetry_list_apps` | Application configured for this process |
| `telemetry_workflow_summary` | Counts of observed workflow start, step, and end events, plus explicit end outcomes |
| `telemetry_schema` | Canonical built-in event registry and schema version |

The optional time range uses received Unix milliseconds with an inclusive
start and exclusive end. Performance duration statistics are in milliseconds.
When no trace spans match, the sample count is zero and duration statistics
are null. Workflow outcomes count recorded end events with the four built-in
outcome values. Workflow totals describe events observed in the selected
range and release. The tools accept neither SQL nor paths, and they
read from the cache without a server credential.


For opt-in remote tools, append `--endpoint HTTPS_URL --token-file ABS_FILE`
to the process arguments. Both options are required. The token must have
analysis scope for the configured application. Keep the token file private.
The MCP client can then call `telemetry_sync` to update the configured
local cache, or `telemetry_list_errors` to read one page of error groups.
Use the returned `next_after` value as the next page's optional `after`
argument. The configured app, endpoint, cache and credential file stay fixed
for the lifetime of the process.

The remote tools use a sibling `telemetryctl` binary. Sync allows 60
seconds per tool call. Error listing allows 15 seconds. The archive lease
expires independently if a sync is interrupted. Build the client with
`cargo build --locked -p telemetryctl` and install it beside the MCP
and analysis binaries. For synthetic local testing, add
`--allow-insecure-loopback` with a literal loopback HTTP address.

The stdio server accepts MCP 2026-07-28 discover and a legacy
`initialize` handshake. It processes one request at a time. Analysis calls
have a 60-second subprocess limit. Closing stdin ends the process after the
current call returns. The server does not advertise prompts, resources, tasks,
or network transports.
