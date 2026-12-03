# Telemetry CLI

Run `telemetryctl sync` with an HTTPS archive endpoint and a token file
containing a read-only analysis token.

```sh
cargo run -p telemetryctl -- sync \
  --app example.app \
  --endpoint https://telemetry.example.com \
  --cache ./example-telemetry \
  --token-file ./analysis-token
```

For local testing, add `--allow-insecure-loopback` and use a literal
loopback address. The CLI connects directly and rejects redirects.
Use a dedicated cache directory for each endpoint and application. On Unix,
the CLI creates private cache directories and files. An existing cache
directory and lock file must have no group or world permissions; the final
directory path must be a real directory. On Windows, use a cache directory
with access limited to your account.

Every sync acquires a 15-minute archive read lease when the server supports
leases. The lease pins the active set even if retention runs during the
download. The CLI scans the snapshot from the beginning, checks each local
Parquet file's length and BLAKE3 checksum, and stages missing or damaged
files. After downloads verify and the server confirms the snapshot, the
CLI atomically publishes `manifest.json` and releases the lease. An expired
lease or revision conflict preserves the previous manifest. Run sync again
to fetch the latest active set.

Read only the manifest's `files` array to select the query set. Retired files
are excluded from the new manifest and may remain on disk. Already verified
files from an interrupted sync can be reused when they match the next
snapshot. Under the append-only manifest API used by older servers, the CLI
still rescans metadata and reuses verified files.

After any server database restore, use a fresh cache directory. A restored
database can reuse archive IDs even if its high-water ID has caught up with
the old snapshot.


Install `telemetry-analysis` and `telemetry-mcp` alongside `telemetryctl`
to use the local commands. For example:

```sh
telemetryctl export --app example.app --cache ./example-telemetry \
  --from-ms 1767225600000 --to-ms 1769904000000 --format csv
telemetryctl compare --app example.app --cache ./example-telemetry \
  --baseline 1.0 --release 2.0
telemetryctl mcp --app example.app --cache ./example-telemetry
```
