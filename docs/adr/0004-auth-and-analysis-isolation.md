# 0004 Authorization and analysis isolation

Bind a high-entropy ingestion token to one app. Keep only a token hash on
the server. Validate the resource app identity before any write, even if
the request carries several resources. Ingestion confers no read or
administrator access. Scoped analysis credentials authorize every app,
artifact and manifest access independently. Store administrative passwords
with Argon2id and use an expiring cookie session with CSRF protection.

Sync immutable Parquet and verify its checksum before updating the local
manifest. Use a pinned generation and remove retired files from the query
set. Local analysis is the default. Disable optional server-side queries
by default. A query worker must enforce time, memory, output and concurrency
limits, restrict input to authorized datasets, and disallow writes,
extensions, arbitrary file access and network access.
