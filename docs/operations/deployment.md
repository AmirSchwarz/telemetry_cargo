# Deployment and recovery

Build the server and CLI independently of the SDK.

```sh
cargo build --release --locked -p telemetry-server -p telemetryctl
```

Add `--features telemetry-server/protobuf` to enable OTLP/HTTP Protobuf.
Ingestion and credentials are described in [local ingestion](local-ingestion.md).
See [fleet capacity](fleet-capacity.md) for sizing and load validation.
Keep the listener on loopback and terminate TLS at a local reverse proxy.
Configure request and connection limits at the proxy, and forward the
Authorization header. Keep admin routes on a restricted HTTPS listener
where possible. Retain the source offer response headers.
Remote administration tools can use the opt-in [admin REST API](admin-api.md).

## Separate listener ports

Set either secondary bind variable to enable separate ports for ingestion,
analysis, and administration. The other secondary address uses its default.
All three addresses must use loopback and distinct, nonzero port numbers.

| Environment variable | Default address in split mode | Routes |
|---|---|---|
| `TELEMETRY_BIND` | `127.0.0.1:4318` | OTLP input at `/v1/logs`, `/v1/metrics`, and `/v1/traces`, plus `/health/ready` |
| `TELEMETRY_ANALYSIS_BIND` | `127.0.0.1:4319` | Analysis API at `/api/v1/*` and client settings at `/v1/config` |
| `TELEMETRY_ADMIN_BIND` | `127.0.0.1:4320` | Enabled browser admin and REST routes under `/admin` |

With both secondary variables unset, enabled routes share
`TELEMETRY_BIND`. The dedicated admin socket opens when browser admin or
the admin REST API is enabled. Each active listener provides the source
offer at `/` and liveness at `/health/live`. The `telemetry-server healthcheck`
command checks ingestion readiness at `TELEMETRY_BIND`.

In split mode, route the SDK's HTTPS endpoint to ingestion and the analyst
CLI's HTTPS endpoint to analysis. Use a separate, restricted HTTPS hostname
for admin, since browser session cookies are scoped by hostname. If the
endpoints share a hostname, clear the `Cookie` header before forwarding
ingestion and analysis traffic. Forward Authorization to the appropriate
upstream. The supplied public Nginx
include forwards to port 4318 and returns 404 for admin paths. Configure
separate TLS server blocks for the analysis and admin endpoints.
[Public Nginx include](../../deployment/nginx/telemetrics.locations.conf)

## systemd

The [unit](../../deployment/systemd/telemetry.service) uses the dedicated `telemetry` account,
a private state directory and a 512 MiB memory limit. Its
[environment file example](../../deployment/systemd/server.env.example) shows
the configuration needed before starting it. Install the binaries in
`/usr/local/bin`, and place the unit and environment file in the corresponding
system directories. Files needed by the service account must be readable by
that service. Use systemd credentials for secrets such as the optional ntfy
bearer token. Preserve the journal and archive volumes across updates.

Provision the dedicated account and the private state directory before
running the one-time administration bootstrap. On Linux systems using
shadow-utils, the corresponding setup commands are:

```sh
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin telemetry
sudo install -d -o telemetry -g telemetry -m 0700 /var/lib/telemetry
sudo -u telemetry env TELEMETRY_JOURNAL_PATH=/var/lib/telemetry/journal.sqlite   /usr/local/bin/telemetry-server bootstrap-admin
```

The bootstrap prints a generated password once. Store it privately. Set
`TELEMETRY_ENABLE_ADMIN=1` in the configuration to mount the admin routes.
Use the reverse proxy's HTTPS URL `/admin/login`. Session cookies are
Secure, HttpOnly and SameSite Strict. The error inbox supports
acknowledge, investigate, resolve and ignore actions.

## Docker

Build from the repository root using the
[multi-stage Dockerfile](../../deployment/docker/Dockerfile).

```sh
docker build -f deployment/docker/Dockerfile -t telemetry-server:local .
python3 tests/docker_server_conformance.py --image telemetry-server:local
```

The conformance test uses a disposable container and synthetic signals.
It checks readiness, nonroot operation, journal recovery after restart,
and archive download with the scoped CLI.

For a release image, run `scripts/build-docker-release.sh COMMIT NEW_DIRECTORY`.
It vendors the locked Cargo source, records the dependency notices, and
builds the image from the same source archive it ships. The bundle includes
the image, complete source, embedded Git revision, and SHA-256 checksums.
See the [production setup and restore guide](production.md) for installing
and testing the bundle.

Run with a persistent volume at `/var/lib/telemetry`, read-only mounts for
configuration and the credential files, a read-only root filesystem, and
memory/PID limits. The container runs as UID and GID 65532. The journal and
archive directories must be writable and private to that account. The
loopback-only listeners are intended for a local TLS proxy and Linux host
networking, or a proxy in the same container network namespace.
The supplied Compose service fixes ingestion at `127.0.0.1:4318` and
passes the secondary bind variables from its environment file.

## Backup and restore

Schedule a maintenance window, stop the service, and verify that it has
exited before copying its state. Keep every catalog-referenced file together
with the same database snapshot. Include the journal's SQLite sidecars if
they are present and preserve the archive directory as a whole, including
an in-progress seal's temporary data. Never copy a live SQLite database
using plain file copies. Use the SQLite backup interface when collecting a
live database snapshot. Coordinate filesystem snapshots or pause all
retirement cleanup until the catalog-referenced files have been copied.

Record a checksum for each copied file and protect the backup with the same
access controls as the original state. Keep configuration and credentials in
separately controlled backups. Retention for backups is an operator policy.

Restore into empty storage for a stopped service. Use the same absolute
archive path recorded in the backed-up journal. Restore owner and directory
mode before starting. Check the SQLite backup with `PRAGMA integrity_check`,
verify the copied files against their checksums, and validate readiness and
a representative catalog download. Use a fresh dedicated client cache after restoring the service. Never mix a catalog
from one snapshot with files from another.

## Upgrade and rollback

Read the release migration notes before changing binaries and take a
restorable snapshot first. On rollback, restore the matching pre-upgrade
data snapshot if the older binary cannot read the upgraded schema. A
rollback to an earlier snapshot can lose data accepted after its creation.

## Produce a bound binary and source pair

For a reviewed committed revision, `scripts/build-source-pair.sh REVISION NEW_DIRECTORY`
builds the release server from the exact Git archive it emits. The compiled
server rejects a corresponding-source revision different from the one
embedded at build time. Keep the resulting binary, source tarball, revision
file, and checksums together. Configure the HTTPS source URL to serve the
paired source archive.

Run `CARGO_NET_OFFLINE=true python3 scripts/release-notices.py --output NEW_DIRECTORY`
from the relevant build checkout to inventory declared licenses and copy
shipped notices from its resolved Cargo normal/build graph. Review the
contents with the release artifacts, including native and bundled
components. For a build that changes the default Cargo graph, pass matching
`--target`, `--features` and `--no-default-features` options. Qualify feature
names with their package, for example `--features telemetry-server/protobuf`.
