# Docker production pilot

Use the [Compose service](../../deployment/docker/compose.yaml) on a Linux host with Docker Compose and an existing HTTPS reverse proxy. The service listens on host loopback at port 4318. Its SQLite journal and Parquet archive share the private `telemetrics_state` volume. Use a dedicated test app and synthetic data for the first deployment check.

Run the host-side commands from a privileged operator shell. Compose reads
`/etc/telemetrics/server.env` as that operator. The server process inside
the container runs as UID and GID 65532 and reads only its mounted config.

## Load the reviewed release

On the build host, run [build-docker-release.sh](../../scripts/build-docker-release.sh) with the reviewed commit and a new output directory. Transfer the resulting release directory to the deployment host.

```sh
release_dir=/path/to/release
cd "$release_dir"
sha256sum -c SHA256SUMS
docker load -i telemetry-image.tar.gz
export TELEMETRY_IMAGE="$(cat image-tag.txt)"
test "$(docker image inspect --format '{{.Id}}' "$TELEMETRY_IMAGE")" = "$(cat image-id.txt)"
revision="$(cat source-revision.txt)"
tar -xzf telemetry-source.tar.gz
source_tree="$release_dir/telemetry-source"
```

Keep the image, source archive, and checksums for each deployed revision. Extract each release into its own directory.

## Rehearse locally

From the telemetry checkout, run the staging rehearsal against the release
bundle. It uses disposable Docker containers, loopback HTTPS, and synthetic
data. It verifies the source download, restarts ingestion, and restores the
journal and Parquet into fresh container storage.

```sh
python3 tests/docker_deployment_rehearsal.py "$release_dir" \
  --keep-directory "$PWD/target/local-production-stage"
```

Omit `--keep-directory` to clean up automatically. With it, read
`receipt.json` in the staging directory for the HTTPS URL, CA certificate,
private token-file paths, and the IDs of the two staging containers.

## Configure the app

Copy the [server environment example](../../deployment/docker/server.env.example) to `/etc/telemetrics/server.env` with mode 0600. Set the full revision, the matching HTTPS source URL, and disk limits for the target filesystem. Set an archive retention period if your policy calls for automatic deletion. See [retention and credentials](local-ingestion.md).

```sh
export TELEMETRY_ENV_FILE=/etc/telemetrics/server.env
export TELEMETRY_CONFIG_DIR=/etc/telemetrics/server-config
sudo install -d -m 0700 /etc/telemetrics
sudo install -d -m 0700 -o 65532 -g 65532 "$TELEMETRY_CONFIG_DIR"
sudo install -m 0600 "$source_tree/deployment/docker/server.env.example" "$TELEMETRY_ENV_FILE"
```

On a new deployment, generate two separate credentials. Perform this step in a private working directory. Retain the plaintext ingestion token in the client's secret store and the plaintext analysis token in the operator's secret store. The service receives the hash files.

```sh
umask 077
docker run --rm --network none "$TELEMETRY_IMAGE" generate-ingestion-token > ingestion.credentials
docker run --rm --network none "$TELEMETRY_IMAGE" generate-analysis-token > analysis.credentials
sed -n 's/^hash=//p' ingestion.credentials > ingestion.hash
sed -n 's/^hash=//p' analysis.credentials > analysis.hash
sudo install -m 0400 -o 65532 -g 65532 ingestion.hash analysis.hash "$TELEMETRY_CONFIG_DIR/"
sudo install -m 0400 -o 65532 -g 65532 vocabulary.json "$TELEMETRY_CONFIG_DIR/vocabulary.json"
```

For the synthetic `example.app` fixture, use the vocabulary from the [local ingestion guide](local-ingestion.md). For a real pilot app, use its app identity and allowed versions, platforms, and event labels. Keep administrator access disabled on the public proxy.

## Activate HTTPS and verify

Place the unmodified source archive in the dedicated public directory under its full revision. Include [telemetrics.locations.conf](../../deployment/nginx/telemetrics.locations.conf) inside the existing Nginx TLS server block for the telemetry hostname. The include supplies the root location for that dedicated vhost. Check the proxy config with `nginx -t` before reloading it.

```sh
sudo install -d -m 0755 "/srv/telemetrics/public/corresponding-source/$revision"
sudo install -m 0644 "$release_dir/telemetry-source.tar.gz" \
  "/srv/telemetrics/public/corresponding-source/$revision/telemetry-source.tar.gz"
compose="$source_tree/deployment/docker/compose.yaml"
docker compose -f "$compose" config --quiet
docker compose -f "$compose" up -d --wait server
```

From a client network, check the exact revision and source link returned through the proxy. Use the same HTTPS source URL in the server configuration.

```sh
endpoint=https://telemetry.example.com
source_url="$endpoint/corresponding-source/$revision/telemetry-source.tar.gz"
curl --fail --silent --show-error --dump-header - --output /dev/null "$endpoint/health/ready"
curl --fail --silent --show-error "$source_url" | cmp "$release_dir/telemetry-source.tar.gz" -
```

Confirm the readiness response contains `X-Telemetry-Source-Revision` matching the release and a `Link` header for the verified archive. Check `/admin` and `/admin/login` both return HTTP 404. Send one synthetic OTLP log, metric, and trace using [the example fixture](../../tests/fixtures/otlp-sdk-v1.json) with the test app's token. POST each JSON object to the corresponding path in the fixture. Verify HTTP 200 and zero rejected records in every OTLP response. Record an authorized download of the resulting archive through `telemetryctl sync` using the analysis token. Confirm the ingestion token cannot read the manifest.

### Enable separate ports

The pilot above uses one endpoint. To separate the endpoints, add these
settings to `$TELEMETRY_ENV_FILE` before starting or recreating the Compose
service.

```dotenv
TELEMETRY_ANALYSIS_BIND=127.0.0.1:4319
TELEMETRY_ADMIN_BIND=127.0.0.1:4320
```

Compose forwards both settings from the environment file and fixes the
ingestion address at `127.0.0.1:4318`. Keep the public Nginx include for SDK
uploads. Point a separate analysis HTTPS endpoint at port 4319 and use
that endpoint with `telemetryctl sync`. When browser admin or the admin
REST API is enabled, point its restricted HTTPS hostname at port 4320.
Repeat the ingestion and download checks through their respective endpoints.
[Separate listener ports](deployment.md#separate-listener-ports)

## Back up and drill recovery

On the deployment host, with real ingestion still disabled for the pilot, stop the test service to make a consistent volume copy. Use a private backup directory. Protect the credential files separately and keep the service configuration and checksum with the relevant release.

```sh
(
  set -eu
  umask 077
  docker compose -f "$compose" stop server
  docker run --rm --network none --user 0:0 --entrypoint tar \
    --mount type=volume,source=telemetrics_state,target=/state,readonly \
    "$TELEMETRY_IMAGE" -C /state -cpf - . > telemetry-state.tar
  sha256sum telemetry-state.tar > telemetry-state.tar.sha256
)
docker compose -f "$compose" start server
```

Check the backup checksum and extract it into a new isolated volume. The backup includes the journal, its sidecars if present, and the archive. Keep the same in-container data path on restore.
Use a private drill environment file with notification delivery disabled so
the restored outbox cannot resend alerts. The drill uses a single loopback
address on port 14318 and removes secondary listener settings from its
environment copy.

```sh
recovery_volume="telemetrics_restore_$(date -u +%Y%m%dT%H%M%SZ)"
(
  set -eu
  recovery_env="$(mktemp)"
  trap 'rm -f -- "$recovery_env"' EXIT
  sed -E \
    -e '/^[[:space:]]*(export[[:space:]]+)?TELEMETRY_NTFY_/d' \
    -e '/^[[:space:]]*(export[[:space:]]+)?TELEMETRY_(ANALYSIS|ADMIN)_BIND[[:space:]]*=/d' \
    "$TELEMETRY_ENV_FILE" > "$recovery_env"
  sha256sum -c telemetry-state.tar.sha256
  docker volume create "$recovery_volume"
  docker run --rm -i --network none --user 0:0 --entrypoint sh \
    --mount "type=volume,source=$recovery_volume,target=/restore" \
    "$TELEMETRY_IMAGE" -ec 'test -z "$(ls -A /restore)"; exec tar -C /restore --same-owner -xpf -' < telemetry-state.tar
  docker run --rm -d --name "$recovery_volume" --network host --read-only \
    --cap-drop ALL --security-opt no-new-privileges:true --memory 512m --pids-limit 64 \
    --env-file "$recovery_env" \
    --env TELEMETRY_BIND=127.0.0.1:14318 \
    --mount "type=volume,source=$recovery_volume,target=/var/lib/telemetry" \
    --mount "type=bind,source=$TELEMETRY_CONFIG_DIR,target=/run/telemetry-config,readonly" \
    "$TELEMETRY_IMAGE"
)
```

Check readiness on `http://127.0.0.1:14318/health/ready`. Use a fresh cache, the test analysis credential, and `telemetryctl sync --allow-insecure-loopback` to verify the restored Parquet files. Follow the [restore integrity checks](deployment.md#backup-and-restore). Stop the drill container after verifying it. The original service and volume remain available for the pilot.

After the drill, route the first real app to the HTTPS endpoint. Watch readiness, 429/503 responses, and state volume usage. Take a consistent backup before upgrading. Keep previous images and source archives until your rollback window closes.
