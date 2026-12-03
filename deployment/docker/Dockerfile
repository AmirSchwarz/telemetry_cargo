FROM rust:1.96-bookworm AS build
WORKDIR /src
COPY . ./
ARG TELEMETRY_BUILD_SOURCE_REVISION
RUN if [ -f vendor/cargo-config.toml ]; then \
      mkdir -p .cargo && cp vendor/cargo-config.toml .cargo/config.toml && \
      export CARGO_NET_OFFLINE=true; \
    fi && TELEMETRY_BUILD_SOURCE_REVISION="$TELEMETRY_BUILD_SOURCE_REVISION" \
      cargo build --release --locked -p telemetry-server -p telemetryctl

FROM debian:bookworm-slim
RUN install -d -m 0700 -o 65532 -g 65532 /var/lib/telemetry /var/lib/telemetry/archive
COPY --from=build /src/target/release/telemetry-server /usr/local/bin/telemetry-server
COPY --from=build /src/target/release/telemetryctl /usr/local/bin/telemetryctl
COPY LICENSE NOTICE /usr/share/doc/telemetry/
COPY LICENSES/ /usr/share/doc/telemetry/
ENV TELEMETRY_JOURNAL_PATH=/var/lib/telemetry/journal.sqlite \
    TELEMETRY_ARCHIVE_DIRECTORY=/var/lib/telemetry/archive
VOLUME ["/var/lib/telemetry"]
USER 65532:65532
HEALTHCHECK --interval=30s --timeout=4s CMD ["telemetry-server", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/telemetry-server"]
