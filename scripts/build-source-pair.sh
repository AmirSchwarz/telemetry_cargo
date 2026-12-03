#!/usr/bin/env bash
# Build the server from the exact committed source placed alongside it.
set -euo pipefail

if [[ $# != 2 ]]; then
    printf '%s\n' 'Usage: scripts/build-source-pair.sh GIT_REVISION NEW_OUTPUT_DIRECTORY' >&2
    exit 2
fi
root="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
revision="$(git -C "$root" rev-parse --verify --end-of-options "$1^{commit}")"
git -C "$root" cat-file -e "$revision:crates/telemetry-server/Cargo.toml"
git -C "$root" cat-file -e "$revision:crates/telemetry-server/build.rs"

output="$2"
if [[ -e "$output" || -L "$output" ]]; then
    printf '%s\n' 'Output directory already exists' >&2
    exit 2
fi

stage="$(mktemp -d)"
trap 'rm -rf -- "$stage"' EXIT
git -C "$root" archive --format=tar --prefix=telemetry-source/ "$revision" |
    gzip -n > "$stage/source.tar.gz"
tar -xzf "$stage/source.tar.gz" -C "$stage"
(
    cd -- "$stage/telemetry-source"
    TELEMETRY_BUILD_SOURCE_REVISION="$revision" CARGO_TARGET_DIR="$stage/target" \
        cargo build --locked --release -p telemetry-server
)
binary=telemetry-server
if [[ -f "$stage/target/release/telemetry-server.exe" ]]; then
    binary=telemetry-server.exe
fi
mkdir -- "$output"
cp -- "$stage/source.tar.gz" "$output/telemetry-source.tar.gz"
cp -- "$stage/target/release/$binary" "$output/$binary"
printf '%s\n' "$revision" > "$output/source-revision.txt"
(
    cd -- "$output"
    sha256sum -- "$binary" telemetry-source.tar.gz source-revision.txt > SHA256SUMS
)
