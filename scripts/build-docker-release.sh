#!/usr/bin/env bash
# Build the release image from the same complete source archive it ships with.
set -euo pipefail

if [[ $# != 2 ]]; then
    printf '%s\n' 'Usage: scripts/build-docker-release.sh GIT_REVISION NEW_OUTPUT_DIRECTORY' >&2
    exit 2
fi

git_root="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
revision="$(git -C "$git_root" rev-parse --verify --end-of-options "$1^{commit}")"
output="$2"
if [[ -e "$output" || -L "$output" ]]; then
    printf '%s\n' 'Output directory already exists' >&2
    exit 2
fi
platform="${TELEMETRY_RELEASE_PLATFORM:-linux/amd64}"
case "$platform" in
    linux/amd64|linux/arm64) ;;
    *) printf '%s\n' 'Set TELEMETRY_RELEASE_PLATFORM to linux/amd64 or linux/arm64' >&2; exit 2 ;;
esac
image="telemetry-server:$revision-${platform#linux/}"
stage="$(mktemp -d)"
trap 'rm -rf -- "$stage"' EXIT

git -C "$git_root" archive --format=tar --prefix=telemetry-source/ "$revision" |
    tar -xf - -C "$stage"
source_dir="$stage/telemetry-source"
if [[ ! -f "$source_dir/deployment/docker/Dockerfile" ||
      ! -f "$source_dir/scripts/release-notices.py" ||
      -e "$source_dir/.cargo" || -L "$source_dir/.cargo" ||
      -e "$source_dir/vendor" || -L "$source_dir/vendor" ]]; then
    printf '%s\n' 'Use a reviewed release revision with the Dockerfile and no existing Cargo vendor configuration' >&2
    exit 2
fi
(
    cd -- "$source_dir"
    mkdir -p .cargo LICENSES/release
    cargo vendor --locked --versioned-dirs vendor > .cargo/config.toml
    cp -- .cargo/config.toml vendor/cargo-config.toml
    for rust_target in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu; do
        mkdir "LICENSES/release/$rust_target"
        for package in telemetry-server telemetryctl; do
            CARGO_NET_OFFLINE=true python3 scripts/release-notices.py \
                --package "$package" --target "$rust_target" \
                --output "LICENSES/release/$rust_target/$package"
        done
    done
)
mtime="$(git -C "$git_root" show -s --format=%ct "$revision")"
tar --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$mtime" \
    -cf - -C "$stage" telemetry-source | gzip -n > "$stage/telemetry-source.tar.gz"

# Build from a fresh extraction of the distributed archive.
mkdir -- "$stage/build-context"
tar -xzf "$stage/telemetry-source.tar.gz" -C "$stage/build-context"
docker build --progress plain --platform "$platform" --network none \
    --build-arg "TELEMETRY_BUILD_SOURCE_REVISION=$revision" \
    --file "$stage/build-context/telemetry-source/deployment/docker/Dockerfile" \
    --tag "$image" "$stage/build-context/telemetry-source"
docker image save "$image" | gzip -n > "$stage/telemetry-image.tar.gz"

mkdir -- "$output"
cp -- "$stage/telemetry-source.tar.gz" "$stage/telemetry-image.tar.gz" "$output/"
printf '%s\n' "$revision" > "$output/source-revision.txt"
printf '%s\n' "$image" > "$output/image-tag.txt"
docker image inspect "$image" --format '{{.Id}}' > "$output/image-id.txt"
(
    cd -- "$output"
    sha256sum -- telemetry-image.tar.gz telemetry-source.tar.gz source-revision.txt \
        image-tag.txt image-id.txt > SHA256SUMS
)
