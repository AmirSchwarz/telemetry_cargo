#!/usr/bin/env bash
# Run the kernel ENOSPC integration test on a fresh virtual ext4 disk.
set -euo pipefail
cd "$(dirname "$0")/.."

kernel="${TELEMETRY_TEST_LINUX_KERNEL:-/boot/vmlinuz}"
busybox="${TELEMETRY_TEST_BUSYBOX:-/usr/lib/initramfs-tools/bin/busybox}"
[[ -r "$kernel" && -x "$busybox" ]]
for tool in cargo cpio gzip ldd mkfs.ext4 python3 qemu-system-x86_64 timeout; do
    command -v "$tool" >/dev/null
done

mkdir -p target
stage="$(mktemp -d "$PWD/target/filesystem-enospc.XXXXXX")"
printf 'Filesystem ENOSPC test receipt: %s\n' "$stage"
root="$stage/initramfs"
mkdir -p "$root"/{bin,dev,mnt,proc,sys}

cargo test --locked --offline -p server-storage --test filesystem_enospc \
    --no-run --message-format json > "$stage/build.jsonl"
binary="$(python3 - "$stage/build.jsonl" <<'PY'
import json
import sys

with open(sys.argv[1]) as messages:
    for line in messages:
        message = json.loads(line)
        if message.get("target", {}).get("name") == "filesystem_enospc" and message.get("executable"):
            print(message["executable"])
            break
    else:
        raise SystemExit("test executable is unavailable")
PY
)"
cp -- "$binary" "$root/bin/filesystem_enospc"
cp -- "$busybox" "$root/bin/busybox"
ln -s busybox "$root/bin/df"
ldd "$binary" "$busybox" | awk '{
    for (field = 1; field <= NF; field++) {
        if ($field ~ /^\/[^:]+$/) print $field
    }
}' | sort -u | while IFS= read -r library; do
    case "$library" in
        /lib/*|/lib64/*|/usr/lib/*) cp -L --parents -- "$library" "$root" ;;
        *) exit 1 ;;
    esac
done

cat > "$root/init" <<'INIT'
#!/bin/busybox sh
/bin/busybox mount -t devtmpfs devtmpfs /dev
exec </dev/null >/dev/console 2>&1
set -eu
/bin/busybox mount -t proc proc /proc
/bin/busybox mount -t sysfs sysfs /sys
/bin/busybox mount -t ext4 -o noatime /dev/vda /mnt
export TELEMETRY_ENOSPC_TEST_DIRECTORY=/mnt
export PATH=/bin
result=0
/bin/filesystem_enospc --ignored --nocapture || result=$?
echo "TELEMETRY_ENOSPC_EXIT=$result"
/bin/busybox umount /mnt
/bin/busybox reboot -f
INIT
chmod +x "$root/init"
(
    cd -- "$root"
    find . -print0 | cpio --null -o -H newc --owner=0:0 --quiet | gzip -n > "$stage/initramfs.cpio.gz"
)

truncate -s 16M "$stage/disk.img"
mkfs.ext4 -q -F -m 0 "$stage/disk.img"
if ! timeout 120 qemu-system-x86_64 -accel tcg -m 512 -smp 1 \
    -nodefaults -display none -serial stdio -monitor none -nic none -no-reboot \
    -kernel "$kernel" -initrd "$stage/initramfs.cpio.gz" \
    -append 'console=ttyS0 rdinit=/init quiet panic=1' \
    -drive "file=$stage/disk.img,if=virtio,format=raw" > "$stage/console.log" 2>&1; then
    tail -20 "$stage/console.log" >&2
    exit 1
fi
tail -20 "$stage/console.log"
awk '/^TELEMETRY_ENOSPC_EXIT=0[[:space:]]*$/ { passed=1 } END { exit !passed }' "$stage/console.log"
