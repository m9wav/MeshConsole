#!/usr/bin/env bash
# Build the MeshConsole Raspberry Pi appliance image.
#
#   pi-image/build.sh [path/to/meshconsole-X.Y.Z-py3-none-any.whl]
#
# Runs anywhere Docker runs (Linux, macOS, CI).  The actual work happens in
# customize.sh inside a privileged arm64 Debian container, so the Pi root
# filesystem is modified natively on arm64 hosts and through binfmt/qemu on
# x86-64 hosts (enable it once with:
#   docker run --privileged --rm tonistiigi/binfmt --install arm64).
#
# Output: pi-image/out/meshconsole-<version>-rpi-arm64.img.xz (+ .sha256)
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(dirname "$here")"

wheel="${1:-}"
if [[ -z "$wheel" ]]; then
    wheel="$(ls -t "$repo"/dist/meshconsole-*-py3-none-any.whl 2>/dev/null | head -n1 || true)"
fi
if [[ -z "$wheel" || ! -f "$wheel" ]]; then
    echo "No wheel found. Build one first:  python3 -m build --wheel" >&2
    exit 1
fi
wheel="$(cd "$(dirname "$wheel")" && pwd)/$(basename "$wheel")"

mkdir -p "$here/.cache" "$here/out"

exec docker run --rm --privileged --platform linux/arm64 \
    -v "$here":/pi-image \
    -v "$wheel":/wheel/"$(basename "$wheel")":ro \
    -e XZ_LEVEL="${XZ_LEVEL:-6}" \
    debian:trixie-slim \
    bash /pi-image/customize.sh /wheel/"$(basename "$wheel")"
