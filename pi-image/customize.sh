#!/usr/bin/env bash
# Runs inside the build container (see build.sh).  Takes the stock Raspberry Pi
# OS Lite (64-bit) image, installs MeshConsole into it as a ready-to-run
# appliance and writes a compressed image to /pi-image/out.
set -euo pipefail

WHEEL="$1"
PI=/pi-image
CACHE=$PI/.cache
OUT=$PI/out

# ── Base image (pinned + verified) ────────────────────────────────────────────
BASE_URL="https://downloads.raspberrypi.com/raspios_lite_arm64/images/raspios_lite_arm64-2026-12-05/2026-12-05-raspios-trixie-arm64-lite.img.xz"
BASE_SHA256="995fcc1c74bc91003f861cc381847328ac2f9718bf9b3bcf972dbb11862f1a2b"
GROW_MB=1024          # extra room for the venv; the Pi grows the rest on first boot

VERSION="$(basename "$WHEEL" | sed -E 's/^meshconsole-([^-]+)-.*/\1/')"
NAME="meshconsole-${VERSION}-rpi-arm64"
IMG="$CACHE/$NAME.img"

export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq --no-install-recommends \
    ca-certificates curl xz-utils fdisk parted e2fsprogs dosfstools mount util-linux >/dev/null

if [[ ! -f "$CACHE/raspios.img.xz" ]]; then
    echo "==> Downloading Raspberry Pi OS Lite base image"
    curl -fL --retry 3 -o "$CACHE/raspios.img.xz.part" "$BASE_URL"
    mv "$CACHE/raspios.img.xz.part" "$CACHE/raspios.img.xz"
fi
echo "$BASE_SHA256  $CACHE/raspios.img.xz" | sha256sum -c -

echo "==> Unpacking base image"
xz -dc "$CACHE/raspios.img.xz" > "$IMG"

# ── Grow the root partition ───────────────────────────────────────────────────
truncate -s "+${GROW_MB}M" "$IMG"
parted -s "$IMG" resizepart 2 100%

read -r BOOT_START BOOT_SECTORS < <(fdisk -l -o Start,Sectors "$IMG" | awk '/^ *[0-9]/{print $1, $2}' | sed -n 1p)
read -r ROOT_START ROOT_SECTORS < <(fdisk -l -o Start,Sectors "$IMG" | awk '/^ *[0-9]/{print $1, $2}' | sed -n 2p)

ROOT=/mnt/root
LOOP_ROOT=""; LOOP_BOOT=""
cleanup() {
    set +e
    for m in dev/pts dev proc sys boot/firmware ""; do
        mountpoint -q "$ROOT/$m" && umount -l "$ROOT/$m"
    done
    [[ -n "$LOOP_ROOT" ]] && losetup -d "$LOOP_ROOT"
    [[ -n "$LOOP_BOOT" ]] && losetup -d "$LOOP_BOOT"
}
trap cleanup EXIT

LOOP_ROOT="$(losetup -f --show -o $((ROOT_START * 512)) --sizelimit $((ROOT_SECTORS * 512)) "$IMG")"
e2fsck -fy "$LOOP_ROOT" >/dev/null || true
resize2fs "$LOOP_ROOT" >/dev/null
LOOP_BOOT="$(losetup -f --show -o $((BOOT_START * 512)) --sizelimit $((BOOT_SECTORS * 512)) "$IMG")"

mkdir -p "$ROOT"
mount "$LOOP_ROOT" "$ROOT"
mount "$LOOP_BOOT" "$ROOT/boot/firmware"
mount --bind /dev "$ROOT/dev"
mount --bind /dev/pts "$ROOT/dev/pts"
mount -t proc proc "$ROOT/proc"
mount -t sysfs sys "$ROOT/sys"

# DNS inside the chroot for the duration of the build
cp -a "$ROOT/etc/resolv.conf" "$ROOT/etc/resolv.conf.mc-orig"
cat /etc/resolv.conf > "$ROOT/etc/resolv.conf"

# ── Install MeshConsole ───────────────────────────────────────────────────────
echo "==> Installing MeshConsole $VERSION"
cp "$WHEEL" "$ROOT/tmp/"
WHEEL_IN="/tmp/$(basename "$WHEEL")"

chroot "$ROOT" /bin/bash -euo pipefail <<CHROOT
export DEBIAN_FRONTEND=noninteractive
python3 -m venv /opt/meshconsole/venv
/opt/meshconsole/venv/bin/pip install --no-cache-dir --upgrade pip >/dev/null
/opt/meshconsole/venv/bin/pip install --no-cache-dir "${WHEEL_IN}[all]"
ln -sf /opt/meshconsole/venv/bin/meshconsole /usr/local/bin/meshconsole

# Dedicated unprivileged service account with access to serial + Bluetooth radios
useradd --system --home-dir /var/lib/meshconsole --create-home --shell /usr/sbin/nologin \
        --groups dialout,plugdev,bluetooth meshconsole
install -d -o meshconsole -g meshconsole -m 0750 /var/lib/meshconsole
install -d -o root -g meshconsole -m 0750 /etc/meshconsole
CHROOT

install -o root -g root -m 0644 $PI/files/meshconsole.service          "$ROOT/etc/systemd/system/meshconsole.service"
install -o root -g root -m 0644 $PI/files/meshconsole-firstboot.service "$ROOT/etc/systemd/system/meshconsole-firstboot.service"
install -o root -g root -m 0755 $PI/files/meshconsole-firstboot         "$ROOT/usr/local/sbin/meshconsole-firstboot"
install -o root -g root -m 0644 $PI/files/99-meshconsole-usb.rules      "$ROOT/etc/udev/rules.d/99-meshconsole-usb.rules"
install -o root -g root -m 0644 $PI/files/config.ini                    "$ROOT/etc/meshconsole/config.ini"
install -o root -g root -m 0644 $PI/files/meshconsole.txt               "$ROOT/boot/firmware/meshconsole.txt"
install -o root -g root -m 0644 $PI/files/motd                          "$ROOT/etc/motd"
chroot "$ROOT" chown root:meshconsole /etc/meshconsole/config.ini
chroot "$ROOT" chmod 0640 /etc/meshconsole/config.ini
echo "$VERSION" > "$ROOT/etc/meshconsole/image-version"

# Hostname → http://meshconsole.local (avahi ships in the base image)
echo meshconsole > "$ROOT/etc/hostname"
sed -i 's/^127\.0\.1\.1.*/127.0.1.1\t\tmeshconsole/' "$ROOT/etc/hosts"
cat >> "$ROOT/boot/firmware/user-data" <<'USERDATA'

# ── MeshConsole appliance defaults ───────────────────────────────────────────
# Raspberry Pi Imager's OS customisation replaces this file; that is fine.
hostname: meshconsole
manage_etc_hosts: true
USERDATA

chroot "$ROOT" systemctl enable meshconsole-firstboot.service meshconsole.service >/dev/null 2>&1

# ── Smoke test inside the image ───────────────────────────────────────────────
echo "==> Smoke test"
chroot "$ROOT" /opt/meshconsole/venv/bin/meshconsole --version
chroot "$ROOT" /bin/bash -euo pipefail <<'CHROOT'
t=$(mktemp -d)
sed -e "s#/var/lib/meshconsole#$t#g" -e 's/^port = .*/port = 18080/' -e 's/^host = .*/host = 127.0.0.1/' \
    /etc/meshconsole/config.ini > "$t/config.ini"
( cd "$t" && /opt/meshconsole/venv/bin/meshconsole --config "$t/config.ini" serve >"$t/out.log" 2>&1 & echo $! > "$t/pid" )
ok=0
for i in $(seq 1 40); do
    if python3 -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:18080/api/health', timeout=2).status == 200 else 1)" 2>/dev/null; then ok=1; break; fi
    sleep 1
done
kill "$(cat "$t/pid")" 2>/dev/null || true
if [[ $ok != 1 ]]; then echo "MeshConsole did not come up inside the image:"; tail -n 40 "$t/out.log"; exit 1; fi
echo "MeshConsole web UI answered inside the image"
rm -rf "$t"
CHROOT

# ── Tidy up ───────────────────────────────────────────────────────────────────
rm -f "$ROOT$WHEEL_IN"
rm -rf "$ROOT/root/.cache" "$ROOT/var/lib/meshconsole/".[!.]* "$ROOT/var/lib/meshconsole/"* 2>/dev/null || true
mv "$ROOT/etc/resolv.conf.mc-orig" "$ROOT/etc/resolv.conf"
fstrim "$ROOT" 2>/dev/null || true
df -h "$ROOT" | tail -n1
cleanup
trap - EXIT

echo "==> Compressing"
mkdir -p "$OUT"
xz -T0 "-${XZ_LEVEL:-6}" -c "$IMG" > "$OUT/$NAME.img.xz"
rm -f "$IMG"
( cd "$OUT" && sha256sum "$NAME.img.xz" > "$NAME.img.xz.sha256" )
ls -lh "$OUT/$NAME.img.xz"
echo "==> Done: pi-image/out/$NAME.img.xz"
