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

# The successful path does not use cleanup(): a lazy unmount returns while the
# filesystem is still mounted if anything started inside the image is still
# running, and the image file would then be compressed with an unreplayed
# journal and with the files written last (configuration, units, scripts)
# still empty.  So: stop what is left, unmount for real, check the filesystem,
# and compare what a Pi will read with what was installed.
seal_image() {
    local m p pids round pair
    for round in 1 2 3 4 5 6 7 8 9 10; do
        pids=()
        for p in /proc/[0-9]*; do
            if [[ "$(readlink "$p/root" 2>/dev/null || true)" == "$ROOT" ]]; then pids+=("${p#/proc/}"); fi
        done
        if (( ${#pids[@]} == 0 )); then break; fi
        echo "still running inside the image: ${pids[*]}"
        if (( round < 6 )); then kill "${pids[@]}" 2>/dev/null || true; else kill -9 "${pids[@]}" 2>/dev/null || true; fi
        sleep 1
    done
    sync
    for m in dev/pts dev proc sys boot/firmware ""; do
        umount "$ROOT/$m"
    done
    if ! e2fsck -fn "$LOOP_ROOT" >/dev/null 2>&1; then
        echo "The image's root filesystem is not clean after unmounting:" >&2
        e2fsck -fn "$LOOP_ROOT" 2>&1 | tail -n 20 >&2 || true
        exit 1
    fi
    mount -o ro "$LOOP_ROOT" "$ROOT"
    mount -o ro "$LOOP_BOOT" "$ROOT/boot/firmware"
    for pair in "meshconsole-netsetup:usr/local/sbin/meshconsole-netsetup" \
                "meshconsole-firstboot:usr/local/sbin/meshconsole-firstboot" \
                "meshconsole-cli:usr/local/bin/meshconsole" \
                "meshconsole.service:etc/systemd/system/meshconsole.service" \
                "meshconsole-firstboot.service:etc/systemd/system/meshconsole-firstboot.service" \
                "meshconsole-netsetup.service:etc/systemd/system/meshconsole-netsetup.service" \
                "meshconsole-captive.conf:etc/NetworkManager/dnsmasq-shared.d/meshconsole-captive.conf" \
                "config.ini:etc/meshconsole/config.ini" \
                "meshconsole.txt:boot/firmware/meshconsole.txt"; do
        if ! cmp -s "$PI/files/${pair%%:*}" "$ROOT/${pair#*:}"; then
            echo "The image's /${pair#*:} is not the file that was installed." >&2
            exit 1
        fi
    done
    [[ "$(cat "$ROOT/etc/meshconsole/image-version")" == "$VERSION" ]] || { echo "image-version is wrong" >&2; exit 1; }
    umount "$ROOT/boot/firmware"
    umount "$ROOT"
    losetup -d "$LOOP_ROOT"; LOOP_ROOT=""
    losetup -d "$LOOP_BOOT"; LOOP_BOOT=""
    echo "image unmounted cleanly; root filesystem checked; installed files verified"
}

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

# Dedicated unprivileged service account with access to serial + Bluetooth radios
useradd --system --home-dir /var/lib/meshconsole --create-home --shell /usr/sbin/nologin \
        --groups dialout,plugdev,bluetooth meshconsole
install -d -o meshconsole -g meshconsole -m 0750 /var/lib/meshconsole
install -d -o root -g meshconsole -m 0750 /etc/meshconsole
CHROOT

# ── Packages the Wi-Fi setup needs ────────────────────────────────────────────
# NetworkManager runs the hotspot (with dnsmasq-base for DHCP/DNS), nftables
# redirects hotspot clients to the setup page, iw and rfkill talk to the radio.
# The pinned base image already ships all of them; anything missing is added.
NEEDED=(network-manager dnsmasq-base nftables iw rfkill)
MISSING=()
for pkg in "${NEEDED[@]}"; do
    if ! chroot "$ROOT" dpkg-query -W -f='${Status}' "$pkg" 2>/dev/null | grep -q 'install ok installed'; then
        MISSING+=("$pkg")
    fi
done
if (( ${#MISSING[@]} )); then
    echo "==> Adding packages to the image: ${MISSING[*]}"
    printf '#!/bin/sh\nexit 101\n' > "$ROOT/usr/sbin/policy-rc.d"      # no service starts in the chroot
    chmod 0755 "$ROOT/usr/sbin/policy-rc.d"
    chroot "$ROOT" apt-get update -qq
    chroot "$ROOT" apt-get install -y -qq --no-install-recommends "${MISSING[@]}"
    chroot "$ROOT" apt-get clean
    rm -f "$ROOT/usr/sbin/policy-rc.d"
else
    echo "==> Packages added to the image: none (${NEEDED[*]} are in the base image)"
fi

# ── Appliance files ───────────────────────────────────────────────────────────
F=$PI/files
install -o root -g root -m 0644 "$F/meshconsole.service"           "$ROOT/etc/systemd/system/meshconsole.service"
install -o root -g root -m 0644 "$F/meshconsole-firstboot.service" "$ROOT/etc/systemd/system/meshconsole-firstboot.service"
install -o root -g root -m 0644 "$F/meshconsole-netsetup.service"  "$ROOT/etc/systemd/system/meshconsole-netsetup.service"
install -o root -g root -m 0755 "$F/meshconsole-firstboot"         "$ROOT/usr/local/sbin/meshconsole-firstboot"
install -o root -g root -m 0755 "$F/meshconsole-netsetup"          "$ROOT/usr/local/sbin/meshconsole-netsetup"
rm -f "$ROOT/usr/local/bin/meshconsole"
install -o root -g root -m 0755 "$F/meshconsole-cli"               "$ROOT/usr/local/bin/meshconsole"
install -o root -g root -m 0644 "$F/99-meshconsole-usb.rules"      "$ROOT/etc/udev/rules.d/99-meshconsole-usb.rules"
install -o root -g root -m 0644 "$F/config.ini"                    "$ROOT/etc/meshconsole/config.ini"
install -o root -g root -m 0644 "$F/meshconsole.txt"               "$ROOT/boot/firmware/meshconsole.txt"
install -o root -g root -m 0644 "$F/motd"                          "$ROOT/etc/motd"
install -o root -g root -m 0644 "$F/meshconsole.issue"             "$ROOT/etc/issue.d/meshconsole.issue"
# Captive portal: on the setup hotspot every DNS name resolves to the appliance
install -o root -g root -m 0644 "$F/meshconsole-captive.conf"      "$ROOT/etc/NetworkManager/dnsmasq-shared.d/meshconsole-captive.conf"
chroot "$ROOT" chown root:meshconsole /etc/meshconsole/config.ini
chroot "$ROOT" chmod 0640 /etc/meshconsole/config.ini
echo "$VERSION" > "$ROOT/etc/meshconsole/image-version"

# Hostname → http://meshconsole.local (avahi ships in the base image).  Nothing
# is added to cloud-init's user-data: without a hostname there, cloud-init
# keeps /etc/hostname, and a hostname chosen in Raspberry Pi Imager (which
# replaces user-data) or HOSTNAME= in meshconsole.txt still takes effect.
echo meshconsole > "$ROOT/etc/hostname"
sed -i 's/^127\.0\.1\.1.*/127.0.1.1\t\tmeshconsole/' "$ROOT/etc/hosts"

# The stock image waits on tty8 for someone to create a user (userconfig.service),
# which also holds up multi-user.target, and shows no login prompt until then.
# The appliance needs no user: show the normal prompt with the dashboard address
# (/etc/issue.d) instead.  SSH_PASSWORD= in meshconsole.txt, or a user created
# with Raspberry Pi Imager, gives the "pi" account a password; otherwise nobody
# can log in.
chroot "$ROOT" systemctl disable userconfig.service >/dev/null 2>&1
chroot "$ROOT" systemctl enable getty@tty1.service >/dev/null 2>&1

chroot "$ROOT" systemctl enable meshconsole-firstboot.service meshconsole.service \
    meshconsole-netsetup.service >/dev/null 2>&1

# ── Smoke test inside the image ───────────────────────────────────────────────
echo "==> Smoke test"
chroot "$ROOT" /opt/meshconsole/venv/bin/meshconsole --version
# ... and through the "meshconsole" command people type (drops to the service user)
[[ "$(chroot "$ROOT" /usr/local/bin/meshconsole --version)" == *"$VERSION"* ]] \
    || { echo "the meshconsole command does not run" >&2; exit 1; }
# The base image must still count as "never booted": that is what makes the Pi
# create its own SSH host keys and grow the filesystem on the first start.
if [[ "$(cat "$ROOT/etc/machine-id")" != "uninitialized" ]]; then
    echo "The image's /etc/machine-id was initialised during the build; first-boot units would not run." >&2
    exit 1
fi
chroot "$ROOT" /bin/bash -euo pipefail <<'CHROOT'
t=$(mktemp -d)
# Units: enabled, and well-formed as far as systemd can tell without booting
for unit in meshconsole.service meshconsole-firstboot.service meshconsole-netsetup.service getty@tty1.service; do
    [[ "$(systemctl is-enabled "$unit")" == enabled ]] || { echo "$unit is not enabled"; exit 1; }
done
[[ "$(systemctl is-enabled userconfig.service 2>/dev/null || true)" != enabled ]] || { echo "userconfig.service is still enabled"; exit 1; }
if command -v systemd-analyze >/dev/null 2>&1; then
    # default.target brings in everything that starts at boot, so an ordering
    # cycle between these units and the base system's would show up here
    problems=$(systemd-analyze verify --man=no default.target /etc/systemd/system/meshconsole.service \
        /etc/systemd/system/meshconsole-firstboot.service /etc/systemd/system/meshconsole-netsetup.service 2>&1 \
        | grep -E 'meshconsole|ordering cycle' || true)
    if [[ -n "$problems" ]]; then echo "systemd-analyze verify:"; echo "$problems"; exit 1; fi
    echo "systemd units verified (no ordering cycles in the boot sequence)"
fi
# Wi-Fi setup daemon: compiles, renders its page, and its DNS drop-in is valid
T="$t" python3 - <<'PY'
import configparser, importlib.machinery, importlib.util, os, py_compile, sys
sys.dont_write_bytecode = True
path = "/usr/local/sbin/meshconsole-netsetup"
py_compile.compile(path, cfile=os.path.join(os.environ["T"], "netsetup.pyc"), doraise=True)
loader = importlib.machinery.SourceFileLoader("meshconsole_netsetup", path)
module = importlib.util.module_from_spec(importlib.util.spec_from_loader(loader.name, loader))
loader.exec_module(module)
page = module.render_page([{"ssid": "Home <Net>", "signal": 80, "secure": True, "security": "WPA2"}],
                          country="GB")
assert "Connect MeshConsole to Wi-Fi" in page and "Home &lt;Net&gt;" in page and "<Net>" not in page
assert "MeshConsole-Setup" in module.render_connecting("Home", "MeshConsole-Setup")
cfg = module.Config({})
assert (cfg.hotspot_ssid, cfg.hotspot_psk) == ("MeshConsole-Setup", "meshconsole")
# Appliance configuration: parses the way MeshConsole reads it, with the appliance defaults
conf = configparser.ConfigParser(interpolation=None)
assert conf.read("/etc/meshconsole/config.ini", encoding="utf-8")
assert conf["Backend"]["mode"] == "auto"
assert (conf["Web"]["host"], conf["Web"]["port"], conf["Web"]["trusted_proxies"]) == ("0.0.0.0", "80", "0")
assert conf["Database"]["max_age_days"] == "30" and conf["Privacy"]["hide_dm_from_feed"] == "true"
assert conf["Security"]["auth_password"] == "" and conf["Security"]["first_run_setup"] == "true"
print("Wi-Fi setup page renders; appliance config parses")
PY
dnsmasq --test --conf-file=/dev/null --conf-dir=/etc/NetworkManager/dnsmasq-shared.d 2>&1 | grep -q 'syntax check OK' \
    || { echo "the captive-portal dnsmasq drop-in does not parse"; exit 1; }
for tool in nmcli nft iw rfkill raspi-config; do
    command -v "$tool" >/dev/null || { echo "$tool is missing from the image"; exit 1; }
done
# First-boot script: with the untouched settings file it changes nothing
bash -n /usr/local/sbin/meshconsole-firstboot
mkdir -p "$t/fb/boot/firmware" "$t/fb/etc/meshconsole"
cp /boot/firmware/meshconsole.txt "$t/fb/boot/firmware/"
cp /etc/meshconsole/config.ini "$t/fb/etc/meshconsole/"
MESHCONSOLE_FIRSTBOOT_ROOT="$t/fb" /usr/local/sbin/meshconsole-firstboot >/dev/null
cmp -s /etc/meshconsole/config.ini "$t/fb/etc/meshconsole/config.ini" || { echo "first boot changed config.ini without being asked"; exit 1; }
[[ ! -e "$t/fb/etc/NetworkManager" && -e "$t/fb/etc/meshconsole/.firstboot-done" ]] || { echo "first boot misbehaved"; exit 1; }
[[ ! -e /etc/meshconsole/.firstboot-done ]] || { echo "the image is already marked as booted"; exit 1; }
echo "first-boot script is a no-op with default settings"
rm -rf "$t"
CHROOT
chroot "$ROOT" /bin/bash -euo pipefail <<'CHROOT'
t=$(mktemp -d)
sed -e "s#/var/lib/meshconsole#$t#g" -e 's/^port = .*/port = 18080/' -e 's/^host = .*/host = 127.0.0.1/' \
    /etc/meshconsole/config.ini > "$t/config.ini"
( cd "$t" && exec /opt/meshconsole/venv/bin/meshconsole --config "$t/config.ini" serve >"$t/out.log" 2>&1 ) &
pid=$!
ok=0
for i in $(seq 1 40); do
    if python3 -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:18080/api/health', timeout=2).status == 200 else 1)" 2>/dev/null; then ok=1; break; fi
    sleep 1
done
kill "$pid" 2>/dev/null || true
for i in $(seq 1 30); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
kill -9 "$pid" 2>/dev/null || true
wait "$pid" 2>/dev/null || true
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
seal_image
trap - EXIT

echo "==> Compressing"
mkdir -p "$OUT"
xz -T0 "-${XZ_LEVEL:-6}" -c "$IMG" > "$OUT/$NAME.img.xz"
rm -f "$IMG"
( cd "$OUT" && sha256sum "$NAME.img.xz" > "$NAME.img.xz.sha256" )
ls -lh "$OUT/$NAME.img.xz"
echo "==> Done: pi-image/out/$NAME.img.xz"
