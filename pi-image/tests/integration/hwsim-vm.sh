#!/bin/bash
# Integration test for the Wi-Fi setup daemon with real NetworkManager,
# dnsmasq, nftables, hostapd and wpa_supplicant, on simulated radios
# (mac80211_hwsim) in a throwaway Debian 13 arm64 virtual machine.
#
#   pi-image/tests/integration/hwsim-vm.sh all     # up + run + down
#   pi-image/tests/integration/hwsim-vm.sh up      # create and prepare the VM (about 3 minutes)
#   pi-image/tests/integration/hwsim-vm.sh run     # (re)install pi-image/files and run the scenario (about 8 minutes)
#   pi-image/tests/integration/hwsim-vm.sh ssh 'journalctl -u meshconsole-netsetup -n 30'
#   pi-image/tests/integration/hwsim-vm.sh down    # power off and delete the VM's disks (--purge: the download too)
#
# Needs an arm64 host with qemu-system-aarch64 and its EDK2 firmware
# (macOS: "brew install qemu", uses HVF; Linux: qemu-system-arm, qemu-efi-aarch64
# and genisoimage or xorriso, uses KVM), about 2 GB of disk and internet access
# for the Debian cloud image and a dozen packages.  Nothing here touches a
# real radio or the host's network.  The scenario's output is also written to
# $HWSIM_VM_DIR/transcript.txt.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FILES="$(cd "$HERE/../../files" && pwd)"
DIR="${HWSIM_VM_DIR:-${TMPDIR:-/tmp}/meshconsole-hwsim-vm}"
PORT="${HWSIM_VM_SSH_PORT:-2222}"
IMAGE_URL="${HWSIM_VM_IMAGE_URL:-https://cloud.debian.org/images/cloud/trixie/latest/debian-13-generic-arm64.qcow2}"
BASE="$DIR/debian-13-generic-arm64.qcow2"
SSH_OPTS=(-q -i "$DIR/id_vm" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null
          -o ConnectTimeout=8 -o LogLevel=ERROR)

vm_ssh() {   # vm_ssh 'command'  -> runs as root in the VM
    ssh "${SSH_OPTS[@]}" -p "$PORT" tester@127.0.0.1 sudo -n bash -c "$(printf '%q' "$1")"
}

wait_ssh() {
    local tries=0
    until vm_ssh true 2>/dev/null; do
        tries=$((tries + 1))
        if (( tries > 90 )); then echo "the VM did not come up; see $DIR/serial.log" >&2; exit 1; fi
        sleep 2
    done
}

running() { [[ -f "$DIR/qemu.pid" ]] && kill -0 "$(cat "$DIR/qemu.pid")" 2>/dev/null; }

firmware() {
    local f
    for f in "$(dirname "$(command -v qemu-system-aarch64)")/../share/qemu/edk2-aarch64-code.fd" \
             /usr/share/AAVMF/AAVMF_CODE.fd /usr/share/edk2/aarch64/QEMU_EFI-pflash.raw; do
        if [[ -f "$f" ]]; then echo "$f"; return; fi
    done
    echo "no EDK2 aarch64 firmware found" >&2; exit 1
}

up() {
    case "$(uname -m)" in arm64|aarch64) ;; *) echo "this test needs an arm64 host" >&2; exit 1 ;; esac
    command -v qemu-system-aarch64 >/dev/null || { echo "qemu-system-aarch64 is not installed" >&2; exit 1; }
    if running; then echo "the VM is already running"; return; fi
    local accel=kvm; [[ "$(uname -s)" == Darwin ]] && accel=hvf
    mkdir -p "$DIR/seed"
    [[ -f "$BASE" ]] || { echo "==> Downloading the Debian 13 cloud image"; curl -fL --retry 3 -o "$BASE.part" "$IMAGE_URL"; mv "$BASE.part" "$BASE"; }
    rm -f "$DIR/disk.qcow2" "$DIR/vars.fd" "$DIR/seed.iso" "$DIR/id_vm" "$DIR/id_vm.pub"
    qemu-img create -q -f qcow2 -F qcow2 -b "$BASE" "$DIR/disk.qcow2" 8G
    dd if=/dev/zero of="$DIR/vars.fd" bs=1048576 count=64 2>/dev/null
    ssh-keygen -q -t ed25519 -N '' -C hwsim-vm -f "$DIR/id_vm"
    printf 'instance-id: hwsim-%s\nlocal-hostname: hwsim\n' "$(date +%s)" > "$DIR/seed/meta-data"
    cat > "$DIR/seed/user-data" <<SEED
#cloud-config
users:
  - name: tester
    sudo: ALL=(ALL) NOPASSWD:ALL
    shell: /bin/bash
    lock_passwd: true
    ssh_authorized_keys:
      - $(cat "$DIR/id_vm.pub")
ssh_pwauth: false
write_files:
  - path: /etc/NetworkManager/conf.d/00-vm-mgmt.conf
    content: |
      # The VM's own network card belongs to systemd-networkd, not NetworkManager.
      [keyfile]
      unmanaged-devices=interface-name:en*
SEED
    if command -v hdiutil >/dev/null; then
        hdiutil makehybrid -quiet -iso -joliet -default-volume-name cidata -o "$DIR/seed.iso" "$DIR/seed"
    elif command -v genisoimage >/dev/null; then
        genisoimage -quiet -output "$DIR/seed.iso" -volid cidata -joliet -rock "$DIR/seed"
    else
        xorriso -as mkisofs -quiet -o "$DIR/seed.iso" -V cidata -J -R "$DIR/seed"
    fi
    echo "==> Starting the VM"
    ( cd "$DIR" && qemu-system-aarch64 -M virt -accel "$accel" -cpu host -smp 4 -m 2048 \
        -drive "if=pflash,format=raw,readonly=on,file=$(firmware)" \
        -drive if=pflash,format=raw,file=vars.fd \
        -drive if=virtio,format=qcow2,file=disk.qcow2 \
        -drive if=virtio,format=raw,readonly=on,file=seed.iso \
        -netdev "user,id=n0,hostfwd=tcp:127.0.0.1:$PORT-:22" -device virtio-net-pci,netdev=n0 \
        -display none -serial file:serial.log -daemonize -pidfile qemu.pid )
    wait_ssh
    echo "==> Installing NetworkManager, hostapd and friends in the VM"
    vm_ssh 'cloud-init status --wait >/dev/null 2>&1 || true
            export DEBIAN_FRONTEND=noninteractive
            apt-get update -qq
            apt-get install -y -qq --no-install-recommends network-manager dnsmasq-base nftables iw rfkill \
                hostapd wpasupplicant busybox curl dnsutils wireless-regdb >/dev/null
            systemctl disable --now hostapd.service >/dev/null 2>&1 || true
            systemctl mask hostapd.service >/dev/null 2>&1'
    # Restart so the kernel finds the regulatory database that was just installed
    vm_ssh 'systemctl reboot' || true
    sleep 8
    wait_ssh
    vm_ssh 'echo "VM ready: $(. /etc/os-release; echo "$PRETTY_NAME"), kernel $(uname -r), $(nmcli --version)"'
}

run() {
    running || { echo "the VM is not running; start it with: $0 up" >&2; exit 1; }
    vm_ssh 'rm -rf /tmp/in; install -d -o tester /tmp/in'
    scp "${SSH_OPTS[@]}" -P "$PORT" \
        "$FILES/meshconsole-netsetup" "$FILES/meshconsole-netsetup.service" "$FILES/meshconsole-captive.conf" \
        "$FILES/meshconsole-firstboot" "$FILES/meshconsole.txt" "$FILES/config.ini" \
        "$HERE/vm-radios.sh" "$HERE/vm-install.sh" "$HERE/vm-scenario.sh" tester@127.0.0.1:/tmp/in/
    vm_ssh 'install -m 0755 /tmp/in/vm-radios.sh /usr/local/sbin/vm-radios
            install -m 0755 /tmp/in/vm-install.sh /usr/local/sbin/vm-install
            vm-install /tmp/in && vm-radios radios'
    local rc=0
    vm_ssh 'bash /tmp/in/vm-scenario.sh' 2>&1 | tee "$DIR/transcript.txt" || rc=$?
    echo "transcript: $DIR/transcript.txt"
    return "$rc"
}

down() {
    if running; then
        vm_ssh 'systemctl poweroff' 2>/dev/null || true
        local pid tries=0; pid="$(cat "$DIR/qemu.pid")"
        while kill -0 "$pid" 2>/dev/null; do
            tries=$((tries + 1))
            if (( tries > 30 )); then kill "$pid" 2>/dev/null || true; fi
            sleep 1
        done
    fi
    rm -rf "$DIR/disk.qcow2" "$DIR/vars.fd" "$DIR/seed.iso" "$DIR/seed" "$DIR/id_vm" "$DIR/id_vm.pub" \
           "$DIR/qemu.pid" "$DIR/serial.log"
    if [[ "${1:-}" == --purge ]]; then rm -f "$BASE" "$BASE.part"; fi
    echo "VM stopped and its disks deleted"
}

case "${1:-}" in
    up)   up ;;
    run)  run ;;
    ssh)  vm_ssh "${2:?usage: $0 ssh 'command'}" ;;
    down) down "${2:-}" ;;
    all)  up; rc=0; run || rc=$?; down "${2:-}"; exit "$rc" ;;
    *)    echo "usage: $0 all | up | run | ssh 'command' | down [--purge]" >&2; exit 2 ;;
esac
