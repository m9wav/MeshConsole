#!/bin/bash
# Runs inside the test VM as root.  Creates three simulated Wi-Fi radios:
#   wlan0 -> network namespace "home"   (the fake home router: hostapd + DHCP)
#   wlan1 -> stays with NetworkManager  (the appliance's Wi-Fi device)
#   wlan2 -> network namespace "phone"  (a phone: wpa_supplicant + DHCP client)
# Part of the integration test; see hwsim-vm.sh.
set -euo pipefail

HOME_SSID="${HOME_SSID:-HomeNet}"
HOME_PSK="${HOME_PSK:-homepass123}"
W=/var/lib/mc-itest      # not /run: that is mounted noexec and holds a script
mkdir -p "$W" /etc/netns/phone
# Inside the "phone" namespace these replace /etc/resolv.conf and
# /etc/nsswitch.conf, so the phone resolves names only through the DNS server
# its DHCP lease names (not through the VM's own resolver).
[[ -f /etc/netns/phone/resolv.conf ]] || : > /etc/netns/phone/resolv.conf
echo "hosts: files dns" > /etc/netns/phone/nsswitch.conf

case "${1:-}" in
radios)
    if [[ -d /sys/module/mac80211_hwsim ]]; then           # start again from nothing
        systemctl stop meshconsole-netsetup 2>/dev/null || true
        pkill -x hostapd 2>/dev/null || true
        pkill -f "$W/phone.conf" 2>/dev/null || true
        sleep 1
        modprobe -r mac80211_hwsim
    fi
    modprobe mac80211_hwsim radios=3
    sleep 2
    for ns in home phone; do ip netns add "$ns" 2>/dev/null || true; done
    iw phy "$(cat /sys/class/net/wlan0/phy80211/name)" set netns name home
    iw phy "$(cat /sys/class/net/wlan2/phy80211/name)" set netns name phone
    ip netns exec home ip link set lo up
    ip netns exec phone ip link set lo up
    # The appliance under test has no uplink: keep hotspot clients away from
    # the VM's management network (which NetworkManager does not manage).
    nft -f - <<'NFT'
table inet vm_isolate
delete table inet vm_isolate
table inet vm_isolate {
    chain forward {
        type filter hook forward priority -10; policy accept;
        oifname "enp0s1" drop
    }
}
NFT
    ;;
home-up)
    cat > "$W/hostapd.conf" <<CONF
interface=wlan0
driver=nl80211
ssid2=$(printf '%s' "$HOME_SSID" | od -An -v -tx1 | tr -d ' \n')
hw_mode=g
channel=1
wpa=2
wpa_key_mgmt=WPA-PSK
rsn_pairwise=CCMP
wpa_passphrase=$HOME_PSK
CONF
    ip netns exec home ip addr replace 192.168.77.1/24 dev wlan0
    ip netns exec home hostapd -B -P "$W/hostapd.pid" "$W/hostapd.conf" >/dev/null
    ip netns exec home dnsmasq --conf-file=/dev/null --interface=wlan0 --bind-interfaces --port=0 \
        --dhcp-range=192.168.77.50,192.168.77.150,255.255.255.0,1h --dhcp-option=3,192.168.77.1 \
        --dhcp-option=6,192.168.77.1 --pid-file="$W/home-dnsmasq.pid" --dhcp-leasefile="$W/home.leases"
    ;;
home-down)
    for f in hostapd.pid home-dnsmasq.pid; do
        [[ -f "$W/$f" ]] && kill "$(cat "$W/$f")" 2>/dev/null || true
        rm -f "$W/$f"
    done
    ;;
phone-join)   # phone-join SSID [PSK]  -> associates and takes a DHCP lease
    ssid="$2"; psk="${3:-}"
    "$0" phone-leave
    {
        echo "ctrl_interface=$W/wpa-phone"
        echo "network={"
        echo "  ssid=\"$ssid\""
        # 2.4 GHz only: a full scan of every band the simulated radio offers takes too long
        echo "  scan_freq=2412 2417 2422 2427 2432 2437 2442 2447 2452 2457 2462 2467 2472"
        if [[ -n "$psk" ]]; then echo "  psk=\"$psk\""; else echo "  key_mgmt=NONE"; fi
        echo "}"
    } > "$W/phone.conf"
    cat > "$W/udhcpc.sh" <<'SCRIPT'
#!/bin/sh
case "$1" in
deconfig) ip addr flush dev "$interface"; ip link set "$interface" up ;;
bound|renew)
    ip addr flush dev "$interface"
    ip addr add "$ip/${mask:-24}" dev "$interface"
    [ -n "$router" ] && ip route replace default via "${router%% *}" dev "$interface"
    : > /etc/netns/phone/resolv.conf
    for d in $dns; do echo "nameserver $d" >> /etc/netns/phone/resolv.conf; done
    echo "LEASE ip=$ip mask=$mask router=$router dns=$dns"
    ;;
esac
SCRIPT
    chmod +x "$W/udhcpc.sh"
    ip netns exec phone wpa_supplicant -B -i wlan2 -c "$W/phone.conf" -P "$W/phone-wpa.pid" >/dev/null
    for _ in $(seq 1 50); do
        if ip netns exec phone wpa_cli -p "$W/wpa-phone" -i wlan2 status 2>/dev/null | grep -q '^wpa_state=COMPLETED'; then
            echo "phone: associated with $ssid"
            ip netns exec phone busybox udhcpc -i wlan2 -n -q -t 8 -s "$W/udhcpc.sh" 2>&1 | grep -E 'LEASE|fail|No lease' || true
            exit 0
        fi
        sleep 0.5
    done
    echo "phone: could NOT associate with $ssid"
    exit 1
    ;;
phone-leave)
    [[ -f "$W/phone-wpa.pid" ]] && kill "$(cat "$W/phone-wpa.pid")" 2>/dev/null || true
    rm -f "$W/phone-wpa.pid"
    ip netns exec phone ip addr flush dev wlan2 2>/dev/null || true
    sleep 1
    ;;
lan-up)       # a wired network with DHCP appears on the appliance (veth pair into namespace "lan")
    ip netns add lan 2>/dev/null || true
    ip link add veth-app type veth peer name veth-lan netns lan
    ip netns exec lan ip addr replace 192.168.88.1/24 dev veth-lan
    ip netns exec lan ip link set veth-lan up
    ip netns exec lan dnsmasq --conf-file=/dev/null --interface=veth-lan --bind-interfaces --port=0 \
        --dhcp-range=192.168.88.50,192.168.88.60,255.255.255.0,1h --pid-file="$W/lan-dnsmasq.pid" \
        --dhcp-leasefile="$W/lan.leases"
    ip link set veth-app up
    for _ in 1 2 3 4 5; do
        if nmcli device set veth-app managed yes 2>/dev/null; then break; fi
        sleep 1
    done
    nmcli connection add type ethernet ifname veth-app con-name itest-wired autoconnect yes \
        ipv4.never-default yes ipv6.method disabled >/dev/null
    nmcli --wait 20 connection up itest-wired >/dev/null
    ;;
lan-down)
    nmcli connection delete itest-wired >/dev/null 2>&1 || true
    [[ -f "$W/lan-dnsmasq.pid" ]] && kill "$(cat "$W/lan-dnsmasq.pid")" 2>/dev/null || true
    rm -f "$W/lan-dnsmasq.pid"
    ip link del veth-app 2>/dev/null || true
    ;;
phone)        # phone CMD...  -> run a command as the phone
    shift
    exec ip netns exec phone "$@"
    ;;
*)
    echo "usage: $0 radios | home-up | home-down | phone-join SSID [PSK] | phone-leave | phone CMD... | lan-up | lan-down" >&2
    exit 2
    ;;
esac
