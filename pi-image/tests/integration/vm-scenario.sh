#!/bin/bash
# Runs inside the test VM as root (hwsim-vm.sh starts it).  Walks the Wi-Fi
# setup daemon through its whole life with simulated radios and prints the
# evidence.  Expects "vm-radios radios" and "vm-install" (short timers) to
# have run, and pi-image/files in /tmp/in.
# No "set -e" here on purpose: this is a checklist, and a step that fails is
# counted and reported at the end instead of stopping the run.
set -uo pipefail

GRACE="${GRACE:-15}"; LOSS="${LOSS:-20}"; RETRY="${RETRY:-40}"; RETRY_WINDOW="${RETRY_WINDOW:-30}"
PASS=0; FAIL=0
step()  { echo; echo "== $*"; }
ok()    { echo "  PASS  $*"; PASS=$((PASS + 1)); }
bad()   { echo "  FAIL  $*"; FAIL=$((FAIL + 1)); }
check() { local what="$1"; shift; if "$@" >/dev/null 2>&1; then ok "$what"; else bad "$what"; fi; }
show()  { sed 's/^/        /'; }
has()   { grep -q -- "$2" "$1"; }            # has FILE PATTERN
P=/tmp/portal-page.html
status() { python3 -c 'import json,sys; d=json.load(open("/run/meshconsole-netsetup.json")); print(d.get(sys.argv[1]) or "")' "$1" 2>/dev/null; }
wait_state() {  # wait_state STATE SECONDS
    local t=0
    while [[ "$(status state)" != "$1" ]]; do
        sleep 1; t=$((t + 1))
        if (( t >= $2 )); then bad "state '$1' within $2 s (still '$(status state)')"; return 1; fi
    done
    ok "state '$1' reached after ${t} s"
}
phone() { vm-radios phone "$@"; }
journal() { journalctl -u meshconsole-netsetup --no-pager -o cat --since "$1" | show; }
wifi_profiles() { nmcli -t -f UUID,TYPE,NAME connection show | grep ':802-11-wireless:' || true; }
forget_wifi() { local u; for u in $(wifi_profiles | cut -d: -f1); do nmcli connection delete uuid "$u" >/dev/null; done; }
hotspot_gone() {
    ! nft list table ip meshconsole_netsetup >/dev/null 2>&1 \
        && ! nmcli -t -f NAME connection show | grep -qx meshconsole-setup \
        && ! ss -ltn | grep -q ':8099 ' \
        && ! iw dev wlan1 info | grep -q 'type AP'
}
post() {  # post SSID PASSWORD -> the portal's reply
    phone curl -s -m 8 --data-urlencode "net=ssid:$1" --data-urlencode "password=$2" \
        --data-urlencode "country=GB" http://10.42.0.1/connect
}

step "0. Clean start: the home router 'HomeNet' is on, the appliance knows no Wi-Fi network"
systemctl stop meshconsole-netsetup 2>/dev/null
vm-radios phone-leave; vm-radios lan-down 2>/dev/null; vm-radios home-down
forget_wifi; rm -rf /var/lib/meshconsole-netsetup
vm-radios home-up
systemctl is-active -q fake-dashboard || systemd-run --quiet --unit fake-dashboard /usr/local/sbin/fake-dashboard
T0="$(date '+%Y-%m-%d %H:%M:%S')"
systemctl start meshconsole-netsetup
nmcli --version | show; uname -r | show

step "1. Offline at boot: the setup hotspot comes up after the grace period (${GRACE} s here), not before"
sleep $((GRACE - 6))
check "no hotspot during the grace period (state '$(status state)')" test "$(status state)" = starting
wait_state hotspot 40
journal "$T0"
iw dev wlan1 info | grep -E 'ssid|type|channel' | show
check "radio is an access point called MeshConsole-Setup on channel 6" \
    sh -c "iw dev wlan1 info | grep -q 'type AP' && iw dev wlan1 info | grep -q 'ssid MeshConsole-Setup' && iw dev wlan1 info | grep -q 'channel 6 '"
nft list table ip meshconsole_netsetup | show
check "nft redirects port 80 to the portal and 8080 to the dashboard" \
    sh -c "nft list table ip meshconsole_netsetup | grep -q 'tcp dport 80 redirect to :8099' && nft list table ip meshconsole_netsetup | grep -q 'tcp dport 8080 redirect to :80'"
ss -ltnH | grep -E ':8099 ' | show
check "portal listens on 10.42.0.1 only" sh -c "ss -ltnH | grep ':8099 ' | grep -q '10.42.0.1:8099' && [ \$(ss -ltnH | grep -c ':8099 ') = 1 ]"
check "portal refuses connections on the appliance's other address" sh -c "! curl -s -m 3 -o /dev/null http://10.0.2.15:8099/"
check "hotspot profile is not stored on disk" sh -c "! ls /etc/NetworkManager/system-connections/ | grep -q meshconsole-setup"

step "2. A phone joins MeshConsole-Setup (WPA2 password 'meshconsole') and gets a DHCP lease"
vm-radios phone-join MeshConsole-Setup meshconsole | show
check "lease is in 10.42.0.0/24 with router and DNS 10.42.0.1" \
    sh -c "ip netns exec phone ip -4 -o addr show wlan2 | grep -q 'inet 10\.42\.0\.' && grep -qx 'nameserver 10.42.0.1' /etc/netns/phone/resolv.conf && ip netns exec phone ip route | grep -q 'default via 10.42.0.1'"
check "a wrong hotspot password is refused" sh -c "! vm-radios phone-join MeshConsole-Setup not-the-password"
vm-radios phone-join MeshConsole-Setup meshconsole >/dev/null

step "3. DNS on the hotspot resolves every name to 10.42.0.1"
for name in captive.apple.com connectivitycheck.gstatic.com www.msftconnecttest.com example.org no-such-name.invalid; do
    answer="$(phone dig +short +time=2 +tries=1 "$name" A | tr '\n' ' ')"
    echo "        $name -> $answer"
    check "$name resolves to 10.42.0.1" test "$answer" = "10.42.0.1 "
done

step "4. Captive-portal probes are redirected to the setup page"
for url in http://captive.apple.com/hotspot-detect.html http://connectivitycheck.gstatic.com/generate_204 \
           http://www.msftconnecttest.com/connecttest.txt http://detectportal.firefox.com/success.txt \
           http://example.org/anything http://1.1.1.1/; do
    answer="$(phone curl -s -o /dev/null -m 5 -w '%{http_code} %{redirect_url}' "$url")"
    echo "        $url -> $answer"
    check "$url redirects to http://10.42.0.1/" test "$answer" = "302 http://10.42.0.1/"
done
check "HTTPS is refused at once rather than hanging" sh -c "! ip netns exec phone curl -s -m 4 -o /dev/null https://example.org/"

step "5. The setup page lists the home network; the dashboard stays reachable on :8080"
phone curl -s -m 5 -H 'Accept-Language: en-GB,en;q=0.9' http://10.42.0.1/ > "$P"
grep -oE '<h1>[^<]*</h1>|value="ssid:[^"]*"|<option value="GB"[^>]*>[^<]*|Use MeshConsole without Wi-Fi[^<]*' "$P" | show
check "page heading" has "$P" '<h1>Connect MeshConsole to Wi-Fi</h1>'
check "page lists HomeNet" has "$P" 'value="ssid:HomeNet"'
check "page does not list the hotspot itself" sh -c "! grep -q 'value=\"ssid:MeshConsole-Setup\"' $P"
check "country pre-selected from the browser language (GB)" has "$P" '<option value="GB" selected>'
check "dashboard answers on http://10.42.0.1:8080/" sh -c "ip netns exec phone curl -s -m 5 http://10.42.0.1:8080/ | grep -q 'MESHCONSOLE DASHBOARD'"
check "iw sees one associated client" test "$(iw dev wlan1 station dump | grep -c '^Station')" = 1

step "6. Only POST acts, and bad input is refused"
check "GET /connect does nothing" sh -c "ip netns exec phone curl -s -o /dev/null -m 5 -w '%{http_code}' 'http://10.42.0.1/connect?net=ssid:HomeNet&password=homepass123&country=GB' | grep -qx 303"
check "a 5-character password is refused with 400" sh -c "ip netns exec phone curl -s -o /dev/null -m 5 -w '%{http_code}' --data-urlencode net=ssid:HomeNet --data-urlencode password=short --data-urlencode country=GB http://10.42.0.1/connect | grep -qx 400"
sleep 3
check "still in hotspot mode" test "$(status state)" = hotspot

step "7. WRONG password: the hotspot comes back within a minute and the page says why"
T1="$(date '+%Y-%m-%d %H:%M:%S')"; t_start=$(date +%s)
post HomeNet wrongpass1 | grep -oE '<h1>[^<]*</h1>' | show
sleep 4
check "hotspot went away while trying" test "$(status state)" = joining
wait_state hotspot 60
echo "        hotspot back $(( $(date +%s) - t_start )) s after submitting"
journal "$T1"
echo "        last_error: $(status last_error)"
check "error recorded in the status file" has /run/meshconsole-netsetup.json "Couldn't join HomeNet"
check "the half-made profile was deleted" test -z "$(wifi_profiles | grep -v meshconsole-setup)"
vm-radios phone-join MeshConsole-Setup meshconsole | show
probe="$(phone curl -s -o /dev/null -m 5 -w '%{redirect_url}' http://captive.apple.com/hotspot-detect.html)"
echo "        captive probe now redirects to: $probe"
phone curl -s -m 5 "$probe" > "$P"
grep -oE '<div class="alert"[^>]*>[^<]*</div>' "$P" | show
check "page shows \"Couldn't join HomeNet — check the password and try again\"" \
    has "$P" 'join HomeNet — check the password and try again'
check "HomeNet is pre-selected for the retry" has "$P" 'value="ssid:HomeNet" required checked'
check "the country is pre-selected for the retry" has "$P" '<option value="GB" selected>'

step "8. RIGHT password: the appliance joins HomeNet; hotspot, portal and nft rules disappear"
T2="$(date '+%Y-%m-%d %H:%M:%S')"
post HomeNet homepass123 | grep -oE '<h1>[^<]*</h1>|<li>.*</li>' | sed 's/<[^>]*>/ /g' | show
wait_state online 60
journal "$T2"
nmcli -t -f GENERAL.DEVICE,GENERAL.STATE,GENERAL.CONNECTION,IP4.ADDRESS device show wlan1 | show
check "wlan1 is on HomeNet with an address from the home router" \
    sh -c "nmcli -t -f GENERAL.CONNECTION,IP4.ADDRESS device show wlan1 | grep -q 'IP4.ADDRESS\[1\]:192\.168\.77\.'"
check "hotspot profile, nft table and portal port are gone; radio is a client again" hotspot_gone
cat /run/meshconsole-netsetup.json | show
check "status file says online on HomeNet with no error" \
    test "$(status state)|$(status ssid)|$(status last_error)" = "online|HomeNet|"
check "one saved profile for HomeNet, stored root-only" \
    sh -c "[ \$(nmcli -t -f TYPE connection show | grep -c 802-11-wireless) = 1 ] && [ \"\$(stat -c %a /etc/NetworkManager/system-connections/HomeNet.nmconnection)\" = 600 ]"
check "country saved (GB)" sh -c "grep -qx GB /var/lib/meshconsole-netsetup/country"
iw reg get | sed -n '1,2p' | show
check "kernel regulatory domain is GB" sh -c "iw reg get | grep -q '^country GB:'"
check "no password in the journal" sh -c "! journalctl -u meshconsole-netsetup --no-pager -o cat --since '$T0' | grep -qE 'homepass123|wrongpass1'"

step "9. The home router dies: after the loss delay (${LOSS} s here) the hotspot returns"
vm-radios phone-leave
T3="$(date '+%Y-%m-%d %H:%M:%S')"
vm-radios home-down
wait_state hotspot $((LOSS + 60))
journal "$T3"

step "10. While a phone is on the hotspot, it is never paused to retry"
vm-radios phone-join MeshConsole-Setup meshconsole | show
T4="$(date '+%Y-%m-%d %H:%M:%S')"
sleep $((RETRY * 2 + 10))
check "no pause in $((RETRY * 2 + 10)) s with a client associated (retry interval ${RETRY} s)" \
    sh -c "! journalctl -u meshconsole-netsetup --no-pager -o cat --since '$T4' | grep -q pausing"
check "phone still has the portal" sh -c "ip netns exec phone curl -s -m 5 http://10.42.0.1/ | grep -q 'Connect MeshConsole to Wi-Fi'"

step "11. The phone leaves, the router comes back: the appliance heals with no user action"
vm-radios phone-leave
T5="$(date '+%Y-%m-%d %H:%M:%S')"
sleep $((RETRY + 15))
journal "$T5"
check "with the router still off the idle hotspot was paused for a retry" \
    sh -c "journalctl -u meshconsole-netsetup --no-pager -o cat --since '$T5' | grep -q pausing"
check "the retry found nothing and the hotspot is back" test "$(status state)" = hotspot
T6="$(date '+%Y-%m-%d %H:%M:%S')"
vm-radios home-up
wait_state online $((RETRY + RETRY_WINDOW + 40))
journal "$T6"
check "back on HomeNet with an address" \
    sh -c "nmcli -t -f IP4.ADDRESS device show wlan1 | grep -q ':192\.168\.77\.'"
check "hotspot profile, nft table and portal port are gone again" hotspot_gone

step "12. SIGTERM (systemctl stop) while the hotspot is up removes the nft table and the hotspot"
vm-radios home-down
wait_state hotspot $((LOSS + 60))
systemctl stop meshconsole-netsetup
check "nft table, hotspot profile and portal are gone after stop" hotspot_gone
check "status file says stopped" test "$(status state)" = stopped
journalctl -u meshconsole-netsetup --no-pager -o cat -n 3 | show

step "13. Ethernet appears while the hotspot is up: the hotspot stops"
T7="$(date '+%Y-%m-%d %H:%M:%S')"
systemctl start meshconsole-netsetup
wait_state hotspot $((GRACE + 40))
vm-radios lan-up
wait_state online 30
journal "$T7"
nmcli -t -f DEVICE,TYPE,STATE,CONNECTION device status | grep -E 'veth-app|wlan1' | show
check "hotspot, portal and nft rules gone" hotspot_gone
vm-radios lan-down
systemctl stop meshconsole-netsetup

step "14. Pre-seeded Wi-Fi: the first-boot script's keyfile is accepted by NetworkManager and joins by itself"
SSID='Café; "Net" \ 5G #1=x'; PSK='p\ss;w#rd "q" =x% z'
forget_wifi
HOME_SSID="$SSID" HOME_PSK="$PSK" vm-radios home-up
fb=/tmp/fbroot; rm -rf "$fb"; mkdir -p "$fb/boot/firmware" "$fb/etc/meshconsole"
cp /tmp/in/config.ini "$fb/etc/meshconsole/"
sed -e "s|^WIFI_SSID=.*|WIFI_SSID=$(printf '%s' "$SSID" | sed 's/[\\&|]/\\&/g')|" \
    -e "s|^WIFI_PASSWORD=.*|WIFI_PASSWORD=$(printf '%s' "$PSK" | sed 's/[\\&|]/\\&/g')|" \
    /tmp/in/meshconsole.txt > "$fb/boot/firmware/meshconsole.txt"
grep -E '^WIFI_(SSID|PASSWORD)=' "$fb/boot/firmware/meshconsole.txt" | show
MESHCONSOLE_FIRSTBOOT_ROOT="$fb" bash /tmp/in/meshconsole-firstboot | show
systemctl stop NetworkManager                      # as on a real first boot: the file is there before NM starts
install -m 0600 "$fb/etc/NetworkManager/system-connections/meshconsole-wifi.nmconnection" /etc/NetworkManager/system-connections/
T8="$(date '+%Y-%m-%d %H:%M:%S')"
systemctl start NetworkManager
systemctl start meshconsole-netsetup
wait_state online $((GRACE + 20))
journal "$T8"
got_ssid="$(iw dev wlan1 link | sed -n 's/^\tSSID: //p')"
echo "        NetworkManager reads SSID: $(nmcli -g 802-11-wireless.ssid connection show meshconsole-wifi)"
echo "        associated with:           $got_ssid"
check "NetworkManager joined the pre-seeded network with no hotspot" \
    sh -c "nmcli -t -f GENERAL.CONNECTION,IP4.ADDRESS device show wlan1 | grep -q 'GENERAL.CONNECTION:meshconsole-wifi' && nmcli -t -f IP4.ADDRESS device show wlan1 | grep -q ':192\.168\.77\.'"
check "password round-trips through the keyfile exactly" \
    test "$(nmcli -s -g 802-11-wireless-security.psk connection show meshconsole-wifi | sed 's/\\\\/\\/g; s/\\:/:/g')" = "$PSK"
check "the setup hotspot never started" sh -c "! journalctl -u meshconsole-netsetup --no-pager -o cat --since '$T8' | grep -q 'hotspot .* is up'"
check "passwords blanked in the settings file" sh -c "grep -qx 'WIFI_PASSWORD=' $fb/boot/firmware/meshconsole.txt"

step "Cleanup"
systemctl stop meshconsole-netsetup; forget_wifi; vm-radios home-down; rm -rf "$fb"
echo
echo "RESULT: $PASS passed, $FAIL failed"
[[ "$FAIL" == 0 ]]
