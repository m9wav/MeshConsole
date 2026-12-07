"""Reading what nmcli and iw print."""


def test_split_terse_unescapes_colons_and_backslashes(ns):
    assert ns.split_terse(r"My\:Net:70:WPA2") == ["My:Net", "70", "WPA2"]
    assert ns.split_terse(r"back\\slash:55:WPA2") == ["back\\slash", "55", "WPA2"]
    assert ns.split_terse(r"a\\\:b::") == ["a\\:b", "", ""]
    assert ns.split_terse("") == [""]


def test_wifi_list_strongest_first_deduplicated_hidden_dropped(ns):
    text = "\n".join([
        r"Home\:Net:40:WPA2",
        r"Home\:Net:82:WPA2",          # the same network heard on another access point
        ":90:WPA2",                    # hidden: no name
        "Cafe:65:",                    # open
        r"C\:\\Users:30:WPA1 WPA2",
        "Office:99:WPA2 802.1X",       # enterprise: this page cannot log in to it
        "Zed:65:WPA3",
        "garbage line without fields",
    ])
    nets = ns.parse_nmcli_wifi_list(text)
    assert [n["ssid"] for n in nets] == ["Home:Net", "Cafe", "Zed", "C:\\Users"]
    assert nets[0]["signal"] == 82 and nets[0]["secure"] is True
    assert nets[1]["secure"] is False
    assert nets[2]["security"] == "WPA3"


def test_wifi_list_drops_names_that_are_not_valid_ssids(ns):
    too_long = "x" * 33
    nets = ns.parse_nmcli_wifi_list("%s:50:WPA2\nok:40:WPA2\nbad\ufffdname:60:WPA2\n" % too_long)
    assert [n["ssid"] for n in nets] == ["ok"]


IW_SCAN = """BSS 02:ec:a3:41:88:e8(on wlan1)
\tlast seen: 1234.567s [boottime]
\tTSF: 1796649076886800 usec (20794d, 13:11:16)
\tfreq: 2412.0
\tbeacon interval: 100 TUs
\tcapability: ESS Privacy ShortSlotTime (0x0411)
\tsignal: -30.00 dBm
\tlast seen: 0 ms ago
\tInformation elements from Probe Response frame:
\tSSID: HomeNet
\tSupported rates: 1.0* 2.0* 5.5* 11.0* 6.0 9.0 12.0 18.0 
\tRSN:\t * Version: 1
\t\t * Group cipher: CCMP
\t\t * Pairwise ciphers: CCMP
\t\t * Authentication suites: PSK
BSS 02:00:00:00:00:02(on wlan1)
\tcapability: ESS ShortSlotTime (0x0401)
\tsignal: -71.00 dBm
\tSSID: Caf\\xc3\\xa9 Wifi
BSS 02:00:00:00:00:03(on wlan1)
\tcapability: ESS Privacy (0x0011)
\tsignal: -88.00 dBm
\tSSID: 
\tRSN:\t * Version: 1
\t\t * Authentication suites: PSK
BSS 02:00:00:00:00:04(on wlan1)
\tcapability: ESS Privacy (0x0011)
\tsignal: -60.00 dBm
\tSSID: \\x20lead\\x5cslash
\tRSN:\t * Version: 1
\t\t * Authentication suites: SAE
BSS 02:00:00:00:00:05(on wlan1)
\tcapability: ESS Privacy (0x0011)
\tsignal: -50.00 dBm
\tSSID: Corp
\tRSN:\t * Version: 1
\t\t * Authentication suites: IEEE 802.1X
BSS 02:00:00:00:00:06(on wlan1)
\tcapability: ESS Privacy (0x0011)
\tsignal: -95.00 dBm
\tSSID: OldWep
"""


def test_iw_scan_output(ns):
    nets = {n["ssid"]: n for n in ns.parse_iw_scan(IW_SCAN)}
    assert set(nets) == {"HomeNet", "Café Wifi", " lead\\slash", "OldWep"}     # hidden + enterprise dropped
    assert nets["HomeNet"]["signal"] == 100 and nets["HomeNet"]["security"] == "WPA2"
    assert nets["Café Wifi"]["secure"] is False and nets["Café Wifi"]["signal"] == 58
    assert nets[" lead\\slash"]["security"] == "WPA3"
    assert nets["OldWep"]["security"] == "WEP" and nets["OldWep"]["signal"] == 10
    assert [n["ssid"] for n in ns.parse_iw_scan(IW_SCAN)][0] == "HomeNet"      # strongest first


def test_iw_scan_empty_or_garbage(ns):
    assert ns.parse_iw_scan("") == []
    assert ns.parse_iw_scan("command failed: Operation not supported (-95)\n") == []


DEVICE_SHOW = """GENERAL.DEVICE:lo
GENERAL.TYPE:loopback
GENERAL.STATE:100 (connected (externally))
GENERAL.CONNECTION:lo
IP4.ADDRESS[1]:127.0.0.1/8

GENERAL.DEVICE:wlan0
GENERAL.TYPE:wifi
GENERAL.STATE:%(wstate)s
GENERAL.CONNECTION:%(wcon)s
%(wip)s
GENERAL.DEVICE:p2p-dev-wlan0
GENERAL.TYPE:wifi-p2p
GENERAL.STATE:30 (disconnected)
GENERAL.CONNECTION:

GENERAL.DEVICE:eth0
GENERAL.TYPE:ethernet
GENERAL.STATE:%(estate)s
GENERAL.CONNECTION:%(econ)s
%(eip)s
GENERAL.DEVICE:docker0
GENERAL.TYPE:bridge
GENERAL.STATE:100 (connected (externally))
GENERAL.CONNECTION:docker0
IP4.ADDRESS[1]:172.17.0.1/16
"""


def devices(ns, **kw):
    values = {"wstate": "30 (disconnected)", "wcon": "", "wip": "",
              "estate": "20 (unavailable)", "econ": "", "eip": ""}
    values.update(kw)
    text = DEVICE_SHOW % values
    net = ns.Net(ns.Config({}), runner=lambda argv, timeout=30, stdin=None: ns.Result(0, text))
    return net, net.devices()


def test_offline_when_nothing_is_connected(ns):
    net, devs = devices(ns)
    assert net.wifi_device(devs) == "wlan0"
    assert net.online(devs) is False            # loopback and docker0 are "external": they do not count


def test_online_through_wifi(ns):
    net, devs = devices(ns, wstate="100 (connected)", wcon="Home:Net", wip="IP4.ADDRESS[1]:192.168.1.23/24\n")
    assert net.online(devs) is True
    assert net.current_wifi(devs) == "Home:Net"


def test_online_through_ethernet(ns):
    net, devs = devices(ns, estate="100 (connected)", econ="Wired connection 1",
                        eip="IP4.ADDRESS[1]:10.0.0.7/24\n")
    assert net.online(devs) is True


def test_the_hotspot_itself_is_not_online(ns):
    net, devs = devices(ns, wstate="100 (connected)", wcon=ns.HOTSPOT_CON, wip="IP4.ADDRESS[1]:10.42.0.1/24\n")
    assert net.online(devs) is False
    assert net.hotspot_active(devs) is True


def test_connected_without_an_ipv4_address_is_not_online(ns):
    net, devs = devices(ns, wstate="100 (connected)", wcon="Home")
    assert net.online(devs) is False
    net, devs = devices(ns, wstate="100 (connected)", wcon="Home", wip="IP4.ADDRESS[1]:169.254.3.4/16\n")
    assert net.online(devs) is False            # link-local only


def test_still_connecting_is_not_online(ns):
    net, devs = devices(ns, wstate="70 (connecting (getting IP configuration))", wcon="Home")
    assert net.online(devs) is False


def test_no_wifi_device(ns):
    text = "GENERAL.DEVICE:eth0\nGENERAL.TYPE:ethernet\nGENERAL.STATE:100 (connected)\nGENERAL.CONNECTION:Wired\n"
    net = ns.Net(ns.Config({}), runner=lambda argv, timeout=30, stdin=None: ns.Result(0, text))
    assert net.wifi_device() is None


def test_redact_hides_passwords(ns):
    shown = ns.redact(["nmcli", "connection", "add", "ssid", "Home", "802-11-wireless-security.psk", "hunter22"])
    assert "hunter22" not in shown and "Home" in shown
    assert "pw" not in ns.redact(["nmcli", "device", "wifi", "connect", "x", "password", "pw"]).split()
