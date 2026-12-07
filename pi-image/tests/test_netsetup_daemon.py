"""The daemon's behaviour against a fake NetworkManager / nft / iw / rfkill."""
import json


# ── start-up ─────────────────────────────────────────────────────────────────

def test_exits_quietly_without_a_wifi_device(rig):
    r = rig(wifi_wait=6)
    r.sys.has_wifi = False
    assert r.daemon.startup() is False
    assert r.status()["state"] == "no-wifi"
    assert not r.sys.commands("rfkill")                      # nothing touched


def test_waits_for_a_wifi_device_that_appears_late(rig):
    r = rig(wifi_wait=30)
    r.sys.has_wifi = False
    original = r.clock.sleep

    def sleep(seconds):                                      # the radio shows up after 8 s
        original(seconds)
        if r.clock.now >= 1008:
            r.sys.has_wifi = True
    r.daemon.sleep = sleep
    assert r.daemon.startup() is True
    assert r.daemon.iface == "wlan0"


def test_startup_unblocks_wifi(rig):
    r = rig().start()
    assert r.sys.rfkill_blocked is False and r.sys.radio_on is True
    assert ["rfkill", "unblock", "wifi"] in r.sys.calls
    assert ["nmcli", "radio", "wifi", "on"] in r.sys.calls


def test_gives_up_when_networkmanager_never_starts(rig):
    r = rig(nm_wait=10)
    r.sys.nm_running = False
    assert r.daemon.startup() is False


# ── boot grace ───────────────────────────────────────────────────────────────

def test_no_hotspot_when_the_network_comes_up_during_the_grace_period(rig):
    r = rig(grace=45).start()
    r.run_for(20)
    assert r.daemon.state == "starting" and not r.sys.hotspot_up
    r.sys.ethernet = {"state": 100, "ip4": ["192.168.1.9/24"]}
    r.run_for(40)
    assert r.daemon.state == "online"
    assert not r.sys.commands("nmcli", "connection", "add")
    assert r.status()["state"] == "online"


def test_preseeded_wifi_joins_by_itself(rig):
    r = rig(grace=45).start()
    r.sys.router("Home")
    r.sys.wifi = {"state": 100, "connection": "meshconsole-wifi", "ip4": ["192.168.1.50/24"]}
    r.run_for(5)
    assert r.daemon.state == "online"
    assert r.status()["ssid"] == "meshconsole-wifi"


def test_hotspot_starts_after_the_grace_period_with_a_scan_first(rig):
    r = rig(grace=45).start()
    r.sys.router("Home", signal=80)
    r.sys.router("Cafe", psk=None, signal=40)
    r.run_for(44)
    assert not r.sys.hotspot_up
    r.run_for(3)
    assert r.daemon.state == "hotspot" and r.sys.hotspot_up
    assert r.portal.running
    assert r.ns.NFT_TABLE in r.sys.nft_tables
    # the scan happened before the radio became an access point
    calls = r.sys.calls
    scan = next(i for i, c in enumerate(calls) if c[:1] == ["nmcli"] and "list" in c)
    up = next(i for i, c in enumerate(calls) if c[:1] == ["nmcli"] and "up" in c)
    assert scan < up
    assert [n["ssid"] for n in r.daemon.pstate.networks] == ["Home", "Cafe"]
    status = r.status()
    assert status["state"] == "hotspot" and status["ssid"] == "MeshConsole-Setup"
    assert status["last_error"] is None


def test_an_empty_first_scan_is_tried_again(rig):
    r = rig(grace=5).start()
    r.sys.router("Home")
    r.sys.empty_scans = 1
    r.until("hotspot")
    assert [n["ssid"] for n in r.daemon.pstate.networks] == ["Home"]


# ── hotspot command sequences ────────────────────────────────────────────────

def test_hotspot_profile_settings(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    add = r.sys.commands("nmcli", "connection", "add")[0]
    assert add[3:5] == ["save", "no"]                         # never written to disk
    settings = dict(zip(add[5::2], add[6::2]))
    assert settings["con-name"] == "meshconsole-setup"
    assert settings["autoconnect"] == "no"
    assert settings["ifname"] == "wlan0"
    assert settings["ssid"] == "MeshConsole-Setup"
    assert settings["802-11-wireless.mode"] == "ap"
    assert settings["802-11-wireless.band"] == "bg"
    assert settings["802-11-wireless.channel"] == "6"
    assert settings["ipv4.method"] == "shared"
    assert settings["ipv4.addresses"] == "10.42.0.1/24"
    assert settings["802-11-wireless-security.key-mgmt"] == "wpa-psk"
    assert settings["802-11-wireless-security.proto"] == "rsn"
    assert settings["802-11-wireless-security.pairwise"] == "ccmp"
    assert settings["802-11-wireless-security.group"] == "ccmp"
    assert settings["802-11-wireless-security.pmf"] == "1"
    assert settings["802-11-wireless-security.psk"] == "meshconsole"
    up = r.sys.commands("nmcli", "--wait", "30", "connection", "up")[0]
    assert up[5:] == ["id", "meshconsole-setup", "ifname", "wlan0"]


def test_nft_rules_redirect_port_80_to_the_portal_and_8080_to_the_dashboard(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    argv, rules = r.sys.stdin[-1]
    assert argv == ["nft", "-f", "-"]
    assert "table ip meshconsole_netsetup {" in rules
    assert "type nat hook prerouting priority dstnat" in rules
    assert 'iifname "wlan0" tcp dport 80 redirect to :8099' in rules
    assert 'iifname "wlan0" tcp dport 8080 redirect to :80' in rules


def test_nft_rules_follow_the_dashboard_port(rig, tmp_path):
    (tmp_path / "config.ini").write_text("[Web]\nport = 8000\n")
    r = rig(grace=1).start()
    r.until("hotspot")
    rules = r.sys.stdin[-1][1]
    assert 'tcp dport 8080 redirect to :8000' in rules
    (tmp_path / "config.ini").write_text("[Web]\nport = 8080\n")
    r2 = rig(grace=1).start()
    r2.until("hotspot")
    assert "dport 8080" not in r2.sys.stdin[-1][1]            # already reachable there


def test_hotspot_overrides_and_open_network(rig):
    r = rig(grace=1, conf="HOTSPOT_SSID=Shed Setup\nHOTSPOT_PASSWORD=\n").start()
    r.until("hotspot")
    add = r.sys.commands("nmcli", "connection", "add")[0]
    settings = dict(zip(add[5::2], add[6::2]))
    assert settings["ssid"] == "Shed Setup"
    assert not any(key.startswith("802-11-wireless-security") for key in settings)
    assert r.status()["hotspot"]["ssid"] == "Shed Setup"


def test_invalid_hotspot_overrides_fall_back_to_the_defaults(rig):
    r = rig(conf="HOTSPOT_SSID=%s\nHOTSPOT_PASSWORD=short\n" % ("x" * 40))
    assert r.cfg.hotspot_ssid == "MeshConsole-Setup" and r.cfg.hotspot_psk == "meshconsole"


def test_stopping_the_hotspot_removes_rules_profile_and_portal(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    r.sys.calls.clear()
    r.daemon.stop_hotspot()
    assert r.sys.calls == [
        ["nft", "delete", "table", "ip", "meshconsole_netsetup"],
        ["nmcli", "connection", "down", "id", "meshconsole-setup"],
        ["nmcli", "connection", "delete", "id", "meshconsole-setup"],
    ]
    assert not r.sys.nft_tables and not r.portal.running
    assert r.sys.profile_named("meshconsole-setup") is None


def test_a_hotspot_that_cannot_start_is_retried(rig):
    r = rig(grace=1).start()
    r.sys.fail_hotspot = True
    r.run_for(20)
    assert r.daemon.state == "hotspot" and not r.sys.hotspot_up
    assert r.sys.profile_named("meshconsole-setup") is None    # no half-made profile left
    r.sys.fail_hotspot = False
    r.run_for(40)
    assert r.sys.hotspot_up and r.portal.running


def test_a_hotspot_that_disappears_is_restarted(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    r.sys.wifi = {"state": 30, "connection": "", "ip4": []}    # NetworkManager dropped it
    r.run_for(5)
    assert r.sys.hotspot_up and r.daemon.state == "hotspot"


# ── joining ──────────────────────────────────────────────────────────────────

def request(ssid, password="correct-horse", hidden=False, country="GB"):
    return {"ssid": ssid, "password": password, "hidden": hidden, "country": country}


def test_join_success(rig):
    r = rig(grace=1).start()
    r.sys.router("Home")
    r.until("hotspot")
    r.daemon.pstate.submit(request("Home"))
    r.until("online")
    assert not r.sys.hotspot_up and not r.sys.nft_tables and not r.portal.running
    assert r.sys.wifi["connection"] == "Home"
    assert r.sys.profile_named("meshconsole-setup") is None
    add = [c for c in r.sys.commands("nmcli", "connection", "add") if "save" not in c][0]
    settings = dict(zip(add[3::2], add[4::2]))
    assert settings["ssid"] == "Home" and settings["autoconnect"] == "yes"
    assert settings["802-11-wireless-security.key-mgmt"] == "wpa-psk"
    assert "802-11-wireless.hidden" not in settings
    status = r.status()
    assert status == dict(status, state="online", ssid="Home", last_error=None)
    assert r.sys.country == "GB"                               # iw reg set (no raspi-config here)
    assert (r.tmp / "state" / "country").read_text().strip() == "GB"


def test_join_wrong_password_brings_the_hotspot_back_with_an_error(rig):
    r = rig(grace=1).start()
    r.sys.router("Home")
    r.until("hotspot")
    r.daemon.pstate.submit(request("Home", password="wrong-password"))
    r.daemon.step()
    assert r.daemon.state == "hotspot" and r.sys.hotspot_up and r.portal.running
    assert r.ns.NFT_TABLE in r.sys.nft_tables
    assert r.daemon.pstate.last_error == "Couldn't join Home — check the password and try again"
    assert r.daemon.pstate.last_ssid == "Home"
    assert r.status()["last_error"].startswith("Couldn't join Home")
    assert r.sys.profile_named("Home") is None                 # the half-made profile is gone
    assert len(r.sys.profiles) == 1                            # only the hotspot


def test_join_unknown_network_says_so(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    r.daemon.pstate.submit(request("Nowhere", hidden=True))
    r.daemon.step()
    assert r.daemon.state == "hotspot"
    assert "Couldn't find a network called Nowhere" in r.daemon.pstate.last_error
    assert r.sys.profile_named("Nowhere") is None


def test_error_is_cleared_by_a_later_success(rig):
    r = rig(grace=1).start()
    r.sys.router("Home")
    r.until("hotspot")
    r.daemon.pstate.submit(request("Home", password="wrong-password"))
    r.daemon.step()
    r.daemon.pstate.submit(request("Home"))
    r.until("online")
    assert r.daemon.pstate.last_error == "" and r.status()["last_error"] is None


def test_join_hidden_network(rig):
    r = rig(grace=1).start()
    r.sys.router("Secret", hidden=True)
    r.until("hotspot")
    assert r.daemon.pstate.networks == []                      # hidden names are not listed
    r.daemon.pstate.submit(request("Secret", hidden=True))
    r.until("online")
    add = [c for c in r.sys.commands("nmcli", "connection", "add") if "save" not in c][0]
    assert add[add.index("802-11-wireless.hidden") + 1] == "yes"
    assert r.sys.find("rescan", "ssid", "Secret")              # looked for it by name first


def test_join_open_network_ignores_a_password(rig):
    r = rig(grace=1).start()
    r.sys.router("Cafe", psk=None)
    r.until("hotspot")
    r.daemon.pstate.submit(request("Cafe", password="whatever-typed"))
    r.until("online")
    add = [c for c in r.sys.commands("nmcli", "connection", "add") if "save" not in c][0]
    assert not any("security" in word for word in add)


def test_join_wpa3_only_network_uses_sae(rig):
    r = rig(grace=1).start()
    r.sys.router("Modern", security="WPA3")
    r.until("hotspot")
    r.daemon.pstate.submit(request("Modern"))
    r.until("online")
    add = [c for c in r.sys.commands("nmcli", "connection", "add") if "save" not in c][0]
    assert add[add.index("802-11-wireless-security.key-mgmt") + 1] == "sae"


def test_join_keeps_an_older_profile_until_the_new_one_works(rig):
    r = rig(grace=1).start()
    r.sys.router("Home", psk="new-password-1")
    old = r.sys.add_profile("Home", psk="old-password-0")      # the router's password was changed
    r.until("hotspot")
    r.daemon.pstate.submit(request("Home", password="typo-password"))
    r.daemon.step()
    assert old in r.sys.profiles and len(r.sys.profiles) == 2  # old one untouched, new one removed
    r.daemon.pstate.submit(request("Home", password="new-password-1"))
    r.until("online")
    homes = [p for p in r.sys.profiles.values() if p["ssid"] == "Home"]
    assert len(homes) == 1 and homes[0]["psk"] == "new-password-1"


def test_passwords_never_reach_the_log_or_the_status_file(rig, capsys):
    r = rig(grace=1).start()
    r.sys.router("Home")
    r.until("hotspot")
    r.daemon.pstate.submit(request("Home", password="wrong-SECRET-pw"))
    r.daemon.step()
    r.daemon.pstate.submit(request("Home", password="correct-horse"))
    r.until("online")
    out = capsys.readouterr().out
    assert "joining \"Home\"" in out and "joined \"Home\"" in out
    for secret in ("wrong-SECRET-pw", "correct-horse", "meshconsole\n"):
        assert secret not in out
        assert secret not in (r.tmp / "status.json").read_text()


def test_commands_are_argument_lists_with_hostile_names_passed_verbatim(rig):
    r = rig(grace=1).start()
    evil = "$(reboot);`id` 'x' \"y\""
    r.sys.router(evil)
    r.until("hotspot")
    r.daemon.pstate.submit(request(evil))
    r.until("online")
    add = [c for c in r.sys.commands("nmcli", "connection", "add") if "save" not in c][0]
    assert add[add.index("ssid") + 1] == evil
    assert all(isinstance(arg, str) for call in r.sys.calls for arg in call)


# ── country ──────────────────────────────────────────────────────────────────

def test_country_goes_through_raspi_config_when_present(rig):
    r = rig(grace=1, raspi=True).start()
    r.sys.router("Home")
    r.until("hotspot")
    r.daemon.pstate.submit(request("Home", country="DE"))
    r.until("online")
    assert [str(r.tmp / "raspi-config"), "nonint", "do_wifi_country", "DE"] in r.sys.calls
    assert r.sys.persisted_country == "DE"
    assert not r.sys.commands("iw", "reg", "set")


def test_saved_country_is_applied_at_start_and_offered_on_the_page(rig):
    r = rig(conf="WIFI_COUNTRY=nl\n").start()
    assert ["iw", "reg", "set", "NL"] in r.sys.calls
    assert r.daemon.pstate.country == "NL"


def test_country_chosen_on_the_portal_is_remembered_across_restarts(rig):
    r = rig(grace=1).start()
    r.sys.router("Home")
    r.until("hotspot")
    r.daemon.pstate.submit(request("Home", country="FR"))
    r.until("online")
    again = rig(grace=1).start()
    assert again.daemon.pstate.country == "FR"
    assert ["iw", "reg", "set", "FR"] in again.sys.calls


def test_country_already_active_in_the_kernel_is_offered(rig):
    r = rig()
    r.sys.country = "US"
    r.start()
    assert r.daemon.pstate.country == "US"
    assert not r.sys.commands("iw", "reg", "set")


def test_country_preselection_order(ns):
    assert ns.choose_country("de", "en-GB,en;q=0.9", "US") == "DE"       # ?cc= first
    assert ns.choose_country("", "en-GB,en;q=0.9", "US") == "GB"         # then the browser's region
    assert ns.choose_country("", "en,fr;q=0.8", "US") == "US"            # then the saved one
    assert ns.choose_country("", "", "") == ""                           # else a required choice
    assert ns.choose_country("zz", "", "") == ""                         # not a country we list
    assert ns.choose_country("", "zh-Hans-CN", "") == "CN"
    assert ns.choose_country("", "es-419, en-XX", "") == ""
    assert ns.choose_country("LI", "", "LI") == "LI"                     # saved but not in the list


# ── losing the network later ─────────────────────────────────────────────────

def test_network_lost_starts_the_hotspot_only_after_the_delay(rig):
    r = rig(grace=45, loss=120).start()
    r.sys.wifi = {"state": 100, "connection": "Home", "ip4": ["192.168.1.50/24"]}
    r.run_for(10)
    assert r.daemon.state == "online"
    r.sys.wifi = {"state": 30, "connection": "", "ip4": []}    # router switched off
    r.run_for(110)
    assert r.daemon.state == "online" and not r.sys.hotspot_up
    r.run_for(20)
    assert r.daemon.state == "hotspot" and r.sys.hotspot_up


def test_a_short_outage_does_not_start_the_hotspot(rig):
    r = rig(grace=45, loss=120).start()
    r.sys.wifi = {"state": 100, "connection": "Home", "ip4": ["192.168.1.50/24"]}
    r.run_for(10)
    r.sys.wifi = {"state": 30, "connection": "", "ip4": []}
    r.run_for(60)
    r.sys.wifi = {"state": 100, "connection": "Home", "ip4": ["192.168.1.50/24"]}
    r.run_for(300)
    assert r.daemon.state == "online"
    assert not r.sys.commands("nmcli", "connection", "add")
    r.sys.wifi = {"state": 30, "connection": "", "ip4": []}    # a second outage starts counting afresh
    r.run_for(100)
    assert r.daemon.state == "online"


def test_ethernet_appearing_stops_the_hotspot(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    r.sys.ethernet = {"state": 100, "ip4": ["192.168.1.9/24"]}
    r.run_for(6)
    assert r.daemon.state == "online"
    assert not r.sys.hotspot_up and not r.sys.nft_tables and not r.portal.running
    assert r.sys.profile_named("meshconsole-setup") is None


# ── retrying saved networks while the hotspot is idle ────────────────────────

def lost_home_rig(rig, **timers):
    """Joined to Home earlier; the router is now off and the hotspot is up."""
    r = rig(grace=1, **timers).start()
    r.sys.add_profile("Home")
    r.until("hotspot")
    return r


def test_no_retry_without_saved_networks(rig):
    r = rig(grace=1, retry=300).start()
    r.until("hotspot")
    starts = r.portal.starts
    r.run_for(1000)
    assert r.portal.starts == starts and r.sys.hotspot_up     # the hotspot never flapped


def test_retry_heals_when_the_router_comes_back(rig):
    r = lost_home_rig(rig, retry=300)
    r.run_for(200)
    r.sys.router("Home")                                       # power is back
    assert r.daemon.state == "hotspot"
    r.run_for(120)
    assert r.daemon.state == "online" and r.sys.wifi["connection"] == "Home"
    assert not r.sys.nft_tables and not r.portal.running
    assert r.sys.find("device", "connect", "wlan0")


def test_retry_with_the_router_still_off_returns_to_the_hotspot_and_refreshes_the_list(rig):
    r = lost_home_rig(rig, retry=300)
    r.sys.router("Neighbour", signal=30)
    starts = r.portal.starts
    r.run_for(320)
    assert r.daemon.state == "hotspot" and r.sys.hotspot_up
    assert r.portal.starts == starts + 1                       # paused once, came back
    assert [n["ssid"] for n in r.daemon.pstate.networks] == ["Neighbour"]
    assert not r.sys.find("device", "connect", "wlan0")        # nothing worth trying


def test_never_retries_while_a_client_is_associated(rig):
    r = lost_home_rig(rig, retry=300)
    r.sys.router("Home")
    r.sys.stations = 1                                         # a phone is on the hotspot
    starts = r.portal.starts
    r.run_for(2000)
    assert r.daemon.state == "hotspot" and r.portal.starts == starts
    r.sys.stations = 0                                         # it left
    r.run_for(120)
    assert r.daemon.state == "online"


def test_never_retries_while_the_portal_is_in_use(rig):
    r = lost_home_rig(rig, retry=300, portal_idle=120)
    r.sys.router("Home")
    r.sys.station_dump_ok = False                              # the driver cannot list clients
    starts = r.portal.starts
    for _ in range(900):                                       # someone keeps loading the page
        r.daemon.pstate.last_seen = r.clock.now
        r.daemon.step()
        r.clock.advance(1)
    assert r.daemon.state == "hotspot" and r.portal.starts == starts
    r.run_for(400)                                             # they stopped
    assert r.daemon.state == "online"


def test_retry_tries_hidden_saved_networks_too(rig):
    r = rig(grace=1, retry=300).start()
    r.sys.add_profile("Secret", hidden=True)
    r.until("hotspot")
    r.sys.router("Secret", hidden=True)
    r.run_for(320)
    assert r.daemon.state == "online"


# ── rescan from the page ─────────────────────────────────────────────────────

def test_rescan_while_the_hotspot_is_up(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    r.sys.router("Late", signal=55)
    r.daemon.rescan_while_ap()
    assert [n["ssid"] for n in r.daemon.pstate.networks] == ["Late"]   # and not our own hotspot


def test_rescan_falls_back_to_iw_when_networkmanager_refuses(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    r.sys.scan_in_ap_mode = False
    r.sys.router("Late", signal=55)
    r.daemon.rescan_while_ap()
    assert r.sys.find("iw", "scan", "ap-force")
    assert [n["ssid"] for n in r.daemon.pstate.networks] == ["Late"]


def test_rescan_keeps_the_old_list_when_no_scan_is_possible(rig):
    r = rig(grace=1).start()
    r.sys.router("Home")
    r.until("hotspot")
    r.sys.scan_in_ap_mode = r.sys.iw_ap_force = False
    r.sys.router("Late")
    r.daemon.rescan_while_ap()
    assert [n["ssid"] for n in r.daemon.pstate.networks] == ["Home"]


# ── shutting down ────────────────────────────────────────────────────────────

def test_cleanup_removes_everything(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    r.daemon.cleanup()
    assert not r.sys.nft_tables and not r.sys.hotspot_up and not r.portal.running
    assert r.sys.profile_named("meshconsole-setup") is None
    assert r.status()["state"] == "stopped"


def test_status_file_is_valid_json_and_world_readable(rig):
    r = rig(grace=1).start()
    r.until("hotspot")
    path = r.tmp / "status.json"
    data = json.loads(path.read_text())
    assert set(data) >= {"state", "ssid", "since", "last_error"}
    assert path.stat().st_mode & 0o777 == 0o644
