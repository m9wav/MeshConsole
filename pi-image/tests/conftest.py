"""Shared fixtures for the Pi image tests.

Run with:  python3 -m pytest pi-image/tests -q     (no root, no network)

The Wi-Fi setup daemon (files/meshconsole-netsetup) sends every external
command through one runner.  FakeSystem below is such a runner: a small model
of NetworkManager, nftables, iw and rfkill that answers the way the real tools
do (the output formats were copied from NetworkManager 1.52 on Debian 13).
"""
import importlib.machinery
import importlib.util
import pathlib
import re
import sys
import uuid

import pytest

FILES = pathlib.Path(__file__).resolve().parent.parent / "files"
NETSETUP = FILES / "meshconsole-netsetup"


def load_netsetup():
    loader = importlib.machinery.SourceFileLoader("meshconsole_netsetup", str(NETSETUP))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    sys.dont_write_bytecode = True          # no __pycache__ next to the image files
    loader.exec_module(module)
    return module


@pytest.fixture(scope="session")
def ns():
    return load_netsetup()


def terse(value):
    """Escape a value the way `nmcli -t` does."""
    return str(value).replace("\\", "\\\\").replace(":", "\\:")


class Clock:
    """A clock the tests move by hand; sleeping advances it."""

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def advance(self, seconds):
        self.now += seconds


class FakeSystem:
    """Stands in for nmcli, nft, iw, rfkill and raspi-config."""

    def __init__(self, ns, raspi_config="/usr/bin/raspi-config"):
        self.ns = ns
        self.raspi_config = raspi_config
        self.calls = []                 # every argv, in order
        self.stdin = []                 # (argv, stdin) for commands that were fed input
        self.nm_running = True
        self.wifi_iface = "wlan0"
        self.has_wifi = True
        self.wifi = {"state": 30, "connection": "", "ip4": []}
        self.ethernet = None            # None = no cable; else {"state": 100, "ip4": [...]}
        self.profiles = {}              # uuid -> dict(name, ssid, mode, hidden, psk, key_mgmt, type)
        self.air = {}                   # ssid -> dict(psk, signal, security, hidden)
        self.seen_hidden = set()        # hidden SSIDs a directed scan has revealed
        self.nft_tables = set()
        self.stations = 0
        self.station_dump_ok = True
        self.rfkill_blocked = True
        self.radio_on = False
        self.country = "00"
        self.persisted_country = None   # what raspi-config stored
        self.scan_in_ap_mode = True     # may NetworkManager scan while the hotspot is up?
        self.iw_ap_force = True
        self.fail_hotspot = False
        self.empty_scans = 0            # the next N scans find nothing

    # helpers for the tests
    def router(self, ssid, psk="correct-horse", signal=70, security=None, hidden=False):
        if security is None:
            security = "WPA2" if psk else ""
        self.air[ssid] = {"psk": psk, "signal": signal, "security": security, "hidden": hidden}

    def add_profile(self, ssid, psk="correct-horse", name=None, hidden=False):
        con_uuid = str(uuid.uuid4())
        self.profiles[con_uuid] = {"name": name or ssid, "ssid": ssid, "mode": "infrastructure",
                                   "hidden": hidden, "psk": psk, "key_mgmt": "wpa-psk" if psk else "",
                                   "type": "802-11-wireless"}
        return con_uuid

    def commands(self, *prefix):
        """The recorded calls that start with the given words."""
        return [call for call in self.calls if tuple(call[:len(prefix)]) == prefix]

    def find(self, *words):
        """The recorded calls that contain all the given words."""
        return [call for call in self.calls if all(word in call for word in words)]

    @property
    def hotspot_up(self):
        return self.wifi["connection"] == self.ns.HOTSPOT_CON and self.wifi["state"] == 100

    def profile_named(self, name):
        for con_uuid, profile in self.profiles.items():
            if profile["name"] == name:
                return con_uuid
        return None

    # the runner interface
    def __call__(self, argv, timeout=30, stdin=None):
        argv = [str(a) for a in argv]
        self.calls.append(argv)
        if stdin is not None:
            self.stdin.append((argv, stdin))
        tool = argv[0]
        if tool == "nmcli":
            return self._nmcli(argv[1:])
        if tool == "nft":
            return self._nft(argv[1:], stdin)
        if tool == "iw":
            return self._iw(argv[1:])
        if tool == "rfkill":
            self.rfkill_blocked = False
            return self.ns.Result(0)
        if tool == self.raspi_config:
            self.country = self.persisted_country = argv[-1]
            self.rfkill_blocked, self.radio_on = False, True
            return self.ns.Result(0)
        return self.ns.Result(127, "", "%s: command not found" % tool)

    # nmcli
    def _nmcli(self, args):
        R = self.ns.Result
        fields = ""
        while args and args[0].startswith("-"):
            if args[0] in ("-f", "--wait", "-g"):
                if args[0] == "-f":
                    fields = args[1]
                args = args[2:]
            else:
                args = args[1:]
        if not self.nm_running:
            return R(8, "", "Error: NetworkManager is not running.")
        if args[:1] == ["general"]:
            return R(0, "running\n")
        if args[:2] == ["radio", "wifi"]:
            self.radio_on, self.rfkill_blocked = True, False
            return R(0)
        if args[:2] == ["device", "show"]:
            return R(0, self._device_show())
        if args[:3] == ["device", "wifi", "list"]:
            return self._wifi_list(args)
        if args[:3] == ["device", "wifi", "rescan"]:
            if "ssid" in args:
                self.seen_hidden.add(args[args.index("ssid") + 1])
            return R(0)
        if args[:2] == ["device", "connect"]:
            for con_uuid, profile in self.profiles.items():
                if profile["mode"] == "infrastructure" and self._can_join(profile):
                    return self._activate(con_uuid)
            return R(4, "", "Error: Connection activation failed: no suitable connection.")
        if args[:2] == ["connection", "show"]:
            if len(args) == 2:
                lines = ["%s:%s:%s" % (con_uuid, profile["type"], terse(profile["name"]))
                         for con_uuid, profile in self.profiles.items()]
                lines.append("11111111-2222-3333-4444-555555555555:loopback:lo")
                return R(0, "\n".join(lines) + "\n")
            profile = self.profiles.get(args[-1])
            if profile is None:
                return R(10, "", "Error: %s - no such connection profile." % args[-1])
            return R(0, "802-11-wireless.ssid:%s\n802-11-wireless.mode:%s\n802-11-wireless.hidden:%s\n"
                        % (terse(profile["ssid"]), profile["mode"], "yes" if profile["hidden"] else "no"))
        if args[:2] == ["connection", "add"]:
            return self._add(args[2:])
        if args[:2] == ["connection", "up"]:
            con_uuid = self._lookup(args[2], args[3])
            if con_uuid is None:
                return R(10, "", "Error: unknown connection '%s'." % args[3])
            return self._activate(con_uuid)
        if args[:2] == ["connection", "down"]:
            con_uuid = self._lookup(args[2], args[3])
            if con_uuid is None or self.wifi["connection"] != self.profiles[con_uuid]["name"]:
                return R(10, "", "Error: '%s' is not an active connection." % args[3])
            self.wifi = {"state": 30, "connection": "", "ip4": []}
            return R(0)
        if args[:2] == ["connection", "delete"]:
            con_uuid = self._lookup(args[2], args[3])
            if con_uuid is None:
                return R(10, "", "Error: unknown connection '%s'." % args[3])
            if self.wifi["connection"] == self.profiles[con_uuid]["name"]:
                self.wifi = {"state": 30, "connection": "", "ip4": []}
            del self.profiles[con_uuid]
            return R(0)
        raise AssertionError("FakeSystem: unexpected nmcli %r" % (args,))

    def _lookup(self, kind, value):
        if kind == "uuid":
            return value if value in self.profiles else None
        return self.profile_named(value)

    def _device_show(self):
        blocks = ["GENERAL.DEVICE:lo\nGENERAL.TYPE:loopback\nGENERAL.STATE:100 (connected (externally))\n"
                  "GENERAL.CONNECTION:lo\nIP4.ADDRESS[1]:127.0.0.1/8\n"]
        if self.has_wifi:
            names = {20: "unavailable", 30: "disconnected", 50: "connecting (configuring)", 100: "connected"}
            state = 20 if (self.rfkill_blocked or not self.radio_on) else self.wifi["state"]
            block = ("GENERAL.DEVICE:%s\nGENERAL.TYPE:wifi\nGENERAL.STATE:%d (%s)\nGENERAL.CONNECTION:%s\n"
                     % (self.wifi_iface, state, names[state], terse(self.wifi["connection"])))
            for index, addr in enumerate(self.wifi["ip4"], 1):
                block += "IP4.ADDRESS[%d]:%s\n" % (index, addr)
            blocks.append(block)
            blocks.append("GENERAL.DEVICE:p2p-dev-%s\nGENERAL.TYPE:wifi-p2p\nGENERAL.STATE:30 (disconnected)\n"
                          "GENERAL.CONNECTION:\n" % self.wifi_iface)
        if self.ethernet is not None:
            block = ("GENERAL.DEVICE:eth0\nGENERAL.TYPE:ethernet\nGENERAL.STATE:%d (%s)\n"
                     "GENERAL.CONNECTION:%s\n"
                     % (self.ethernet["state"], "connected" if self.ethernet["state"] == 100 else "unavailable",
                        "Wired connection 1" if self.ethernet["state"] == 100 else ""))
            for index, addr in enumerate(self.ethernet.get("ip4", []), 1):
                block += "IP4.ADDRESS[%d]:%s\n" % (index, addr)
            blocks.append(block)
        return "\n".join(blocks)

    def _wifi_list(self, args):
        R = self.ns.Result
        rescan = "yes" in args[args.index("--rescan"):] if "--rescan" in args else False
        if rescan and self.hotspot_up and not self.scan_in_ap_mode:
            return R(1, "", "Error: Scanning not allowed while unavailable or activating.")
        if rescan and self.empty_scans > 0:
            self.empty_scans -= 1
            return R(0, "")
        lines = []
        for ssid, net in self.air.items():
            shown = "" if net["hidden"] and ssid not in self.seen_hidden else ssid
            lines.append("%s:%d:%s" % (terse(shown), net["signal"], net["security"]))
        if self.hotspot_up:
            lines.append("%s:0:WPA2" % terse(self.profiles[self.profile_named(self.ns.HOTSPOT_CON)]["ssid"]))
        return R(0, "\n".join(lines) + ("\n" if lines else ""))

    def _add(self, args):
        R = self.ns.Result
        if args[:2] == ["save", "no"]:
            args = args[2:]
        pairs = dict(zip(args[0::2], args[1::2]))
        assert len(args) % 2 == 0, "nmcli connection add: odd argument list %r" % (args,)
        name = pairs["con-name"]
        if self.profile_named(name) is not None and pairs.get("802-11-wireless.mode") == "ap":
            return R(1, "", "Error: a profile called %s exists." % name)
        con_uuid = str(uuid.uuid4())
        self.profiles[con_uuid] = {
            "name": name, "ssid": pairs["ssid"], "type": "802-11-wireless",
            "mode": pairs.get("802-11-wireless.mode", "infrastructure"),
            "hidden": pairs.get("802-11-wireless.hidden") == "yes",
            "psk": pairs.get("802-11-wireless-security.psk", ""),
            "key_mgmt": pairs.get("802-11-wireless-security.key-mgmt", ""),
            "settings": pairs,
        }
        return R(0, "Connection '%s' (%s) successfully added.\n" % (name, con_uuid))

    def _can_join(self, profile):
        net = self.air.get(profile["ssid"])
        if net is None:
            return False
        if net["hidden"] and not profile["hidden"]:
            return False    # only profiles marked hidden are tried without seeing the name
        return (net["psk"] or "") == profile["psk"]

    def _activate(self, con_uuid):
        R = self.ns.Result
        profile = self.profiles[con_uuid]
        if self.rfkill_blocked or not self.radio_on:
            return R(4, "", "Error: Connection activation failed: device is unavailable.")
        if profile["mode"] == "ap":
            if self.fail_hotspot:
                return R(4, "", "Error: Connection activation failed: AP mode not supported.")
            self.wifi = {"state": 100, "connection": profile["name"], "ip4": [self.ns.HOTSPOT_ADDR + "/24"]}
            return R(0, "Connection successfully activated\n")
        net = self.air.get(profile["ssid"])
        if net is None:
            self.wifi = {"state": 30, "connection": "", "ip4": []}
            return R(4, "", "Error: Connection activation failed: The Wi-Fi network could not be found\n")
        if (net["psk"] or "") != profile["psk"]:
            self.wifi = {"state": 30, "connection": "", "ip4": []}
            return R(4, "Passwords or encryption keys are required to access the wireless network '%s'.\n"
                        % profile["ssid"],
                     "Error: Connection activation failed: Secrets were required, but not provided\n")
        self.wifi = {"state": 100, "connection": profile["name"], "ip4": ["192.168.1.50/24"]}
        return R(0, "Connection successfully activated\n")

    # nft
    def _nft(self, args, stdin):
        R = self.ns.Result
        if args == ["-f", "-"]:
            for name in re.findall(r"^table ip (\w+) \{", stdin or "", re.M):
                self.nft_tables.add(name)
            return R(0)
        if args[:3] == ["delete", "table", "ip"]:
            if args[3] not in self.nft_tables:
                return R(1, "", "Error: No such file or directory")
            self.nft_tables.discard(args[3])
            return R(0)
        raise AssertionError("FakeSystem: unexpected nft %r" % (args,))

    # iw
    def _iw(self, args):
        R = self.ns.Result
        if args[:2] == ["reg", "get"]:
            return R(0, "global\ncountry %s: DFS-UNSET\n\t(2402 - 2472 @ 40), (6, 20), (N/A)\n" % self.country)
        if args[:2] == ["reg", "set"]:
            self.country = args[2]
            return R(0)
        if args[:1] == ["dev"] and args[2:] == ["station", "dump"]:
            if not self.station_dump_ok:
                return R(161, "", "command failed: Operation not supported (-95)")
            return R(0, "".join("Station 02:00:00:00:0%d:00 (on %s)\n\tinactive time:\t10 ms\n" % (i, args[1])
                                for i in range(self.stations)))
        if args[:1] == ["dev"] and args[2:] == ["scan", "ap-force"]:
            if not self.iw_ap_force:
                return R(161, "", "command failed: Operation not supported (-95)")
            out = ""
            for index, (ssid, net) in enumerate(self.air.items()):
                out += ("BSS 02:00:00:00:%02x:00(on %s)\n\tfreq: 2412.0\n\tcapability: ESS%s ShortSlotTime (0x0411)\n"
                        "\tsignal: %.2f dBm\n\tSSID: %s\n"
                        % (index, args[1], " Privacy" if net["psk"] else "", net["signal"] / 2.0 - 100,
                           "" if net["hidden"] else ssid))
                if net["psk"]:
                    out += "\tRSN:\t * Version: 1\n\t\t * Group cipher: CCMP\n\t\t * Authentication suites: PSK\n"
            return R(0, out)
        raise AssertionError("FakeSystem: unexpected iw %r" % (args,))


class StubPortal:
    """The web server is not needed to test the state machine."""

    def __init__(self):
        self.running = False
        self.starts = 0

    def start(self):
        self.running = True
        self.starts += 1
        return True

    def stop(self):
        self.running = False


class Rig:
    """A daemon wired to the fake system and a hand-moved clock."""

    def __init__(self, ns, tmp_path, conf="", raspi=False, **timers):
        self.ns = ns
        self.tmp = tmp_path
        conf_file = tmp_path / "netsetup.conf"
        conf_file.write_text(conf)
        raspi_path = tmp_path / "raspi-config"
        if raspi:
            raspi_path.write_text("#!/bin/sh\n")
        env = {
            "MESHCONSOLE_NETSETUP_CONF": str(conf_file),
            "MESHCONSOLE_NETSETUP_STATUS": str(tmp_path / "status.json"),
            "MESHCONSOLE_NETSETUP_STATE_DIR": str(tmp_path / "state"),
            "MESHCONSOLE_NETSETUP_APP_CONFIG": str(tmp_path / "config.ini"),
            "MESHCONSOLE_NETSETUP_RASPI_CONFIG": str(raspi_path),
            "MESHCONSOLE_NETSETUP_JOIN_DELAY": "1",
        }
        for key, value in timers.items():
            env["MESHCONSOLE_NETSETUP_" + key.upper()] = str(value)
        self.cfg = ns.Config(env)
        self.clock = Clock()
        self.sys = FakeSystem(ns, raspi_config=str(raspi_path))
        self.net = ns.Net(self.cfg, runner=self.sys, sleep=self.clock.sleep)
        self.portal = StubPortal()
        self.daemon = ns.Daemon(self.cfg, net=self.net, clock=self.clock, sleep=self.clock.sleep,
                                portal=self.portal)

    def start(self):
        assert self.daemon.startup() is True
        return self

    def run_for(self, seconds, step=1.0):
        """Let the daemon run for a while of fake time."""
        end = self.clock.now + seconds
        while self.clock.now < end:
            self.daemon.step()
            self.clock.advance(step)

    def until(self, state, limit=3600):
        end = self.clock.now + limit
        while self.daemon.state != state:
            assert self.clock.now < end, "never reached %s (stuck in %s)" % (state, self.daemon.state)
            self.daemon.step()
            self.clock.advance(1.0)

    def status(self):
        import json
        return json.loads((self.tmp / "status.json").read_text())


@pytest.fixture
def rig(ns, tmp_path):
    def make(**kwargs):
        return Rig(ns, tmp_path, **kwargs)
    return make
