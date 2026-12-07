"""The first-boot script, run for real in a throwaway Debian 13 container.

Each test builds a scratch root tree (boot partition, /etc/meshconsole, ...),
runs files/meshconsole-firstboot against it inside debian:trixie-slim with no
network, and inspects what it wrote.  usermod/chpasswd are the container's
real ones; systemctl, raspi-config, iw, rfkill, hostname and ssh-keygen are
fakes that record how they were called.
"""
import configparser
import json
import pathlib
import shutil
import subprocess

import pytest

FILES = pathlib.Path(__file__).resolve().parent.parent / "files"
IMAGE = "debian:trixie-slim"
FAKES = ("systemctl", "raspi-config", "iw", "rfkill", "hostname", "ssh-keygen")


def docker_ready():
    if shutil.which("docker") is None:
        return False
    try:
        done = subprocess.run(["docker", "image", "inspect", IMAGE], capture_output=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return done.returncode == 0


pytestmark = pytest.mark.skipif(not docker_ready(), reason="needs Docker and the %s image" % IMAGE)

INSIDE = r"""
set -u
useradd -m -u 1000 -s /usr/sbin/nologin "${FIRST_USER:-pi}"
groupadd -r meshconsole
chown root:meshconsole /t/root/etc/meshconsole/config.ini
export PATH=/t/fakebin:$PATH MESHCONSOLE_FIRSTBOOT_ROOT=/t/root
for run in $(seq 1 "${RUNS:-1}"); do
    bash /src/meshconsole-firstboot >> /t/out.log 2>&1
    echo "rc=$?" >> /t/out.log
    if [ -n "${BETWEEN:-}" ] && [ "$run" -lt "${RUNS:-1}" ]; then sh -c "$BETWEEN"; fi
done
{
    u="${FIRST_USER:-pi}"
    echo "shell=$(getent passwd "$u" | cut -d: -f7)"
    echo "groups=$(id -nG "$u")"
    h="$(getent shadow "$u" | cut -d: -f2)"
    echo "hash_prefix=$(printf '%s' "$h" | cut -c1-3)"
    echo "hash_ok=$(perl -e 'print((crypt($ARGV[0], $ARGV[1]) eq $ARGV[1]) ? "yes" : "no")' "${EXPECT_PW:-}" "$h")"
    for f in etc/NetworkManager/system-connections/meshconsole-wifi.nmconnection etc/meshconsole/netsetup.conf \
             etc/meshconsole/config.ini etc/issue.d/meshconsole.issue; do
        [ -e "/t/root/$f" ] && echo "mode:$f=$(stat -c '%a %U:%G' "/t/root/$f")"
    done
} > /t/facts.txt
chmod -R a+rX /t
"""


class Box:
    def __init__(self, tmp_path):
        self.t = tmp_path
        self.root = tmp_path / "root"
        (self.root / "boot/firmware").mkdir(parents=True)
        (self.root / "etc/meshconsole").mkdir(parents=True)
        (self.root / "etc/ssh/sshd_config.d").mkdir(parents=True)
        (self.root / "var/lib/NetworkManager").mkdir(parents=True)
        (self.root / "var/lib/meshconsole").mkdir(parents=True)
        shutil.copy(FILES / "config.ini", self.root / "etc/meshconsole/config.ini")
        shutil.copy(FILES / "meshconsole.txt", self.settings)
        (self.root / "var/lib/NetworkManager/NetworkManager.state").write_text("[main]\nWirelessEnabled=false\n")
        (self.root / "etc/hosts").write_text("127.0.0.1\tlocalhost\n127.0.1.1\t\tmeshconsole\n")
        (self.root / "etc/hostname").write_text("meshconsole\n")
        (self.root / "etc/ssh/sshd_config.d/rename_user.conf").write_text("Banner /x\n")
        (self.root / "boot/firmware/user-data").write_text("#cloud-config\n#hostname: raspberrypi\n")
        fakebin = tmp_path / "fakebin"
        fakebin.mkdir()
        for name in FAKES:
            tool = fakebin / name
            tool.write_text('#!/bin/sh\necho "%s $*" >> /t/calls.log\n' % name)
            tool.chmod(0o755)

    @property
    def settings(self):
        return self.root / "boot/firmware/meshconsole.txt"

    def set(self, crlf=False, bom=False, **values):
        """Fill in the shipped template the way a user would."""
        lines = self.settings.read_text(encoding="utf-8").split("\n")
        for key, value in values.items():
            for index, line in enumerate(lines):
                if line.startswith(key + "=") or line.startswith("#" + key + "="):
                    lines[index] = "%s=%s" % (key, value)
                    break
            else:
                raise AssertionError("%s is not in the meshconsole.txt template" % key)
        text = ("\r\n" if crlf else "\n").join(lines)
        self.settings.write_bytes((b"\xef\xbb\xbf" if bom else b"") + text.encode("utf-8"))

    def run(self, runs=1, expect_pw="", first_user="pi", between="", without=()):
        for name in without:
            (self.t / "fakebin" / name).unlink()
        done = subprocess.run(
            ["docker", "run", "--rm", "--network", "none",
             "-e", "RUNS=%d" % runs, "-e", "EXPECT_PW=" + expect_pw, "-e", "FIRST_USER=" + first_user,
             "-e", "BETWEEN=" + between,
             "-v", "%s:/t" % self.t, "-v", "%s:/src:ro" % FILES, IMAGE, "bash", "-c", INSIDE],
            capture_output=True, text=True, timeout=180)
        assert done.returncode == 0, done.stderr
        self.out = (self.t / "out.log").read_text()
        assert self.out.count("rc=0") == runs, self.out
        self.facts = dict(line.split("=", 1) for line in (self.t / "facts.txt").read_text().splitlines())
        calls = self.t / "calls.log"
        self.calls = calls.read_text().splitlines() if calls.exists() else []
        return self

    def config(self):
        parser = configparser.ConfigParser(interpolation=None)     # exactly how MeshConsole reads it
        parser.read(self.root / "etc/meshconsole/config.ini", encoding="utf-8")
        return parser

    def keyfile(self):
        path = self.root / "etc/NetworkManager/system-connections/meshconsole-wifi.nmconnection"
        return parse_keyfile(path.read_text(encoding="utf-8")) if path.exists() else None

    def netsetup_conf(self):
        path = self.root / "etc/meshconsole/netsetup.conf"
        if not path.exists():
            return {}
        return dict(line.split("=", 1) for line in path.read_text().splitlines())

    def setting_line(self, key):
        for line in self.settings.read_bytes().decode("utf-8-sig").splitlines():
            if line.startswith(key + "="):
                return line
        return None


def parse_keyfile(text):
    """Read a NetworkManager keyfile the way GLib's GKeyFile does (values only)."""
    data, section = {}, None
    for line in text.splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        if line.startswith("["):
            section = line.strip()[1:-1]
            data[section] = {}
            continue
        key, _, raw = line.partition("=")
        value, i = [], 0
        while i < len(raw):
            if raw[i] == "\\" and i + 1 < len(raw):
                value.append({"s": " ", "n": "\n", "t": "\t", "r": "\r", "\\": "\\"}[raw[i + 1]])
                i += 2
            else:
                value.append(raw[i])
                i += 1
        data[section][key] = "".join(value)
    return data


def ssid_of(keyfile):
    """NetworkManager's byte-list form of an SSID -> text."""
    return bytes(int(n) for n in keyfile["wifi"]["ssid"].split(";") if n).decode("utf-8")


@pytest.fixture
def box(tmp_path):
    return Box(tmp_path)


# ── nothing set ──────────────────────────────────────────────────────────────

def test_untouched_settings_file_changes_nothing_but_the_login_screen_note(box):
    box.run()
    cfg = box.config()
    assert cfg["Security"]["auth_password"] == ""               # no generated password any more
    assert cfg["Security"]["first_run_setup"] == "true"
    assert cfg["Web"]["port"] == "80" and cfg["Database"]["max_age_days"] == "30"
    assert not (box.root / "boot/firmware/meshconsole-password.txt").exists()
    assert box.keyfile() is None and box.netsetup_conf() == {}
    assert box.calls == []                                       # no SSH, no hostname, no country
    assert box.facts["shell"] == "/usr/sbin/nologin" and box.facts["hash_prefix"] in ("!", "!*", "*")
    assert (box.root / "etc/hostname").read_text() == "meshconsole\n"
    assert (box.root / "etc/meshconsole/.firstboot-done").exists()
    assert box.facts["mode:etc/meshconsole/config.ini"] == "640 root:meshconsole"
    issue = (box.root / "etc/issue.d/meshconsole.issue").read_text()
    assert "http://\\n.local/" in issue and '"MeshConsole-Setup" (password: meshconsole)' in issue


def test_missing_settings_file_is_fine(box):
    box.settings.unlink()
    box.run(runs=2)
    assert box.config()["Security"]["auth_password"] == ""
    assert (box.root / "etc/meshconsole/.firstboot-done").exists()


# ── Wi-Fi pre-seed ───────────────────────────────────────────────────────────

AWKWARD_SSID = 'Café; "Net" \\ 5G #1=x'
AWKWARD_PSK = 'p\\ss;w#rd "q" =x% \'z\''


def test_wifi_keyfile_for_awkward_names_and_passwords(box):
    box.set(WIFI_SSID=AWKWARD_SSID, WIFI_PASSWORD=AWKWARD_PSK, WIFI_COUNTRY="gb")
    box.run()
    kf = box.keyfile()
    assert ssid_of(kf) == AWKWARD_SSID
    assert kf["wifi-security"] == {"key-mgmt": "wpa-psk", "psk": AWKWARD_PSK}
    assert kf["connection"]["type"] == "wifi" and kf["connection"]["autoconnect"] == "true"
    assert kf["connection"]["id"] == "meshconsole-wifi" and len(kf["connection"]["uuid"]) == 36
    assert kf["wifi"]["mode"] == "infrastructure" and kf["ipv4"]["method"] == "auto"
    assert box.facts["mode:etc/NetworkManager/system-connections/meshconsole-wifi.nmconnection"] == "600 root:root"
    # country: through raspi-config, and remembered for the setup daemon
    assert "raspi-config nonint do_wifi_country GB" in box.calls
    assert box.netsetup_conf() == {"WIFI_COUNTRY": "GB"}
    assert box.facts["mode:etc/meshconsole/netsetup.conf"] == "600 root:root"
    # Wi-Fi is switched on for NetworkManager, which starts after this script
    assert "WirelessEnabled=true" in (box.root / "var/lib/NetworkManager/NetworkManager.state").read_text()
    assert "rfkill unblock wifi" in box.calls
    # the password is gone from the FAT partition, the name stays
    assert box.setting_line("WIFI_PASSWORD") == "WIFI_PASSWORD="
    assert box.setting_line("WIFI_SSID") == "WIFI_SSID=" + AWKWARD_SSID
    assert AWKWARD_PSK not in box.settings.read_text(encoding="utf-8-sig")
    assert AWKWARD_PSK not in box.out


def test_open_wifi_network_has_no_security_section(box):
    box.set(WIFI_SSID="Village Hall")
    box.run()
    kf = box.keyfile()
    assert ssid_of(kf) == "Village Hall" and "wifi-security" not in kf
    assert not any(call.startswith("raspi-config") for call in box.calls)     # no country given


def test_wifi_country_without_raspi_config_uses_iw(box):
    box.set(WIFI_COUNTRY="DE")
    box.run(without=("raspi-config",))
    assert "iw reg set DE" in box.calls
    assert box.netsetup_conf() == {"WIFI_COUNTRY": "DE"}
    assert box.keyfile() is None                                              # country alone: no profile


@pytest.mark.parametrize("values", [
    dict(WIFI_SSID="x" * 33, WIFI_PASSWORD="goodpassword"),
    dict(WIFI_SSID="ж" * 17, WIFI_PASSWORD="goodpassword"),                   # 34 bytes
    dict(WIFI_SSID="Home", WIFI_PASSWORD="short"),
    dict(WIFI_SSID="Home", WIFI_PASSWORD="x" * 64),
])
def test_invalid_wifi_settings_are_skipped_and_still_blanked(box, values):
    box.set(WIFI_COUNTRY="Britain", **values)
    box.run()
    assert box.keyfile() is None
    assert "Wi-Fi not pre-set" in box.out and "WIFI_COUNTRY must be a two-letter code" in box.out
    assert box.setting_line("WIFI_PASSWORD") == "WIFI_PASSWORD="
    assert box.netsetup_conf() == {}


def test_windows_line_endings_and_byte_order_mark(box):
    lines = ["WIFI_SSID=Home Net  ", "WIFI_PASSWORD=pass word 1", "  WIFI_COUNTRY = us",
             "WEB_PASSWORD=abc%def", "SSH_PASSWORD=", "#WEB_PORT=9999"]
    box.settings.write_bytes(b"\xef\xbb\xbf" + "\r\n".join(lines).encode("utf-8") + b"\r\n")
    box.run()
    kf = box.keyfile()
    assert ssid_of(kf) == "Home Net"                    # no stray CR, no trailing blanks
    assert kf["wifi-security"]["psk"] == "pass word 1"
    assert "raspi-config nonint do_wifi_country US" in box.calls
    assert box.config()["Security"]["auth_password"] == "abc%def"
    assert box.config()["Web"]["port"] == "80"          # the commented line is ignored
    raw = box.settings.read_bytes()
    assert raw.startswith(b"\xef\xbb\xbfWIFI_SSID=Home Net")
    assert b"pass word 1" not in raw and b"abc%def" not in raw


def test_bom_directly_before_a_password_line_is_still_blanked(box):
    box.settings.write_bytes(b"\xef\xbb\xbfWEB_PASSWORD=first-line-secret\r\n")
    box.run()
    assert box.config()["Security"]["auth_password"] == "first-line-secret"
    assert b"first-line-secret" not in box.settings.read_bytes()


# ── dashboard settings ───────────────────────────────────────────────────────

@pytest.mark.parametrize("password", [
    "100% sure",
    "#starts-with-hash",
    ";starts-with-semicolon",
    "a=b=c",
    "with  two  spaces",
    "\"double\" and 'single' quotes",
    "back\\slash and &ampersand| pipe /slash",
    "%(interpolation)s %% $HOME `id` $(id)",
    "pässwörd-ünïcode-📡",
])
def test_web_password_is_stored_exactly(box, password):
    box.set(WEB_PASSWORD=password)
    box.run()
    cfg = box.config()
    assert cfg["Security"]["auth_password"] == password
    assert cfg["Security"]["auth_timeout"] == "60" and cfg["Web"]["port"] == "80"   # neighbours intact
    assert box.setting_line("WEB_PASSWORD") == "WEB_PASSWORD="
    assert password not in box.out
    assert box.facts["mode:etc/meshconsole/config.ini"] == "640 root:meshconsole"


def test_web_port_and_retention(box):
    box.set(WEB_PORT="8000", RETENTION_DAYS="0")
    box.run()
    cfg = box.config()
    assert cfg["Web"]["port"] == "8000" and cfg["Database"]["max_age_days"] == "0"
    assert cfg["Logging"]["max_size"] == "5" and cfg["Web"]["trusted_proxies"] == "0"
    assert "http://\\n.local:8000/" in (box.root / "etc/issue.d/meshconsole.issue").read_text()


def test_bad_port_and_retention_are_ignored(box):
    box.set(WEB_PORT="99999", RETENTION_DAYS="forever")
    box.run()
    cfg = box.config()
    assert cfg["Web"]["port"] == "80" and cfg["Database"]["max_age_days"] == "30"


# ── SSH ──────────────────────────────────────────────────────────────────────

def test_ssh_password_gives_pi_a_login_and_enables_ssh(box):
    box.set(SSH_PASSWORD="s3cr:et pass %1")
    box.run(expect_pw="s3cr:et pass %1")
    assert box.facts["shell"] == "/bin/bash"
    assert box.facts["hash_prefix"] == "$6$" and box.facts["hash_ok"] == "yes"
    assert "sudo" in box.facts["groups"].split()
    assert "systemctl enable ssh.service" in box.calls
    assert "systemctl start --no-block ssh.service" in box.calls
    assert "ssh-keygen -A" in box.calls
    assert not (box.root / "etc/ssh/sshd_config.d/rename_user.conf").exists()
    assert box.setting_line("SSH_PASSWORD") == "SSH_PASSWORD="
    assert "s3cr:et" not in box.out and "s3cr:et" not in box.settings.read_text()


def test_ssh_password_goes_to_the_user_raspberry_pi_imager_created(box):
    box.set(SSH_PASSWORD="another-secret")
    box.run(expect_pw="another-secret", first_user="alice")     # Imager renamed "pi"
    assert box.facts["shell"] == "/bin/bash" and box.facts["hash_ok"] == "yes"
    assert 'log in as user "alice"' in box.out


# ── hotspot overrides, hostname ──────────────────────────────────────────────

def test_hotspot_overrides_are_stored_root_only(box):
    box.set(HOTSPOT_SSID="Shed Setup", HOTSPOT_PASSWORD="shed-password")
    box.run()
    assert box.netsetup_conf() == {"HOTSPOT_SSID": "Shed Setup", "HOTSPOT_PASSWORD": "shed-password"}
    assert box.facts["mode:etc/meshconsole/netsetup.conf"] == "600 root:root"
    assert box.setting_line("HOTSPOT_PASSWORD") == "HOTSPOT_PASSWORD="
    issue = (box.root / "etc/issue.d/meshconsole.issue").read_text()
    assert '"Shed Setup" (with the password you chose)' in issue and "shed-password" not in issue


def test_open_hotspot_and_invalid_hotspot_password(box):
    box.set(HOTSPOT_PASSWORD="")
    box.run()
    assert box.netsetup_conf() == {"HOTSPOT_PASSWORD": ""}
    assert "(no password)" in (box.root / "etc/issue.d/meshconsole.issue").read_text()


def test_short_hotspot_password_keeps_the_default(box):
    box.set(HOTSPOT_PASSWORD="short")
    box.run()
    assert box.netsetup_conf() == {} and "keeping the default" in box.out


def test_netsetup_reads_what_firstboot_wrote(box, ns):
    box.set(HOTSPOT_SSID="Shed Setup", HOTSPOT_PASSWORD="shed-password", WIFI_COUNTRY="nl")
    box.run()
    cfg = ns.Config({"MESHCONSOLE_NETSETUP_CONF": str(box.root / "etc/meshconsole/netsetup.conf")})
    assert (cfg.hotspot_ssid, cfg.hotspot_psk, cfg.conf_country) == ("Shed Setup", "shed-password", "NL")


def test_hostname(box):
    box.set(HOSTNAME="Mesh-Shed")
    box.run()
    assert (box.root / "etc/hostname").read_text() == "mesh-shed\n"
    assert "127.0.1.1\tmesh-shed\n" in (box.root / "etc/hosts").read_text()
    assert "hostname mesh-shed" in box.calls


@pytest.mark.parametrize("name", ["my pi", "-shed", "shed_1", "a" * 64, "shed.local"])
def test_invalid_hostname_is_ignored(box, name):
    box.set(HOSTNAME=name)
    box.run()
    assert (box.root / "etc/hostname").read_text() == "meshconsole\n"
    assert not any(call.startswith("hostname") for call in box.calls)


def test_hostname_from_raspberry_pi_imager_wins(box):
    (box.root / "boot/firmware/user-data").write_text("#cloud-config\nhostname: garden-pi\nmanage_etc_hosts: true\n")
    box.set(HOSTNAME="mesh-shed")
    box.run()
    assert (box.root / "etc/hostname").read_text() == "meshconsole\n"     # left for cloud-init to set
    assert "set with Raspberry Pi Imager" in box.out


# ── once only, and safe to run again ─────────────────────────────────────────

def test_second_boot_changes_nothing(box):
    box.set(WIFI_SSID="Home", WIFI_PASSWORD="goodpassword", SSH_PASSWORD="login-secret", WEB_PASSWORD="web-secret")
    box.run(runs=3, expect_pw="login-secret")
    assert box.keyfile()["wifi-security"]["psk"] == "goodpassword"       # not rewritten as an open network
    assert box.config()["Security"]["auth_password"] == "web-secret"
    assert box.facts["hash_ok"] == "yes"
    assert box.calls.count("systemctl enable ssh.service") == 1
    assert box.out.count("first-boot setup finished") == 1


def test_settings_added_after_the_first_boot_are_not_applied_but_secrets_are_erased(box):
    between = "printf 'WIFI_SSID=Late\\nWIFI_PASSWORD=late-secret\\nWEB_PASSWORD=late-web\\n' > /t/root/boot/firmware/meshconsole.txt"
    box.run(runs=2, between=between)
    assert box.keyfile() is None
    assert box.config()["Security"]["auth_password"] == ""
    text = box.settings.read_text()
    assert "late-secret" not in text and "late-web" not in text and "WIFI_SSID=Late" in text


def test_ssh_can_be_switched_on_after_the_first_boot(box):
    between = "sed -i 's/^SSH_PASSWORD=.*/SSH_PASSWORD=later-secret/' /t/root/boot/firmware/meshconsole.txt"
    box.run(runs=3, expect_pw="later-secret", between=between)
    assert box.facts["shell"] == "/bin/bash" and box.facts["hash_ok"] == "yes"
    assert "systemctl enable ssh.service" in box.calls
    assert box.setting_line("SSH_PASSWORD") == "SSH_PASSWORD="
    assert "later-secret" not in box.out


# ── forgotten dashboard password ─────────────────────────────────────────────

@pytest.mark.parametrize("flag", ["reset-password", "reset-password.txt"])
def test_reset_password_file_on_the_boot_partition(box, flag):
    box.set(WEB_PASSWORD="forgotten")
    stored = "/t/root/var/lib/meshconsole/.meshconsole_auth"
    between = "echo scrypt-hash > %s; : > /t/root/boot/firmware/%s" % (stored, flag)
    box.run(runs=2, between=between)
    cfg = box.config()
    assert cfg["Security"]["auth_password"] == "" and cfg["Security"]["first_run_setup"] == "true"
    assert not (box.root / "var/lib/meshconsole/.meshconsole_auth").exists()
    assert not (box.root / "boot/firmware" / flag).exists()
    assert "dashboard password reset" in box.out
    assert cfg["Web"]["port"] == "80"


def test_template_mentions_every_setting_and_no_secret(box):
    text = (FILES / "meshconsole.txt").read_text()
    for key in ("WIFI_SSID", "WIFI_PASSWORD", "WIFI_COUNTRY", "SSH_PASSWORD", "WEB_PASSWORD",
                "HOTSPOT_SSID", "HOTSPOT_PASSWORD", "HOSTNAME", "WEB_PORT", "RETENTION_DAYS"):
        assert "\n%s=" % key in text or "\n#%s=" % key in text
    for key in ("WIFI_SSID", "WIFI_PASSWORD", "WIFI_COUNTRY", "SSH_PASSWORD", "WEB_PASSWORD"):
        assert "\n%s=\n" % key in text                   # shipped empty
    assert text.isascii()                                # opens cleanly in any editor
