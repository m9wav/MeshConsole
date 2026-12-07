"""The captive portal: pages, form checks, redirects, who may talk to it."""
import http.client
import os
import pathlib
import signal
import subprocess
import sys
import textwrap
import time
import urllib.parse

import pytest

NETS = [
    {"ssid": "HomeNet", "signal": 82, "secure": True, "security": "WPA2"},
    {"ssid": "Cafe", "signal": 40, "secure": False, "security": ""},
]


# ── the page ─────────────────────────────────────────────────────────────────

def test_page_has_everything_the_user_needs(ns):
    page = ns.render_page(NETS, country="GB", scan_age=30)
    assert "<h1>Connect MeshConsole to Wi-Fi</h1>" in page
    assert page.index("HomeNet") < page.index("Cafe")                   # strongest first
    assert 'value="ssid:HomeNet"' in page and 'value="ssid:Cafe"' in page
    assert page.count('class="lock"') == 1                              # only the secured one
    assert 'aria-label="Signal 82%"' in page
    assert "Other network…" in page and 'name="other_ssid"' in page
    assert 'type="password"' in page and 'id="pwt" hidden' in page      # toggle appears with JS only
    assert "<noscript>" in page and 'name="reveal"' in page             # and a fallback without
    assert '<option value="GB" selected>United Kingdom</option>' in page
    assert '<select id="cc" name="country" required>' in page
    assert 'method="post" action="/connect"' in page
    assert ">Connect</button>" in page
    assert 'href="/?rescan=1&amp;cc=GB"' in page
    assert "Use MeshConsole without Wi-Fi → http://10.42.0.1:8080/" in page
    assert 'class="alert"' not in page
    assert "http://" not in page.replace("http://10.42.0.1:8080/", "")  # nothing fetched from elsewhere
    assert "<link" not in page and "src=" not in page                   # one self-contained document


def test_page_without_a_country_requires_a_choice(ns):
    page = ns.render_page(NETS)
    assert '<option value="" selected>Choose your country…</option>' in page
    assert page.count(" selected>") == 1


def test_page_with_no_networks_explains_what_to_do(ns):
    page = ns.render_page([])
    assert "No networks found yet" in page and "Other network…" in page


def test_error_banner_and_previous_choice(ns):
    page = ns.render_page(NETS, country="GB", selected="HomeNet",
                          error=ns.error_text("auth", "HomeNet"))
    assert "Couldn&#x27;t join HomeNet — check the password and try again" in page
    assert 'value="ssid:HomeNet" required checked' in page
    page = ns.render_page(NETS, selected="Elsewhere", error=ns.error_text("notfound", "Elsewhere"))
    assert 'id="net-other" required checked' in page and 'value="Elsewhere"' in page
    assert "Couldn&#x27;t find a network called Elsewhere" in page


@pytest.mark.parametrize("ssid", [
    "<script>alert(1)</script>",
    "\"><img src=x onerror=alert(1)>",
    "' onmouseover='alert(1)",
    "a&b<c>d\"e'f",
    "</style><script>x</script>",
    "📡 Mesh 🚀 Net",
    "ж" * 16,                           # 32 bytes of UTF-8
    "x" * 32,
])
def test_hostile_and_unusual_network_names_are_escaped(ns, ssid):
    nets = ns.tidy_networks([{"ssid": ssid, "signal": 50, "security": "WPA2"}])
    assert [n["ssid"] for n in nets] == [ssid]
    for page in (ns.render_page(nets, selected=ssid, error=ns.error_text("auth", ssid)),
                 ns.render_page([], other_ssid=ssid),
                 ns.render_connecting(ssid, hotspot_ssid=ssid)):
        own = page.replace(ns.PAGE_JS, "")
        assert own.count("<script") <= 1                               # only the page's own script tag
        for raw in ("<script>alert", "<img", "onmouseover='", "onerror=alert(1)>", "<c>"):
            assert raw not in own
        import html as _html
        assert _html.escape(ssid, quote=True) in page


def test_connecting_page_says_exactly_what_happens_next(ns):
    page = ns.render_connecting("HomeNet", "MeshConsole-Setup", "http://meshconsole.local/")
    assert "Connecting to HomeNet…" in page
    assert "<strong>MeshConsole-Setup</strong>) disappears" in page
    assert "Connect your phone or computer to <strong>HomeNet</strong> again" in page
    assert 'href="http://meshconsole.local/"' in page
    assert "reappears within about a minute" in page and "password" in page


# ── form checks ──────────────────────────────────────────────────────────────

def form(**fields):
    base = {"net": "ssid:HomeNet", "password": "hunter2222", "country": "GB"}
    base.update(fields)
    return base


def test_valid_forms(ns):
    req, err = ns.validate_form(form(), NETS)
    assert err == "" and req == {"ssid": "HomeNet", "password": "hunter2222", "hidden": False, "country": "GB"}
    req, _ = ns.validate_form(form(net="other", other_ssid="  Hidden Net  ", password="12345678"), NETS)
    assert req["ssid"] == "Hidden Net" and req["hidden"] is True
    req, _ = ns.validate_form(form(net="", other_ssid="Typed", password=""), NETS)
    assert req["ssid"] == "Typed" and req["password"] == ""           # typed a name, forgot the radio
    req, _ = ns.validate_form(form(net="ssid:Cafe", password="ignored-pw"), NETS)
    assert req["password"] == ""                                       # open network
    req, _ = ns.validate_form(form(password="x" * 63), NETS)
    assert req is not None
    req, _ = ns.validate_form(form(password="ab" * 32), NETS)          # 64 hex digits
    assert req is not None
    req, _ = ns.validate_form(form(net="other", other_ssid="HomeNet"), NETS)
    assert req["hidden"] is False                                      # typed a listed name


@pytest.mark.parametrize("fields, message", [
    (dict(net=""), "Choose a network"),
    (dict(net="other", other_ssid=""), "Type the name"),
    (dict(net="other", other_ssid="   "), "Type the name"),
    (dict(net="ssid:" + "x" * 33), "1 to 32 characters"),
    (dict(net="other", other_ssid="ж" * 17), "1 to 32 characters"),     # 34 bytes
    (dict(net="other", other_ssid="bad\x00name"), "1 to 32 characters"),
    (dict(password="short"), "8 to 63 characters"),
    (dict(password="x" * 64), "8 to 63 characters"),
    (dict(password="line\nbreak12"), "8 to 63 characters"),
    (dict(password=""), "HomeNet needs a password"),
    (dict(country=""), "Choose the country"),
    (dict(country="ZZ"), "Choose the country"),
    (dict(country="gb; rm -rf /"), "Choose the country"),
])
def test_invalid_forms(ns, fields, message):
    req, err = ns.validate_form(form(**fields), NETS)
    assert req is None and message in err


def test_country_is_normalised_and_a_saved_unlisted_one_is_accepted(ns):
    req, _ = ns.validate_form(form(country="gb"), NETS)
    assert req["country"] == "GB"
    req, _ = ns.validate_form(form(country="LI"), NETS, saved_country="LI")
    assert req["country"] == "LI"


def test_ssid_and_password_validators(ns):
    assert ns.valid_ssid("a") and ns.valid_ssid("x" * 32) and ns.valid_ssid("📡" * 8)
    assert not ns.valid_ssid("") and not ns.valid_ssid("x" * 33) and not ns.valid_ssid("📡" * 9)
    assert ns.valid_psk("12345678") and ns.valid_psk("p ss w0rd!") and not ns.valid_psk("1234567")


# ── the web server ───────────────────────────────────────────────────────────

@pytest.fixture
def portal(ns):
    state = ns.PortalState("MeshConsole-Setup")
    state.set_networks(NETS)
    state.hostname = "meshconsole"
    rescans = []
    server = ns.Portal(state, 0, address="127.0.0.1", allowed="127.0.0.0/8",
                       rescan=lambda: rescans.append(1))
    assert server.start()
    server.rescans = rescans
    yield server
    server.stop()


def fetch(portal, method, path, host=None, body=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", portal.port, timeout=5)
    send = {"Host": host if host is not None else "127.0.0.1:%d" % portal.port}
    send.update(headers or {})
    data = None
    if body is not None:
        data = urllib.parse.urlencode(body)
        send["Content-Type"] = "application/x-www-form-urlencoded"
    conn.request(method, path, body=data, headers=send)
    response = conn.getresponse()
    text = response.read().decode("utf-8")
    conn.close()
    return response, text


@pytest.mark.parametrize("host, path", [
    ("captive.apple.com", "/hotspot-detect.html"),
    ("www.apple.com", "/library/test/success.html"),
    ("connectivitycheck.gstatic.com", "/generate_204"),
    ("clients3.google.com", "/generate_204"),
    ("www.google.com", "/gen_204"),
    ("www.msftconnecttest.com", "/connecttest.txt"),
    ("www.msftncsi.com", "/ncsi.txt"),
    ("detectportal.firefox.com", "/success.txt"),
    ("detectportal.firefox.com", "/canonical.html"),
    ("example.org", "/any/page?x=1"),
    ("meshconsole.local", "/"),
    ("", "/"),
])
def test_probes_and_foreign_hosts_are_redirected_to_the_portal(portal, host, path):
    response, text = fetch(portal, "GET", path, host=host)
    assert response.status == 302
    assert response.getheader("Location") == "http://127.0.0.1/"
    assert "Open the setup page" in text                 # never the "Success" a probe hopes for
    assert "Success" not in text


def test_probe_paths_redirect_even_on_the_portal_address(portal):
    response, _ = fetch(portal, "GET", "/generate_204")
    assert response.status == 302 and response.getheader("Location") == "http://127.0.0.1/"


def test_the_portal_page_is_served_on_its_own_address(portal):
    for host in ("127.0.0.1", "127.0.0.1:80", "127.0.0.1:%d" % portal.port):
        response, text = fetch(portal, "GET", "/", host=host)
        assert response.status == 200 and "Connect MeshConsole to Wi-Fi" in text
        assert response.getheader("Cache-Control") == "no-store"
    response, text = fetch(portal, "HEAD", "/")
    assert response.status == 200 and text == ""


def test_country_from_query_then_browser_language(portal):
    _, text = fetch(portal, "GET", "/", headers={"Accept-Language": "de-DE,de;q=0.9"})
    assert '<option value="DE" selected>' in text
    _, text = fetch(portal, "GET", "/?cc=fr", headers={"Accept-Language": "de-DE"})
    assert '<option value="FR" selected>' in text
    portal.state.country = "US"
    _, text = fetch(portal, "GET", "/", headers={"Accept-Language": "en"})
    assert '<option value="US" selected>' in text


def test_post_queues_a_join_and_answers_at_once(portal):
    response, text = fetch(portal, "POST", "/connect",
                           body={"net": "ssid:HomeNet", "password": "hunter2222", "country": "GB"})
    assert response.status == 200
    assert "Connecting to HomeNet…" in text and "http://meshconsole.local/" in text
    assert "hunter2222" not in text
    assert portal.state.wake.is_set()
    assert portal.state.take() == {"ssid": "HomeNet", "password": "hunter2222", "hidden": False, "country": "GB"}
    assert portal.state.take() is None


def test_invalid_post_shows_the_form_again_without_queueing(portal):
    response, text = fetch(portal, "POST", "/connect",
                           body={"net": "ssid:HomeNet", "password": "short", "country": "GB"})
    assert response.status == 400
    assert "Wi-Fi passwords are 8 to 63 characters" in text
    assert 'value="ssid:HomeNet" required checked' in text
    assert "short" not in text                              # the password is not echoed back
    assert portal.state.take() is None


def test_get_never_starts_a_join(portal):
    query = urllib.parse.urlencode({"net": "ssid:HomeNet", "password": "hunter2222", "country": "GB"})
    response, _ = fetch(portal, "GET", "/connect?" + query)
    assert response.status == 303 and response.getheader("Location") == "/"
    assert portal.state.take() is None


def test_cross_site_and_foreign_host_posts_are_refused(portal):
    body = {"net": "ssid:HomeNet", "password": "hunter2222", "country": "GB"}
    response, _ = fetch(portal, "POST", "/connect", body=body, headers={"Origin": "http://evil.example"})
    assert response.status == 403
    response, _ = fetch(portal, "POST", "/connect", body=body, host="evil.example")
    assert response.status == 302
    response, _ = fetch(portal, "POST", "/somewhere-else", body=body)
    assert response.status == 303
    response, _ = fetch(portal, "POST", "/connect", body={"net": "x" * 10000})
    assert response.status == 413
    assert portal.state.take() is None
    own = "http://127.0.0.1:%d" % portal.port
    response, _ = fetch(portal, "POST", "/connect", body=body, headers={"Origin": own})
    assert response.status == 200


def test_show_password_without_javascript(portal):
    response, text = fetch(portal, "POST", "/connect",
                           body={"net": "other", "other_ssid": "My Net", "password": "typed so far",
                                 "country": "GB", "reveal": "1"})
    assert response.status == 200
    assert 'name="password" type="text" value="typed so far"' in text
    assert 'value="My Net"' in text and "Hide the password" in text
    assert portal.state.take() is None


def test_rescan_link(portal):
    response, _ = fetch(portal, "GET", "/?rescan=1&cc=GB")
    assert response.status == 303 and response.getheader("Location") == "/?cc=GB"
    assert portal.rescans == [1]


def test_error_from_the_last_attempt_is_shown_and_the_country_is_carried(portal):
    portal.state.last_error = "Couldn't join HomeNet — check the password and try again"
    portal.state.last_ssid = "HomeNet"
    portal.state.country = "GB"
    response, _ = fetch(portal, "GET", "/hotspot-detect.html", host="captive.apple.com")
    assert response.getheader("Location") == "http://127.0.0.1/?cc=GB"
    _, text = fetch(portal, "GET", "/?cc=GB", headers={"Accept-Language": "en-US"})
    assert "Couldn&#x27;t join HomeNet" in text
    assert 'value="ssid:HomeNet" required checked' in text and '<option value="GB" selected>' in text


def test_requests_update_the_activity_time(portal):
    assert portal.state.last_seen is None
    fetch(portal, "GET", "/")
    assert portal.state.last_seen is not None


def test_only_hotspot_clients_may_use_the_portal(ns):
    state = ns.PortalState()
    server = ns.Portal(state, 0, address="127.0.0.1")       # default: 10.42.0.0/24 only
    assert str(server.allowed) == "10.42.0.0/24"
    assert server.start()
    try:
        response, _ = fetch(server, "GET", "/")
        assert response.status == 403
        response, _ = fetch(server, "POST", "/connect",
                            body={"net": "ssid:HomeNet", "password": "hunter2222", "country": "GB"})
        assert response.status == 403 and state.take() is None
        assert state.last_seen is None
    finally:
        server.stop()


def test_portal_defaults_bind_to_the_hotspot_address_only(ns):
    server = ns.Portal(ns.PortalState(), 8099)
    assert server.address == "10.42.0.1"
    assert server.own_hosts == {"10.42.0.1", "10.42.0.1:80", "10.42.0.1:8099"}
    assert server.url() == "http://10.42.0.1/"


def test_stop_releases_the_port(ns):
    state = ns.PortalState()
    server = ns.Portal(state, 0, address="127.0.0.1", allowed="127.0.0.0/8")
    assert server.start()
    port = server.port
    server.stop()
    with pytest.raises(OSError):
        http.client.HTTPConnection("127.0.0.1", port, timeout=2).request("GET", "/")


# ── the real program with fake commands on PATH: SIGTERM cleans up ───────────

FAKE_TOOL = textwrap.dedent("""\
    #!/bin/sh
    # Fake %(name)s: records how it was called and answers like the real one.
    echo "%(name)s $*" >> "$FAKE_LOG"
    case "%(name)s $*" in
        "nmcli -t -f RUNNING general") echo running ;;
        *"device show")
            if [ -e "$FAKE_LOG.hotspot" ]; then
                printf 'GENERAL.DEVICE:wlan0\\nGENERAL.TYPE:wifi\\nGENERAL.STATE:100 (connected)\\nGENERAL.CONNECTION:meshconsole-setup\\nIP4.ADDRESS[1]:10.42.0.1/24\\n'
            else
                printf 'GENERAL.DEVICE:wlan0\\nGENERAL.TYPE:wifi\\nGENERAL.STATE:30 (disconnected)\\nGENERAL.CONNECTION:\\n'
            fi ;;
        *"device wifi list"*) echo "HomeNet:80:WPA2" ;;
        "nmcli connection add"*) echo "Connection 'meshconsole-setup' (0f0e0d0c-0b0a-4908-8706-050403020100) successfully added." ;;
        "nmcli --wait 30 connection up"*) : > "$FAKE_LOG.hotspot" ;;
        "nmcli connection delete"*) rm -f "$FAKE_LOG.hotspot" ;;
        "nft -f -") cat >> "$FAKE_LOG.nft" ;;
        "iw reg get") printf 'global\\ncountry 00: DFS-UNSET\\n' ;;
    esac
    exit 0
    """)


def test_sigterm_removes_the_hotspot_and_its_firewall_rules(tmp_path):
    bindir = tmp_path / "bin"
    bindir.mkdir()
    for name in ("nmcli", "nft", "iw", "rfkill"):
        tool = bindir / name
        tool.write_text(FAKE_TOOL % {"name": name})
        tool.chmod(0o755)
    log = tmp_path / "calls.log"
    env = dict(os.environ,
               FAKE_LOG=str(log), PYTHONDONTWRITEBYTECODE="1", PYTHONUNBUFFERED="1",
               MESHCONSOLE_NETSETUP_BIN=str(bindir),
               MESHCONSOLE_NETSETUP_GRACE="0", MESHCONSOLE_NETSETUP_POLL="0.2",
               MESHCONSOLE_NETSETUP_CONF=str(tmp_path / "none.conf"),
               MESHCONSOLE_NETSETUP_STATUS=str(tmp_path / "status.json"),
               MESHCONSOLE_NETSETUP_STATE_DIR=str(tmp_path / "state"),
               MESHCONSOLE_NETSETUP_APP_CONFIG=str(tmp_path / "config.ini"),
               MESHCONSOLE_NETSETUP_RASPI_CONFIG=str(tmp_path / "no-raspi-config"))
    program = pathlib.Path(__file__).resolve().parent.parent / "files" / "meshconsole-netsetup"
    proc = subprocess.Popen([sys.executable, str(program)], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        deadline = time.time() + 20
        while time.time() < deadline and not (tmp_path / "calls.log.hotspot").exists():
            time.sleep(0.1)
        assert (tmp_path / "calls.log.hotspot").exists(), "the hotspot never started"
        time.sleep(0.5)
        before = log.read_text().count("\n")
        proc.send_signal(signal.SIGTERM)
        output, _ = proc.communicate(timeout=20)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert proc.returncode == 0, output
    calls = log.read_text().splitlines()
    after = calls[before:]
    assert "nft delete table ip meshconsole_netsetup" in after
    assert "nmcli connection down id meshconsole-setup" in after
    assert "nmcli connection delete id meshconsole-setup" in after
    assert "rfkill unblock wifi" in calls and "nmcli radio wifi on" in calls
    assert 'iifname "wlan0" tcp dport 80 redirect to :8099' in (tmp_path / "calls.log.nft").read_text()
    assert "is up on wlan0" in output and "stopping" in output
    assert "meshconsole" not in " ".join(c for c in output.splitlines() if "password" in c.lower())
    import json
    assert json.loads((tmp_path / "status.json").read_text())["state"] == "stopped"
