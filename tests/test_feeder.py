"""Feeders: a MeshCore radio on another computer that posts what it hears.

Covers the receiving side (the radio type, its place among the station's
radios, the web address frames are posted to) and the sending side
(``meshconsole feeder``).  Every frame here is made up: no key, name or
position in this file belongs to a real node.
"""

import io
import json
import os
import struct
import threading
import time
from datetime import datetime, timedelta

import pytest

pytest.importorskip('meshcore')

from meshconsole import feeder_client
from meshconsole.backend.feeder import (
    MAX_AGE_SECONDS, MAX_FRAMES_PER_POST, MIN_KEY_LENGTH, ONLINE_FOR_SECONDS,
    FeederBackend, FrameRefused, check_frame,
)
from meshconsole.cli import _feeder_command, build_parser
from meshconsole.config import MeshConsoleConfig
from meshconsole.core import MeshtasticTool
from meshconsole.devices import DeviceConfigError, HotplugScanner, validate_device_config
from meshconsole.errors import MeshtasticToolError
from meshconsole.models import BackendType
from meshconsole.web import FEEDER_FRAMES_PER_MINUTE

from tests.test_orchestrator import ENV_VARS, write_config
from tests.test_supervisor import FakeBackend
from tests.test_web import CSRF, login, make

KEY = 'feeder-key-for-the-tests-0123456789abcdef'
OTHER_KEY = 'another-feeder-key-0123456789abcdefghij'

# ── Made-up frames ────────────────────────────────────────────────

FLOOD, DIRECT = 1, 2
REQ, TXT_MSG, ADVERT, GRP_TXT = 0, 2, 4, 5
NODE_KEY = bytes(range(0x40, 0x60))            # 32 bytes that are nobody's key


def frame(payload_type: int, payload: bytes, path: bytes = b'', route: int = FLOOD) -> str:
    """A MeshCore frame in hex: header, path length, path (one-byte hashes), payload."""
    return (bytes([(payload_type << 2) | route, len(path)]) + path + payload).hex()


def advert(name='Test Repeater', lat=51.5, lon=-1.25, path=b'\xa0\xb1') -> str:
    flags = 0x80 | 0x10 | 0x02                 # has a name, has a position, is a repeater
    body = (NODE_KEY + struct.pack('<I', 1_700_000_000) + bytes(64)
            + bytes([flags]) + struct.pack('<ii', int(lat * 1e6), int(lon * 1e6))
            + name.encode())
    return frame(ADVERT, body, path)


def group_text(path=b'\xa0') -> str:
    return frame(GRP_TXT, bytes([0x11, 0xAA, 0xBB]) + bytes(range(16)), path)


def request(path=b'\xa0\xb1\xc2') -> str:
    return frame(REQ, bytes([0x21, 0x43, 0xAA, 0xBB]) + bytes(range(16)), path)


def direct_text() -> str:
    return frame(TXT_MSG, bytes([0x21, 0x43, 0xAA, 0xBB]) + bytes(range(16)), b'\xa0')


def heard(raw: str, **kw) -> dict:
    return {'raw': raw, 'snr': 5.25, 'rssi': -101, **kw}


class Clock:
    def __init__(self, now=1000.0):
        self.now = now

    def __call__(self):
        return self.now


def feeder(key=KEY, name='bench', clock=None, started=True) -> FeederBackend:
    b = FeederBackend(key=key, device_id=f'feeder:{name}', clock=clock or Clock())
    if started:
        b.connect()
    return b


def collecting(b: FeederBackend) -> list:
    out = []
    b.on_packet_received(out.append)
    return out


# ── One posted frame ──────────────────────────────────────────────

class TestCheckFrame:

    def test_a_frame_with_everything(self):
        raw, snr, rssi, age = check_frame({'raw': 'AABBCC', 'snr': -7.5, 'rssi': -110, 'age': 2})
        assert (raw, snr, rssi, age) == (b'\xaa\xbb\xcc', -7.5, -110, 2.0)

    def test_what_the_receiver_did_not_measure_stays_unknown(self):
        assert check_frame({'raw': 'aabb'}) == (b'\xaa\xbb', None, None, 0.0)

    @pytest.mark.parametrize('bad', [
        'not a dict', None, {}, {'raw': ''}, {'raw': 'abc'}, {'raw': 'zz'}, {'raw': 12},
        {'raw': 'aa'},                                  # one byte: shorter than any frame
        {'raw': 'aa' * 256},                            # longer than a LoRa frame
        {'raw': 'aabb', 'snr': 'loud'}, {'raw': 'aabb', 'snr': True},
        {'raw': 'aabb', 'snr': 40}, {'raw': 'aabb', 'snr': float('nan')},
        {'raw': 'aabb', 'rssi': 5}, {'raw': 'aabb', 'rssi': -300},
        {'raw': 'aabb', 'age': -1}, {'raw': 'aabb', 'age': MAX_AGE_SECONDS + 1},
    ])
    def test_refused(self, bad):
        with pytest.raises(FrameRefused):
            check_frame(bad)


# ── The radio type ────────────────────────────────────────────────

class TestFeederBackend:

    def test_needs_a_real_key_and_an_id(self):
        with pytest.raises(ValueError):
            FeederBackend(key='x' * (MIN_KEY_LENGTH - 1), device_id='feeder:a')
        with pytest.raises(ValueError):
            FeederBackend(key=KEY, device_id='')

    def test_knows_its_own_key_only(self):
        b = feeder()
        assert b.key_matches(KEY)
        assert not b.key_matches(OTHER_KEY)
        assert not b.key_matches('')
        assert not b.key_matches(None)
        assert b.same_key_as(feeder()) and not b.same_key_as(feeder(key=OTHER_KEY))

    def test_is_a_meshcore_radio_that_only_listens(self):
        b = feeder()
        assert b.backend_type == BackendType.MESHCORE
        assert b.is_feeder and not b.can_transmit
        assert b.local_node_id is None
        assert b.device_id == 'feeder:bench'
        for capability in ('send_channel_message', 'get_channels', 'set_channel',
                           'send_advertisement', 'discover_regions', 'clear_contacts'):
            assert not hasattr(b, capability)
        with pytest.raises(MeshtasticToolError):
            b.send_message('mc:aabbccddeeff', 'hello')
        with pytest.raises(MeshtasticToolError):
            b.send_traceroute('mc:aabbccddeeff')

    def test_connected_means_posting(self):
        clock = Clock()
        b = feeder(clock=clock)
        assert not b.is_connected                   # nothing posted yet
        assert b.health_check()                     # and nothing for a supervisor to reconnect
        b.ingest([])                                # a heartbeat
        assert b.is_connected
        clock.now += ONLINE_FOR_SECONDS - 1
        assert b.is_connected
        clock.now += 2
        assert not b.is_connected
        assert b.health_check()
        b.ingest([])
        assert b.is_connected
        b.disconnect()
        assert not b.is_connected

    def test_an_advert_becomes_a_packet_and_a_node(self):
        b = feeder()
        got = collecting(b)
        now = datetime(2026, 5, 1, 12, 0, 0)
        assert b.ingest([heard(advert(), age=4)], now=now) == {'accepted': 1, 'refused': 0}
        (p,) = got
        assert p.port_name == 'NODEINFO'
        assert p.from_id == 'mc:' + NODE_KEY.hex()[:12]
        assert p.from_name == 'Test Repeater'
        assert (p.snr, p.rssi) == (5.25, -101)
        assert p.hop_limit == 2
        assert p.timestamp == (now - timedelta(seconds=4)).isoformat()
        assert p.raw_packet['path'] == 'a0b1'
        assert p.raw_packet['adv_lat'] == pytest.approx(51.5)
        assert p.raw_packet['recv_time'] == int((now - timedelta(seconds=4)).timestamp())
        assert isinstance(p.raw_packet['pkt_payload'], str)      # ready to be stored
        node = b.get_nodes()[p.from_id]
        assert node.display_name == 'Test Repeater'
        assert b.resolve_node_name(NODE_KEY.hex()[:12]) == 'Test Repeater'
        assert dict(b.contacts_snapshot())[NODE_KEY.hex()[:12]]['adv_name'] == 'Test Repeater'
        assert b._contacts_generation >= 1

    def test_overheard_traffic_is_passed_on_and_private_messages_are_not(self):
        b = feeder()
        got = collecting(b)
        taken = b.ingest([heard(group_text()), heard(request()), heard(direct_text())])
        # The direct message is taken (it is a real frame) and, as from any
        # other radio, makes no packet: it is nobody's to read.
        assert taken == {'accepted': 3, 'refused': 0}
        assert [p.port_name for p in got] == ['GRP_TXT', 'ROUTING']
        assert got[0].from_id == 'mc:mesh'
        assert got[0].raw_packet['path_len'] == 1

    def test_signal_not_measured_is_not_given_as_zero(self):
        b = feeder()
        got = collecting(b)
        b.ingest([{'raw': group_text()}])
        assert got[0].snr is None and got[0].rssi is None

    def test_a_bad_frame_is_refused_on_its_own(self):
        b = feeder()
        got = collecting(b)
        taken = b.ingest([heard('zz'), heard(group_text()), {'raw': group_text(), 'age': 9999},
                          'nonsense', heard(request())])
        assert taken == {'accepted': 2, 'refused': 3}
        assert len(got) == 2
        assert b.status()['frames'] == 2 and b.status()['refused'] == 3 and b.status()['posts'] == 1

    def test_nothing_is_taken_before_it_is_started(self):
        b = feeder(started=False)
        with pytest.raises(MeshtasticToolError):
            b.ingest([heard(group_text())])

    def test_posts_from_several_threads(self):
        b = feeder()
        got = collecting(b)
        threads = [threading.Thread(target=lambda: [b.ingest([heard(group_text())]) for _ in range(20)])
                   for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert len(got) == 80 and b.status()['posts'] == 80


# ── Configuration ─────────────────────────────────────────────────

FEEDER_CONFIG = """
[Backend]
mode = feeders
[Database]
file = data/mesh.db
[Feeders]
enabled = {enabled}
[Feeder.bench]
label = Bench radio
key = {key}
{more}
"""


@pytest.fixture(autouse=True)
def clean_env(monkeypatch, tmp_path):
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.chdir(tmp_path)


def config_text(enabled='true', key=KEY, more=''):
    return FEEDER_CONFIG.format(enabled=enabled, key=key, more=more)


class TestConfig:

    def test_off_unless_enabled(self, tmp_path):
        cfg = MeshConsoleConfig(write_config(tmp_path, config_text(enabled='false')))
        assert cfg.feeders_enabled is False and cfg.get_feeder_configs() == []
        cfg = MeshConsoleConfig(write_config(tmp_path, "[Feeder.bench]\nkey = " + KEY + "\n"))
        assert cfg.get_feeder_configs() == []       # a section alone turns nothing on

    def test_one_radio_a_section(self, tmp_path):
        cfg = MeshConsoleConfig(write_config(tmp_path, config_text(
            more=f"[Feeder.shed]\nkey = {OTHER_KEY}\n")))
        got = cfg.get_feeder_configs()
        assert [c['device_id'] for c in got] == ['feeder:bench', 'feeder:shed']
        assert got[0] == {'type': 'meshcore', 'connection_type': 'feeder', 'device_id': 'feeder:bench',
                          'feeder_name': 'bench', 'feeder_key': KEY, 'label': 'Bench radio'}

    @pytest.mark.parametrize('name, key', [
        ('bench', 'short'), ('bench', ''), ('', KEY), ('two words', KEY), ('x' * 33, KEY), ('a/b', KEY),
    ])
    def test_a_bad_entry_is_refused(self, name, key):
        with pytest.raises(DeviceConfigError):
            validate_device_config({'type': 'meshcore', 'connection_type': 'feeder',
                                    'feeder_name': name, 'feeder_key': key})

    def test_a_feeder_is_only_ever_meshcore(self):
        with pytest.raises(DeviceConfigError):
            validate_device_config({'type': 'meshtastic', 'connection_type': 'feeder',
                                    'feeder_name': 'bench', 'feeder_key': KEY})


# ── Among the station's radios ────────────────────────────────────

def station(tmp_path, text=None):
    t = MeshtasticTool(config_file=write_config(tmp_path, text or config_text()), web_enabled=True)
    # Never touch real serial ports from the test-suite.
    t._hotplug = HotplugScanner(list_ports=lambda: [], probe=lambda port: None)
    t.alerts._webhook_url = ''
    return t


@pytest.fixture
def tool(tmp_path):
    t = station(tmp_path)
    yield t
    t.cleanup()


class TestStation:

    def test_a_station_with_only_feeders(self, tool):
        assert [type(b).__name__ for b in tool.backends] == ['FeederBackend']
        assert tool.backend_mode == 'meshcore'
        assert tool.backends[0].label == 'Bench radio'
        tool._connect_interface()                   # nothing to connect to; must not raise
        assert tool.get_health()['status'] == 'ok'

    def test_feeders_are_started_before_any_radio_is_tried(self, tool):
        """A radio can take most of a minute to answer; a feeder's posts must
        not wait for it."""
        order = []
        slow = FakeBackend('mc-slow', BackendType.MESHCORE)
        slow.connect = lambda: order.append(('radio', tool.backends[-1].is_connected or
                                             tool.backends[-1]._started))
        f = tool.backends.pop()                     # put the feeder last, behind the radio
        tool._wire_backend(slow)
        tool.backends[:] = [slow, f]
        tool.connect_all()
        assert order == [('radio', True)]           # the feeder was already up

    def test_the_command_line_does_not_talk_a_station_out_of_its_mode(self, tmp_path, monkeypatch):
        """With only the MeshCore library installed the command line used to
        say "meshcore" whatever the config asked for, and a feeders-only
        station went looking for a radio of its own."""
        import argparse
        from meshconsole import cli
        import meshconsole.backend.meshtastic as mt
        monkeypatch.setattr(mt, 'MESHTASTIC_AVAILABLE', False)
        args = argparse.Namespace(devices=None, backend=None, usb=False, port=None, mc_serial=None,
                                  mc_ble=None, mc_ble_pin=None, mc_tcp=None)
        monkeypatch.setenv('MESHCONSOLE_CONFIG', write_config(tmp_path, config_text()))
        monkeypatch.delenv('MESHCONSOLE_BACKEND_MODE', raising=False)
        cli._apply_backend_env(args)
        assert 'MESHCONSOLE_BACKEND_MODE' not in os.environ
        # ... while a config that names no mode still gets the old fallback
        plain = tmp_path / 'plain.ini'
        plain.write_text('[Web]\nhost = 127.0.0.1\n')
        monkeypatch.setenv('MESHCONSOLE_CONFIG', str(plain))
        cli._apply_backend_env(args)
        assert os.environ.get('MESHCONSOLE_BACKEND_MODE') == 'meshcore'
        monkeypatch.delenv('MESHCONSOLE_BACKEND_MODE')

    def test_no_feeders_when_off(self, tmp_path):
        t = station(tmp_path, config_text(enabled='false'))
        try:
            assert t.backends == []
        finally:
            t.cleanup()

    def test_two_feeders_cannot_share_a_key(self, tmp_path):
        t = station(tmp_path, config_text(more=f"[Feeder.shed]\nkey = {KEY}\n"))
        try:
            assert [b.device_id for b in t.backends] == ['feeder:bench']
        finally:
            t.cleanup()

    def test_a_bad_feeder_does_not_stop_the_others(self, tmp_path):
        t = station(tmp_path, config_text(more="[Feeder.shed]\nkey = short\n"))
        try:
            assert [b.device_id for b in t.backends] == ['feeder:bench']
        finally:
            t.cleanup()

    def test_what_it_posts_is_filed_under_its_own_name(self, tool):
        tool.connect_all()
        b = tool.backends[0]
        b.ingest([heard(advert()), heard(group_text())])
        assert tool.drain_packets()
        packets, total = tool.snapshot_packets()
        assert total == 2
        assert {p['device_id'] for p in packets} == {'feeder:bench'}
        assert {p['backend'] for p in packets} == {'meshcore'}
        assert tool.resolve_node_name('mc:' + NODE_KEY.hex()[:12]) == 'Test Repeater'

    def test_never_chosen_to_transmit(self, tool):
        tool.connect_all()
        b = tool.backends[0]
        b.ingest([])
        assert b.is_connected
        assert tool.get_meshcore_devices() == []
        assert tool.send_flood_advertisement()['success'] is False
        assert tool.get_channels() == []
        with pytest.raises(ConnectionError):
            tool.send_message('mc:aabbccddeeff', 'hello')
        with pytest.raises(MeshtasticToolError):
            tool.send_message('mc:aabbccddeeff', 'hello', device_id='feeder:bench')
        with pytest.raises((ConnectionError, MeshtasticToolError)):
            tool.send_channel_message(0, 'hello')
        with pytest.raises(MeshtasticToolError):
            tool.send_channel_message(0, 'hello', device_id='feeder:bench')
        with pytest.raises((ConnectionError, MeshtasticToolError)):
            tool.send_traceroute('mc:aabbccddeeff')
        assert tool.start_region_discovery().get('started') is not True

    def test_a_real_radio_is_chosen_over_a_feeder(self, tool):
        tool.connect_all()
        tool.backends[0].ingest([])
        real = FakeBackend('mc-real', BackendType.MESHCORE)
        real.up = True
        tool._wire_backend(real)
        tool.backends.append(real)
        assert tool._pick_backend('mc:aabbccddeeff') is real
        assert [d['device_id'] for d in tool.get_meshcore_devices()] == ['mc-real']

    def test_a_silent_feeder_does_not_make_the_station_unwell(self, tool):
        tool.connect_all()
        health = tool.get_health()
        (entry,) = health['backends']
        assert entry['connected'] is False and entry['feeder']['posts'] == 0
        assert health['status'] == 'ok'
        (listed,) = tool.get_backend_status_list()
        assert listed['feeder'] is True and listed['device_name'] == 'Bench radio'
        # A radio of the station's own that is down still counts.
        down = FakeBackend('mc-real', BackendType.MESHCORE)
        down.up = False
        tool.backends.append(down)
        assert tool.get_health()['status'] == 'degraded'

    def test_the_stats_page_is_told_what_it_has_posted(self, tool):
        tool.connect_all()
        tool.backends[0].ingest([])                 # it posts, and has heard nothing
        (dev,) = tool.get_device_telemetry()
        assert dev['connected'] is True and dev['last_heard'] is None and dev['seconds_since_heard'] is None
        tool.backends[0].ingest([heard(group_text())])
        assert tool.drain_packets()
        (dev,) = tool.get_device_telemetry()
        assert dev['feeder']['frames'] == 1 and dev['connected'] is True
        assert dev['packet_count_24h'] == 1 and dev['name'] == 'Bench radio'
        # when it last heard something is told apart from when it last posted
        assert dev['last_heard'] and 0 <= dev['seconds_since_heard'] < 60

    def test_the_supervisor_leaves_it_alone(self, tool):
        tool.connect_all()
        b = tool.backends[0]
        calls = []
        b.reconnect = lambda: calls.append('reconnect')
        for _ in range(20):
            tool.supervisor.tick()
        assert calls == [] and tool.supervisor.state_of(b)['down'] is False


# ── The address frames are posted to ──────────────────────────────

def bearer(key=KEY):
    return {'Authorization': f'Bearer {key}', **CSRF}


@pytest.fixture
def site(tmp_db):
    orch, app, client = make(tmp_db)
    b = feeder()
    got = collecting(b)
    orch.backends.append(b)
    return orch, client, b, got


class TestWeb:

    def test_no_such_address_without_feeders(self, tmp_db):
        _, _, client = make(tmp_db)
        r = client.post('/api/feeder', json={'frames': []}, headers=bearer())
        assert r.status_code == 404

    def test_frames_are_taken_with_the_key_alone(self, site):
        _, client, b, got = site
        r = client.post('/api/feeder', json={'frames': [heard(advert()), heard(group_text())]},
                        headers=bearer())               # no session
        assert r.status_code == 200
        assert r.get_json() == {'success': True, 'accepted': 2, 'refused': 0}
        assert [p.port_name for p in got] == ['NODEINFO', 'GRP_TXT']
        assert b.is_connected

    def test_a_heartbeat(self, site):
        _, client, b, got = site
        assert client.post('/api/feeder', json={}, headers=bearer()).status_code == 200
        assert got == [] and b.is_connected

    @pytest.mark.parametrize('headers', [
        {}, {'Authorization': 'Bearer '}, {'Authorization': f'Basic {KEY}'},
        {'Authorization': KEY}, bearer(OTHER_KEY), bearer(KEY[:-1]),
    ])
    def test_refused_without_the_key(self, site, headers):
        _, client, b, got = site
        r = client.post('/api/feeder', json={'frames': [heard(group_text())]}, headers={**CSRF, **headers})
        assert r.status_code == 401
        assert got == [] and not b.is_connected

    def test_like_every_post_it_carries_the_header(self, site):
        _, client, _, got = site
        r = client.post('/api/feeder', json={'frames': [heard(group_text())]},
                        headers={'Authorization': f'Bearer {KEY}'})
        assert r.status_code == 403 and r.get_json()['csrf'] is True and got == []

    def test_over_real_http_as_the_feeder_posts(self, site):
        from werkzeug.serving import make_server
        orch, client, b, got = site
        server = make_server('127.0.0.1', 0, client.application, threaded=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            address = f'http://127.0.0.1:{server.server_port}/api/feeder'
            body = json.dumps({'frames': [heard(group_text())]}).encode()
            assert feeder_client.http_post(address, KEY, body) == (
                200, {'success': True, 'accepted': 1, 'refused': 0}, 0.0)
            status, answer, _ = feeder_client.http_post(address, OTHER_KEY, body)
            assert status == 401 and answer['success'] is False
            assert len(got) == 1
        finally:
            server.shutdown()
            thread.join(timeout=5)

    def test_being_signed_in_is_not_a_key(self, site):
        _, client, _, got = site
        assert login(client).status_code == 200
        r = client.post('/api/feeder', json={'frames': [heard(group_text())]}, headers=CSRF)
        assert r.status_code == 401 and got == []

    def test_each_feeder_has_its_own_key(self, site):
        orch, client, first, got_first = site
        second = feeder(key=OTHER_KEY, name='shed')
        got_second = collecting(second)
        orch.backends.append(second)
        client.post('/api/feeder', json={'frames': [heard(group_text())]}, headers=bearer(OTHER_KEY))
        assert got_first == [] and len(got_second) == 1
        assert not first.is_connected and second.is_connected

    def test_works_where_reading_needs_a_sign_in(self, tmp_db):
        orch, app, client = make(tmp_db, security={'auth_password': 'correct horse battery',
                                                   'public_read': 'false'})
        b = feeder()
        orch.backends.append(b)
        assert client.get('/api/packets').status_code in (401, 403)
        r = client.post('/api/feeder', json={'frames': [heard(group_text())]}, headers=bearer())
        assert r.status_code == 200 and r.get_json()['accepted'] == 1

    def test_wrong_keys_are_counted_against_the_caller(self, site):
        _, client, _, _ = site
        for _ in range(10):
            assert client.post('/api/feeder', json={}, headers=bearer(OTHER_KEY)).status_code == 401
        r = client.post('/api/feeder', json={}, headers=bearer(OTHER_KEY))
        assert r.status_code == 429 and int(r.headers['Retry-After']) > 0

    def test_a_feeder_with_its_key_is_never_shut_out_by_wrong_guesses(self, site):
        """Callers can share an address (one proxy, one home connection): the
        wrong keys of one must not silence the feeder beside it."""
        _, client, b, got = site
        for _ in range(12):
            client.post('/api/feeder', json={}, headers=bearer(OTHER_KEY))
        assert client.post('/api/feeder', json={}, headers=bearer(OTHER_KEY)).status_code == 429
        r = client.post('/api/feeder', json={'frames': [heard(group_text())]}, headers=bearer())
        assert r.status_code == 200 and r.get_json()['accepted'] == 1 and len(got) == 1

    def test_a_post_sent_twice_is_filed_once(self, site):
        _, client, b, got = site
        body = {'batch': 'b-1', 'frames': [heard(group_text()), heard(advert())]}
        first = client.post('/api/feeder', json=body, headers=bearer()).get_json()
        again = client.post('/api/feeder', json=body, headers=bearer()).get_json()
        assert first == {'success': True, 'accepted': 2, 'refused': 0}
        assert again == {'success': True, 'accepted': 2, 'refused': 0, 'again': True}
        assert len(got) == 2 and b.frames_accepted == 2 and b.posts == 2
        # another name is another batch, and no name at all is never taken for a repeat
        other = dict(body, batch='b-2')
        assert 'again' not in client.post('/api/feeder', json=other, headers=bearer()).get_json()
        plain = {'frames': body['frames']}
        for _ in range(2):
            assert 'again' not in client.post('/api/feeder', json=plain, headers=bearer()).get_json()
        assert len(got) == 8

    def test_only_so_many_batch_names_are_remembered(self):
        from meshconsole.backend.feeder import BATCHES_REMEMBERED
        b = feeder()
        b.connect()
        for i in range(BATCHES_REMEMBERED + 5):
            b.ingest([], batch=f'n{i}')
        assert len(b._batches) == BATCHES_REMEMBERED and 'n0' not in b._batches

    @pytest.mark.parametrize('batch', ['', 7, ['a'], 'x' * 65])
    def test_a_batch_name_is_a_short_string(self, site, batch):
        _, client, _, got = site
        r = client.post('/api/feeder', json={'batch': batch, 'frames': [heard(group_text())]}, headers=bearer())
        assert r.status_code == 400 and got == []

    def test_a_station_still_starting_says_try_again(self, site):
        orch, client, b, got = site
        b.disconnect()
        r = client.post('/api/feeder', json={'frames': [heard(group_text())]}, headers=bearer())
        assert r.status_code == 503 and r.headers['Retry-After'] == '5' and got == []

    def test_brackets_nested_past_any_use_are_a_bad_request(self, site):
        _, client, _, _ = site
        r = client.post('/api/feeder', data='{"frames":' + '[' * 20000 + ']' * 20000 + '}',
                        headers={**bearer(), 'Content-Type': 'application/json'})
        assert r.status_code == 400

    @pytest.mark.parametrize('body', [
        {'frames': 'aabb'}, {'frames': {'raw': 'aabb'}},
        {'frames': [{'raw': 'aabb'}] * (MAX_FRAMES_PER_POST + 1)},
    ])
    def test_a_malformed_post(self, site, body):
        _, client, _, got = site
        r = client.post('/api/feeder', json=body, headers=bearer())
        assert r.status_code == 400 and got == []

    def test_not_json(self, site):
        _, client, _, _ = site
        r = client.post('/api/feeder', data='frames', headers=bearer())
        assert r.status_code == 400

    def test_the_key_is_never_sent_on_by_a_redirect(self):
        """The address answers with a redirect: the post stops there.  The
        key reaches neither the place pointed to nor any second request."""
        from http.server import BaseHTTPRequestHandler, HTTPServer
        seen = []

        class Handler(BaseHTTPRequestHandler):
            def _answer(self):
                seen.append((self.command, self.path, self.headers.get('Authorization')))
                if self.path == '/api/feeder':
                    self.send_response(302)
                    self.send_header('Location', f'http://127.0.0.1:{self.server.server_port}/elsewhere')
                    self.send_header('Retry-After', 'nan')
                    self.end_headers()
                else:
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.end_headers()
                    self.wfile.write(b'{"success": true, "accepted": 1}')
            do_GET = do_POST = _answer

            def log_message(self, *a):
                pass

        server = HTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            address = f'http://127.0.0.1:{server.server_port}/api/feeder'
            status, answer, retry = feeder_client.http_post(address, KEY, b'{"frames":[]}')
        finally:
            server.shutdown()
            thread.join(timeout=5)
        assert status == 302 and answer['location'].endswith('/elsewhere') and retry == 0.0
        assert [(m, path) for m, path, _ in seen] == [('POST', '/api/feeder')]

    @pytest.mark.parametrize('said, wait', [('7', 7.0), ('nan', 0.0), ('inf', 0.0), ('-3', 0.0),
                                            ('99999', 300.0), ('soon', 0.0)])
    def test_a_wait_the_station_asks_for_is_kept_sane(self, monkeypatch, said, wait):
        class Resp:
            status = 429
            headers = {'Retry-After': said}

            def read(self, n):
                return b'{}'

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        monkeypatch.setattr(feeder_client._opener, 'open', lambda req, timeout=None: Resp())
        assert feeder_client.http_post('https://station.example/api/feeder', KEY, b'{}')[2] == wait

    def test_the_sending_side_uses_the_same_header(self):
        import inspect
        from meshconsole.web import CSRF_HEADER, CSRF_VALUE
        assert f"'{CSRF_HEADER}': '{CSRF_VALUE}'" in inspect.getsource(feeder_client.http_post)

    def test_too_large(self, site):
        _, client, _, _ = site
        r = client.post('/api/feeder', data=b'x' * (70 * 1024), headers=bearer(),
                        content_type='application/json')
        assert r.status_code == 413

    def test_more_than_a_radio_can_hear_is_turned_away(self, site):
        _, client, b, _ = site
        batch = {'frames': [heard(group_text())] * MAX_FRAMES_PER_POST}
        taken = 0
        for _ in range(FEEDER_FRAMES_PER_MINUTE // MAX_FRAMES_PER_POST + 2):
            r = client.post('/api/feeder', json=batch, headers=bearer())
            if r.status_code == 429:
                assert int(r.headers['Retry-After']) > 0
                break
            taken += r.get_json()['accepted']
        else:
            pytest.fail('never turned away')
        assert taken <= FEEDER_FRAMES_PER_MINUTE
        # A heartbeat costs no frames, so the feeder still shows as there.
        assert client.post('/api/feeder', json={}, headers=bearer()).status_code == 200

    def test_only_post(self, site):
        _, client, _, _ = site
        assert client.get('/api/feeder', headers=bearer()).status_code == 405

    def test_the_health_report_says_which_radios_are_feeders(self, tmp_path, monkeypatch):
        t = station(tmp_path)
        try:
            from meshconsole.web import create_app
            t.connect_all()
            client = create_app(t).test_client()
            client.post('/api/feeder', json={'frames': [heard(group_text())]}, headers=bearer())
            (entry,) = client.get('/api/health').get_json()['backends']
            assert entry['connected'] is True
            assert entry['feeder']['frames'] == 1 and entry['feeder']['seconds_since_post'] == 0
            assert KEY not in json.dumps(client.get('/api/health').get_json())
        finally:
            t.cleanup()


# ── The dashboard ─────────────────────────────────────────────────

class TestDashboard:
    """The dashboard is not run here; these hold it to what the station does."""

    JS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                      'src', 'meshconsole', 'static', 'js')

    def _read(self, *parts):
        with open(os.path.join(self.JS, *parts), encoding='utf-8') as f:
            return f.read()

    def test_a_feeder_is_not_offered_to_send_from(self):
        chat = self._read('views', 'chat.js')
        assert "d.type === backend && d.connected && !d.feeder" in chat
        trace = self._read('views', 'tools', 'traceroute.js')
        assert "d && d.device_id && !d.feeder" in trace

    def test_a_silent_feeder_is_not_shown_as_a_radio_being_retried(self):
        app = self._read('app.js')
        assert "d.connected ? 'connected' : d.feeder ? 'idle'" in app
        assert "idle: 'not posting'" in app

    def test_the_stats_card_of_a_feeder(self):
        stats = self._read('views', 'stats.js')
        assert 'if (dev.feeder) {' in stats and "'Feeder, not posting'" in stats
        # posting is not hearing: the card gives both
        assert "metric('Last post'" in stats and "metric('Last heard'" in stats

    def test_the_strip_has_one_mark_for_the_radios_and_the_list_behind_it(self):
        """However many radios, the strip does not run off the page: one
        mark, and the list (with when each last heard a packet) under it."""
        app = self._read('app.js')
        draw = app[app.index('function renderDevices('):app.index('function radiosPanel(')]
        assert 'id="radios-open" aria-haspopup="dialog"' in draw
        assert "up === radios.length ? `${up} radios` : `${up} of ${radios.length} radios`" in draw
        assert 'devices.map((d) => html`<span class="device-pill"' not in app      # not a pill a radio
        panel = app[app.index('function radiosPanel('):app.index('function renderAuthButton(')]
        assert "'Feeder, posting' : 'Feeder, not posting'" in panel
        assert 'href="#/stats?show=radios"' in panel
        assert "api.get('/stats/devices', { stream: 'radios-panel' })" in panel
        assert "` · heard ${fmtDuration(dev.seconds_since_heard)} ago` : ' · nothing heard in a day'" in panel
        assert "on($('#strip-devices'), 'click', '#radios-open', (e, btn) => openRadios(btn));" in app
        stats = self._read('views', 'stats.js')
        assert "toRadios = p.show === 'radios';" in stats and "el.querySelector('#sx-dev-h')" in stats


# ── The sending side ──────────────────────────────────────────────

class Station:
    """Stands in for the station: records each post and answers as told."""

    def __init__(self):
        self.posts = []
        self.answers = []          # (status, answer, retry) or an exception, used once each

    def __call__(self, address, key, body):
        self.posts.append((address, key, json.loads(body)))
        if self.answers:
            answer = self.answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer
        frames = self.posts[-1][2]['frames']
        return 200, {'success': True, 'accepted': len(frames), 'refused': 0}, 0.0


def uploader(**kw):
    clock, st = Clock(), Station()
    up = feeder_client.Uploader('https://station.example/api/feeder', KEY, post=st, clock=clock, **kw)
    return up, st, clock


class TestUploader:

    def test_says_it_is_there_before_it_has_heard_anything(self):
        up, st, _ = uploader()
        up.step()
        assert st.posts == [('https://station.example/api/feeder', KEY, {'frames': []})]

    def test_a_frame_is_posted_with_its_age(self):
        up, st, clock = uploader()
        assert up.add('AABBCC', -7.5, -110, age=1.0)
        clock.now += 2.5
        up.step()
        sent = st.posts[-1][2]
        assert sent['frames'] == [{'raw': 'aabbcc', 'age': 3.5, 'snr': -7.5, 'rssi': -110}]
        assert set(sent) == {'batch', 'frames'} and len(sent['batch']) == 16
        assert up.waiting() == 0 and up.posted == 1

    def test_a_post_that_may_have_arrived_goes_again_as_it_was(self):
        """No answer came back: the station may have filed the frames.  They go
        again under the same name, with nothing added, so it can tell."""
        up, st, clock = uploader()
        up.add('aa01'); up.add('aa02')
        st.answers = [OSError('timed out')]
        up.step()
        up.add('aa03')                                   # heard while waiting
        clock.now += 2
        up.step()
        first, second = st.posts[0][2], st.posts[1][2]
        assert second['batch'] == first['batch']
        assert [f['raw'] for f in second['frames']] == ['aa01', 'aa02']
        assert up.waiting() == 1                         # the new frame, for the next post
        up.step()
        third = st.posts[2][2]
        assert third['batch'] != first['batch'] and [f['raw'] for f in third['frames']] == ['aa03']
        assert up.waiting() == 0 and up.posted == 3

    def test_an_unanswered_batch_shrinks_with_age_but_keeps_its_name(self):
        up, st, clock = uploader()
        up.add('aa01')
        clock.now += 60
        up.add('aa02')
        st.answers = [OSError('reset'), (200, {'success': True, 'accepted': 2, 'refused': 0, 'again': True}, 0.0)]
        up.step()
        clock.now += 60                                  # the first frame is now too old to post
        up.step()
        first, second = st.posts[0][2], st.posts[1][2]
        assert second['batch'] == first['batch'] and [f['raw'] for f in second['frames']] == ['aa02']
        assert up.waiting() == 0 and up.dropped == 1

    def test_an_answer_that_is_not_a_stations_delivers_nothing(self):
        up, st, _ = uploader()
        up.add('aa01')
        st.answers = [(200, {}, 0.0)]                    # some other page that answers 200
        assert up.step() == 60.0
        assert up.waiting() == 1 and up.posted == 0

    def test_a_redirect_is_a_setup_mistake_and_delivers_nothing(self, caplog):
        up, st, _ = uploader()
        up.add('aa01')
        st.answers = [(301, {'location': 'https://elsewhere.example/api/feeder'}, 0.0)]
        with caplog.at_level('WARNING'):
            assert up.step() == 60.0
        assert up.waiting() == 1 and 'elsewhere.example' in caplog.text and KEY not in caplog.text

    def test_a_starting_station_is_asked_again_soon(self):
        up, st, _ = uploader()
        up.add('aa01')
        st.answers = [(503, {'success': False}, 5.0)]
        assert up.step() == 5.0 and up.waiting() == 1

    def test_what_was_not_measured_is_left_out(self):
        up, st, _ = uploader()
        up.add('aabb', None, 'strong')
        up.step()
        assert st.posts[-1][2]['frames'] == [{'raw': 'aabb', 'age': 0.0}]

    @pytest.mark.parametrize('bad', ['', 'abc', 'zz', 'aa', 'aa' * 256, None, 12])
    def test_what_is_not_a_frame_is_not_kept(self, bad):
        up, _, _ = uploader()
        assert up.add(bad) is False and up.waiting() == 0 and up.heard == 0

    def test_batches(self):
        up, st, _ = uploader()
        for _ in range(MAX_FRAMES_PER_POST + 5):
            up.add('aabb')
        assert up.step() < 1.0                      # more is waiting: come straight back
        assert up.step() == 1.0
        assert [len(p[2]['frames']) for p in st.posts] == [MAX_FRAMES_PER_POST, 5]

    def test_quiet_until_the_next_heartbeat(self):
        up, st, clock = uploader(heartbeat=60)
        up.step()
        clock.now += 59
        up.step()
        assert len(st.posts) == 1
        clock.now += 2
        up.step()
        assert len(st.posts) == 2 and st.posts[-1][2] == {'frames': []}

    def test_says_nothing_while_what_it_listens_to_is_not_there(self):
        """The radio is gone, or the program read has ended: a heartbeat
        would tell the station that all is well.  Frames still waiting go."""
        up, st, clock = uploader(heartbeat=60)
        up.source(False)
        up.step()
        clock.now += 300
        up.step()
        assert st.posts == []
        assert up.add('AABB')
        up.step()
        assert len(st.posts) == 1 and [f['raw'] for f in st.posts[-1][2]['frames']] == ['aabb']
        clock.now += 61
        up.step()
        assert len(st.posts) == 1                   # still nothing to listen to
        up.source(True)
        up.step()
        assert len(st.posts) == 2 and st.posts[-1][2] == {'frames': []}

    def test_kept_while_the_station_is_out_of_reach_then_sent(self):
        up, st, clock = uploader()
        up.add('aabb')
        st.answers = [OSError('no route'), (502, {}, 0.0)]
        first, second = up.step(), up.step()
        assert up.waiting() == 1 and 2.0 <= first < second <= 60.0     # backs off
        clock.now += 30
        up.step()
        assert up.waiting() == 0 and st.posts[-1][2]['frames'][0]['age'] == 30.0

    def test_given_up_after_two_minutes(self):
        up, st, clock = uploader()
        up.add('aabb')
        st.answers = [OSError('no route')]
        up.step()
        clock.now += MAX_AGE_SECONDS
        up.step()
        assert up.waiting() == 0 and up.dropped == 1
        assert st.posts[-1][2] == {'frames': []}     # nothing left but the heartbeat

    def test_the_oldest_go_when_too_many_are_waiting(self):
        up, _, _ = uploader(spool_frames=3)
        for i in range(5):
            up.add(f'aa0{i}')
        assert up.waiting() == 3 and up.dropped == 2

    @pytest.mark.parametrize('answer, wait', [
        ((429, {}, 17.0), 17.0), ((429, {}, 0.0), 5.0), ((401, {}, 0.0), 60.0), ((404, {}, 0.0), 60.0),
    ])
    def test_waits_as_told(self, answer, wait):
        up, st, _ = uploader()
        up.add('aabb')
        st.answers = [answer]
        assert up.step() == wait
        assert up.waiting() == 1                    # still there for when it is let in

    def test_a_post_the_station_will_never_take_is_not_sent_again(self):
        up, st, _ = uploader()
        up.add('aabb')
        st.answers = [(400, {'error': 'no'}, 0.0)]
        up.step()
        assert up.waiting() == 0 and up.dropped == 1

    def test_run_stops_when_told(self):
        up, st, _ = uploader()
        stop = threading.Event()
        t = threading.Thread(target=up.run, args=(stop,))
        t.start()
        stop.set()
        t.join(timeout=5)
        assert not t.is_alive() and st.posts


class TestLines:

    def test_a_receivers_line(self):
        line = json.dumps({'ev': 'rx', 't': 990.0, 'hex': 'aabbcc', 'snr': -5.1, 'rssi': -115,
                           'tier': 'clean', 'rpt': True})
        assert feeder_client.frame_from_line(line, now=1000.0) == ('aabbcc', -5.1, -115, 10.0)

    def test_the_least_a_line_can_be(self):
        assert feeder_client.frame_from_line('{"raw": "aabb"}') == ('aabb', None, None, 0.0)

    @pytest.mark.parametrize('line', [
        '', 'not json', '[1, 2]', '{"ev": "stats", "hex": "aabb"}', '{"ev": "rx"}',
        '{"hex": 12}', '{"ev": "rx", "hex": "aabb", "rpt": false}', '{broken',
    ])
    def test_everything_else_is_left_out(self, line):
        assert feeder_client.frame_from_line(line) is None

    def test_read_until_the_stream_ends(self):
        up, _, _ = uploader()
        lines = ['{"hex": "aabb"}', 'noise', '{"ev": "stats"}', '{"hex": "ccdd", "snr": 3}']
        feeder_client.read_lines(up, io.StringIO('\n'.join(lines) + '\n'), threading.Event())
        assert up.waiting() == 2


    def test_a_program_is_there_from_its_first_line(self):
        up, st, clock = uploader(heartbeat=60)
        up.source(False)
        seen = []

        class Lines:
            def __iter__(self):
                up.step()
                seen.append(len(st.posts))          # it has said nothing yet
                yield '{"ev": "start"}\n'
                up.step()
                seen.append(len(st.posts))          # one line, of any kind: it is there

        feeder_client.read_lines(up, Lines(), threading.Event())
        assert seen == [0, 1] and st.posts[0][2] == {'frames': []}
        clock.now += 61
        up.step()
        assert len(st.posts) == 1                   # the program has ended: nothing more is said

    def test_a_program_that_ends_at_once_was_never_there(self):
        up, st, _ = uploader()
        up.source(False)
        feeder_client.read_lines(up, io.StringIO(''), threading.Event())
        up.step()
        assert st.posts == []

    def test_a_program_that_stays_is_there_though_it_says_nothing(self):
        up, st, _ = uploader()
        up.source(False)
        gate = threading.Event()

        class Quiet:
            def __iter__(self):
                gate.wait(5)
                return iter(())

        reader = threading.Thread(target=feeder_client.read_lines, args=(up, Quiet(), threading.Event()),
                                  kwargs={'settle': 0.05})
        reader.start()
        try:
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not up._source_up:
                time.sleep(0.01)
            up.step()
            assert len(st.posts) == 1 and st.posts[0][2] == {'frames': []}
        finally:
            gate.set()
            reader.join(5)


class TestSettingUp:

    @pytest.mark.parametrize('url, address', [
        ('https://station.example', 'https://station.example/api/feeder'),
        ('https://station.example/', 'https://station.example/api/feeder'),
        ('https://station.example/mesh/', 'https://station.example/mesh/api/feeder'),
        ('https://station.example/api/feeder', 'https://station.example/api/feeder'),
        ('http://127.0.0.1:5055', 'http://127.0.0.1:5055/api/feeder'),
        ('http://localhost:5055', 'http://localhost:5055/api/feeder'),
    ])
    def test_where_to_post(self, url, address):
        assert feeder_client.post_address(url) == address

    @pytest.mark.parametrize('url', ['station.example', 'ftp://station.example', '', 'https://'])
    def test_not_an_address(self, url):
        with pytest.raises(feeder_client.FeederError):
            feeder_client.post_address(url)

    def test_the_key_is_not_sent_in_the_clear_unasked(self):
        with pytest.raises(feeder_client.FeederError):
            feeder_client.post_address('http://station.example')
        assert (feeder_client.post_address('http://station.example', allow_http=True)
                == 'http://station.example/api/feeder')

    def test_the_key_from_a_file_or_the_environment(self, tmp_path):
        path = tmp_path / 'key'
        path.write_text(KEY + '\n')
        path.chmod(0o600)
        assert feeder_client.read_key(str(path)) == KEY
        assert feeder_client.read_key(None, env={feeder_client.ENV_KEY: f' {KEY} '}) == KEY
        with pytest.raises(feeder_client.FeederError):
            feeder_client.read_key(None, env={})
        with pytest.raises(feeder_client.FeederError):
            feeder_client.read_key(str(tmp_path / 'missing'))
        path.write_text('short')
        with pytest.raises(feeder_client.FeederError):
            feeder_client.read_key(str(path))

    @pytest.mark.parametrize('bad', [KEY[:20] + '\n' + KEY[20:], KEY[:20] + ' ' + KEY[20:],
                                     KEY + '\x00', KEY[:-1] + 'é', KEY + '\ttab'])
    def test_a_key_is_one_run_of_visible_characters(self, tmp_path, bad):
        """Anything else cannot travel in a header, and the failure to send it
        would name the key in the log."""
        path = tmp_path / 'key'
        path.write_text(bad, encoding='utf-8')
        path.chmod(0o600)
        with pytest.raises(feeder_client.FeederError) as e:
            feeder_client.read_key(str(path))
        assert KEY[:20] not in str(e.value)
        with pytest.raises(ValueError):
            FeederBackend(key=bad, device_id='feeder:x')
        with pytest.raises(DeviceConfigError):
            validate_device_config({'type': 'meshcore', 'connection_type': 'feeder',
                                    'feeder_name': 'x', 'feeder_key': bad})

    def test_where_the_frames_come_from(self):
        assert feeder_client.radio_source(usb='/dev/ttyACM0')['kind'] == 'usb'
        tcp = feeder_client.radio_source(tcp='127.0.0.1:5000')
        assert (tcp['kind'], tcp['host'], tcp['port']) == ('tcp', '127.0.0.1', 5000)
        assert feeder_client.radio_source(ble='AA:BB', ble_pin='123456')['pin'] == '123456'
        for bad in ('nohost', ':5000', 'host:0', 'host:port'):
            with pytest.raises(feeder_client.FeederError):
                feeder_client.radio_source(tcp=bad)
        with pytest.raises(feeder_client.FeederError):
            feeder_client.radio_source()

    def test_lines_in_frames_out(self, tmp_path, monkeypatch):
        st = Station()
        key = tmp_path / 'key'
        key.write_text(KEY)
        key.chmod(0o600)
        real = feeder_client.Uploader
        monkeypatch.setattr(feeder_client, 'Uploader',
                            lambda address, key, **kw: real(address, key, post=st, **kw))
        lines = io.StringIO('{"hex": "aabb", "snr": 1}\n{"ev": "stats"}\n{"hex": "ccdd"}\n')
        assert feeder_client.run('https://station.example', key_file=str(key), stdin=True, stream=lines) == 0
        sent = [f['raw'] for _, _, body in st.posts for f in body['frames']]
        assert sent == ['aabb', 'ccdd']
        assert all(k == KEY and a == 'https://station.example/api/feeder' for a, k, _ in st.posts)

    def test_a_receiver_that_cannot_start_is_not_reported_as_there(self, tmp_path, monkeypatch):
        """The program piped in ended without a word (its radio is gone) and
        whatever runs the pair starts them again every minute: no start of
        the feeder may post, or the station shows a radio that hears nothing
        as connected."""
        st = Station()
        key = tmp_path / 'key'
        key.write_text(KEY)
        key.chmod(0o600)
        real = feeder_client.Uploader
        monkeypatch.setattr(feeder_client, 'Uploader',
                            lambda address, key, **kw: real(address, key, post=st, **kw))
        for _ in range(3):
            assert feeder_client.run('https://station.example', key_file=str(key), stdin=True,
                                     stream=io.StringIO('')) == 0
        assert st.posts == []


class TestCommand:

    def test_the_command_line(self):
        args = build_parser().parse_args(
            ['feeder', '--url', 'https://station.example', '--key-file', 'k', '--tcp', '127.0.0.1:5000'])
        assert (args.command, args.url, args.tcp, args.stdin) == ('feeder', 'https://station.example',
                                                                  '127.0.0.1:5000', False)
        assert build_parser().parse_args(['feeder-key']).command == 'feeder-key'

    @pytest.mark.parametrize('extra', [[], ['--usb', '/dev/ttyACM0', '--stdin']])
    def test_exactly_one_source(self, extra, capsys):
        args = build_parser().parse_args(['feeder', '--url', 'https://station.example'] + extra)
        assert _feeder_command(args) == 2
        assert 'exactly one' in capsys.readouterr().err

    def test_a_setup_mistake_is_said_plainly(self, capsys):
        args = build_parser().parse_args(['feeder', '--url', 'http://station.example', '--stdin'])
        assert _feeder_command(args) == 2
        assert 'plain http' in capsys.readouterr().err

    @pytest.mark.parametrize('argv, code', [
        (['feeder-key'], 0),
        (['feeder', '--url', 'http://station.example', '--stdin'], 2),
    ])
    def test_nothing_is_left_behind_on_the_computer_it_runs_on(self, tmp_path, argv, code):
        """Neither command belongs to a station: no log file, no database."""
        import subprocess
        import sys
        src = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'src')
        env = {k: v for k, v in os.environ.items() if not k.startswith('MESHCONSOLE_')}
        env['PYTHONPATH'] = src
        done = subprocess.run([sys.executable, '-m', 'meshconsole'] + argv, cwd=tmp_path, env=env,
                              stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60)
        assert done.returncode == code, done.stderr
        assert os.listdir(tmp_path) == []

    def test_a_key_is_long_enough_to_be_one(self, capsys):
        from meshconsole.cli import _feeder_key_command
        assert _feeder_key_command(None) == 0
        assert len(capsys.readouterr().out.strip()) >= MIN_KEY_LENGTH
