"""
Tests for the web/API layer (meshconsole.web).

A small fake orchestrator plus a real temp-file DatabaseHandler drive the
Flask test client; no radios are involved.
"""

import time
import configparser
import csv
import io
import json
import os
import queue
import threading
from datetime import datetime, timedelta

import pytest

from meshconsole import __version__
from meshconsole import web
from meshconsole.errors import RecipientUnknownError, TracerouteBusyError, UnknownDeviceError
from meshconsole.models import BackendType
from meshconsole.backbone import Backbone
from meshconsole.path_solver import PathSolver
from meshconsole.meshcore_channels import channel_hash_for, derive_secret
from tests.test_meshcore_channels import craft
from meshconsole.web import (
    AttemptLimiter, CSRF_HEADER, CSRF_VALUE, ResponseCache, TokenBucket,
    cap_gunicorn_streams, create_app, hash_password, verify_password_hash,
)

PASSWORD = 'correct horse battery'
CSRF = {CSRF_HEADER: CSRF_VALUE}
DM_SECRET = 'meet me at the usual place zebra-42'
MC_DM_SECRET = 'meshcore private walrus-17'
PUBLIC_TEXT = 'hello everyone on the channel'


def _ts(minutes_ago=0):
    return (datetime.now() - timedelta(minutes=minutes_ago)).isoformat()


def _packet(from_id, to_id, port, minutes_ago=1, backend='meshtastic', text=None, raw=None, device_id=''):
    raw = dict(raw or {})
    if text is not None:
        if backend == 'meshcore':
            raw['text'] = text
        else:
            raw.setdefault('decoded', {})['text'] = text
    return {
        'timestamp': _ts(minutes_ago), 'from_id': from_id, 'to_id': to_id,
        'from_name': from_id, 'to_name': to_id,
        'port_name': port, 'payload': text or '', 'message': text or '',
        'raw_packet': raw, 'backend': backend, 'device_id': device_id,
    }


class _Analyzer:
    _graph_generation = 0


class _FakeBackend:
    def __init__(self, device_id, backend_type, local_node_id, connected=True):
        self.device_id = device_id
        self.backend_type = backend_type
        self.local_node_id = local_node_id
        self.is_connected = connected
        self._device_name = device_id

    def get_nodes(self):
        return {}

    def get_channels(self):
        return [{'index': 0, 'name': 'Public'}]


class FakeOrchestrator:
    """The orchestrator surface web.py relies on."""

    def __init__(self, db, security=None, web_cfg=None, feed=(), channels=None):
        self.config = configparser.ConfigParser(interpolation=None)
        self.config['Security'] = dict(security or {})
        self.config['Web'] = dict(web_cfg or {})
        self.config['Channels'] = dict(channels or {})
        self.db_handler = db
        self.backends = [
            _FakeBackend('mt-1', BackendType.MESHTASTIC, '!0000aaaa'),
            _FakeBackend('mc-1', BackendType.MESHCORE, 'mc:aaaaaaaaaaaa'),
        ]
        self.local_node_id = '!0000aaaa'
        self.node_short_name_map = {}
        self.latest_packets = list(feed)
        self.latest_packets_lock = threading.Lock()
        self.max_packets_memory = 1000
        self.route_analyzer = _Analyzer()
        self.packet_listeners = []
        self.server_start_time = datetime.now() - timedelta(minutes=5)
        self.connection_start_time = datetime.now() - timedelta(minutes=4)
        self.is_connected = True
        self.backend_mode = 'dual'

        self.sent = []
        self.send_error = None
        self.traceroute_result = {'success': True, 'route': ['!11112222'], 'backend': 'meshtastic'}
        self.traceroute_error = None
        self.sse_queues = []
        self.sse_limit = 64
        self.alert_events = [{'ts': _ts(), 'kind': 'battery', 'severity': 'warning',
                              'title': 'Low battery', 'detail': '12%', 'node_id': '!11112222'}]

    # feed
    def snapshot_packets(self, offset=0, limit=None, newest_first=True):
        with self.latest_packets_lock:
            items = [dict(p) for p in self.latest_packets]
        if newest_first:
            items.reverse()
        total = len(items)
        end = None if limit is None else offset + limit
        return items[offset:end], total

    # names
    def get_local_node_ids(self):
        return [b.local_node_id for b in self.backends]

    def get_channels(self, device_id=None):
        out = []
        for b in self.backends:
            if b.backend_type == BackendType.MESHCORE:
                for ch in b.get_channels():
                    out.append({'index': ch['index'], 'name': ch['name'], 'device_id': b.device_id})
        return out

    def resolve_node_names_bulk(self, node_ids, db_fallback=True):
        return {n: n for n in node_ids}

    def resolve_node_name(self, node_id):
        return node_id

    @staticmethod
    def _json_serializer(obj):
        return str(obj)

    def decode_route(self, path_hex, hash_size=1):
        return []

    def get_mesh_graph_data(self, **kwargs):
        return {'nodes': [], 'links': []}

    # status
    def get_backend_status(self):
        return {b.backend_type.value: {'connected': b.is_connected} for b in self.backends}

    def get_backend_status_list(self):
        return [{'device_id': b.device_id, 'type': b.backend_type.value,
                 'connected': b.is_connected, 'local_node_id': b.local_node_id} for b in self.backends]

    def get_health(self):
        return {
            'status': 'ok', 'version': __version__, 'uptime_seconds': 300,
            'backends': [{'device_id': b.device_id, 'type': b.backend_type.value,
                          'connected': True, 'name': b.device_id,
                          'last_error': 'could not open /dev/ttyUSB7'} for b in self.backends],
            'sse_clients': len(self.sse_queues),
            'time': {'utc': '2026-12-07T10:00:00Z', 'utc_offset_minutes': 0},
        }

    def get_device_telemetry(self):
        return []

    def get_meshcore_devices(self):
        return []

    def get_alert_events(self):
        return list(self.alert_events)

    def get_alert_config(self):
        return {'enabled': True, 'webhook_configured': True, 'battery_below': 20, 'keywords': ['sos']}

    # sending
    def _maybe_fail(self):
        if self.send_error:
            raise self.send_error

    def send_message(self, destination_id, message, device_id=None):
        self._maybe_fail()
        self.sent.append(('dm', destination_id, message, device_id))
        return self.backends[1] if destination_id.startswith('mc:') else self.backends[0]

    def send_channel_message(self, channel_idx, message, device_id=None):
        self._maybe_fail()
        self.sent.append(('channel', channel_idx, message, device_id))
        if device_id:
            return next(b for b in self.backends if b.device_id == device_id)
        return self.backends[1]

    def set_channel(self, channel_idx, channel_name, device_id=None):
        self._maybe_fail()
        self.sent.append(('set-channel', channel_idx, channel_name, device_id))
        return True

    def send_flood_advertisement(self, device_id=None):
        self.sent.append(('flood', device_id))
        return {'success': True, 'device_id': 'mc-1'}

    def run_traceroute(self, destination_id, hop_limit=10, timeout=None, device_id=None):
        if self.traceroute_error:
            raise self.traceroute_error
        self.sent.append(('traceroute', destination_id, hop_limit))
        self.traceroute_device = device_id
        return dict(self.traceroute_result)

    def get_traceroute_results(self):
        return dict(self.traceroute_result)

    # live events
    def subscribe_sse(self):
        if len(self.sse_queues) >= self.sse_limit:
            return None
        q = queue.Queue()
        self.sse_queues.append(q)
        return q

    def unsubscribe_sse(self, q):
        if q in self.sse_queues:
            self.sse_queues.remove(q)


def _seed(db):
    """A public channel message, two DMs (one per backend), a position, a
    node announcement and telemetry."""
    rows = [
        _packet('!11112222', '^all', 'TEXT_MESSAGE_APP', 9, text=PUBLIC_TEXT),
        _packet('!11112222', '!0000aaaa', 'TEXT_MESSAGE_APP', 8, text=DM_SECRET),
        _packet('mc:bbbbbbbbbbbb', 'mc:aaaaaaaaaaaa', 'TEXT_MESSAGE', 7, backend='meshcore', text=MC_DM_SECRET),
        _packet('!11112222', '^all', 'POSITION_APP', 6,
                raw={'decoded': {'position': {'latitude': 50.7, 'longitude': -3.5, 'altitude': 30}}}),
        _packet('!11112222', '^all', 'NODEINFO_APP', 5,
                raw={'decoded': {'user': {'longName': 'Hilltop', 'shortName': 'HILL',
                                          'hwModel': 'TBEAM', 'role': 'ROUTER'}}}),
        _packet('!11112222', '^all', 'TELEMETRY_APP', 4,
                raw={'rxSnr': 6.5, 'rxRssi': -91,
                     'decoded': {'telemetry': {'deviceMetrics': {'batteryLevel': 77, 'voltage': 4.01}}}}),
    ]
    for r in rows:
        db.log_packet(r)
    db.log_message(_ts(8), '!11112222', '!0000aaaa', 'TEXT_MESSAGE_APP', DM_SECRET, backend='meshtastic')
    db.log_message(_ts(9), '!11112222', 'channel:Public', 'TEXT_MESSAGE_APP', PUBLIC_TEXT, backend='meshtastic')
    return rows


@pytest.fixture
def seeded(tmp_db):
    rows = _seed(tmp_db)
    return tmp_db, rows


def make(db, feed=(), security=None, web_cfg=None, channels=None):
    sec = {'auth_password': PASSWORD}
    if security is not None:
        sec = security
    orch = FakeOrchestrator(db, security=sec, web_cfg=web_cfg, feed=feed, channels=channels)
    app = create_app(orch)
    return orch, app, app.test_client()


def login(client, password=PASSWORD, **kw):
    return client.post('/auth/login', json={'password': password}, headers=CSRF, **kw)


# ── Infrastructure units ──────────────────────────────────────────

class TestHelpers:
    def test_response_cache_is_bounded_lru(self):
        c = ResponseCache(max_entries=3)
        for i in range(5):
            c.set(f'k{i}', i)
        assert len(c) == 3
        assert c.get('k0', ttl=60) is None
        assert c.get('k4', ttl=60) == 4

    def test_response_cache_expiry_and_generation(self):
        c = ResponseCache()
        c.set('a', 'x')
        assert c.get('a', ttl=0) is None            # expired entries are dropped
        assert len(c) == 0
        c.set('g', 'y', generation=7)
        assert c.get('g', ttl=0, generation=7) == 'y'
        assert c.get('g', ttl=0, generation=8) is None

    def test_attempt_limiter_window(self):
        now = [0.0]
        lim = AttemptLimiter(3, 60, clock=lambda: now[0])
        for _ in range(3):
            assert lim.retry_after('ip') == 0
            lim.record('ip')
        assert lim.retry_after('ip') > 0
        assert lim.retry_after('other') == 0
        now[0] = 61
        assert lim.retry_after('ip') == 0

    def test_attempt_counts_and_checks_atomically(self):
        now = [0.0]
        lim = AttemptLimiter(5, 60, clock=lambda: now[0])
        # attempt() both records and reports: exactly the limit get a 0 (allowed),
        # the rest a wait — so parallel guesses can't all pass one shared check.
        allowed = sum(1 for _ in range(30) if lim.attempt('ip') == 0)
        assert allowed == 5
        assert lim.attempt('other') == 0            # a different key is independent
        now[0] = 61
        assert lim.attempt('ip') == 0               # the window frees it

    def test_gunicorn_caps_streams_however_the_operator_set_them(self):
        class Broker:
            def __init__(self, n): self.max_subscribers = n
        class Tool:
            def __init__(self, n): self._sse = Broker(n)
        # the example config's 64 is clamped so streams can't take every thread
        t = Tool(64)
        assert cap_gunicorn_streams(t, cap=16) == 16 and t._sse.max_subscribers == 16
        # a cap already at or below the limit is left alone
        low = Tool(8)
        assert cap_gunicorn_streams(low, cap=16) == 8 and low._sse.max_subscribers == 8
        # no broker: nothing to do, no crash
        assert cap_gunicorn_streams(object()) is None

    def test_example_config_does_not_set_streams_above_the_gunicorn_cap(self):
        import configparser
        import os
        path = os.path.join(os.path.dirname(__file__), '..', 'config.example.ini')
        cp = configparser.ConfigParser(interpolation=None)
        cp.read(path)
        # Either unset (the entry point/waitress decides) or already within the cap.
        value = cp.getint('Web', 'sse_max_clients', fallback=None)
        assert value is None or value <= 16

    def test_attempt_limiter_has_a_hard_key_cap(self):
        now = [0.0]
        lim = AttemptLimiter(5, 3600, clock=lambda: now[0])
        lim.MAX_KEYS = 50                           # small cap for the test
        for i in range(500):                        # a flood of distinct, all-fresh keys
            now[0] = i * 0.001
            lim.attempt(f'ip-{i}')
        assert len(lim._events) <= lim.MAX_KEYS     # bounded, not 500
        assert f'ip-499' in lim._events             # the most recent survive the eviction

    def test_token_bucket(self):
        now = [0.0]
        b = TokenBucket(2, 60, clock=lambda: now[0])
        assert b.take('k') == 0 and b.take('k') == 0
        assert b.take('k') > 0
        now[0] = 31
        assert b.take('k') == 0

    def test_password_hash_roundtrip(self):
        h = hash_password('s3cret-value')
        assert h.startswith('scrypt$')
        assert verify_password_hash('s3cret-value', h)
        assert not verify_password_hash('wrong', h)
        assert not verify_password_hash('s3cret-value', 'not-a-hash')
        assert hash_password('s3cret-value') != h      # salted

    def test_csv_safe(self):
        assert web._csv_safe('=1+1') == "'=1+1"
        assert web._csv_safe('@cmd') == "'@cmd"
        assert web._csv_safe('plain') == 'plain'
        assert web._csv_safe(5) == 5


# ── Headers, shell, static ────────────────────────────────────────

class TestShellAndHeaders:
    def test_security_headers_everywhere(self, tmp_db):
        _, _, client = make(tmp_db)
        for path in ('/', '/auth/status', '/packets', '/does-not-exist'):
            resp = client.get(path)
            csp = resp.headers['Content-Security-Policy']
            assert "script-src 'self'" in csp and "frame-ancestors 'none'" in csp
            img_src = next(d.split() for d in csp.split(';') if d.strip().startswith('img-src'))
            assert 'https://tile.openstreetmap.org' in img_src        # the map tiles' address
            assert resp.headers['X-Content-Type-Options'] == 'nosniff'
            assert resp.headers['X-Frame-Options'] == 'DENY'
            assert resp.headers['Referrer-Policy'] == 'same-origin'
            assert 'Permissions-Policy' in resp.headers

    def test_shell_is_not_cached(self, tmp_db):
        _, _, client = make(tmp_db)
        resp = client.get('/')
        assert resp.status_code == 200
        assert 'no-store' in resp.headers['Cache-Control']

    def test_icon_and_manifest(self, tmp_db):
        _, _, client = make(tmp_db)
        icon = client.get('/static/icon-192.png')
        assert icon.status_code == 200 and icon.data[:8] == b'\x89PNG\r\n\x1a\n'
        assert client.get('/static/icon-64.png').status_code == 404
        manifest = client.get('/manifest.webmanifest')
        assert manifest.get_json()['name'] == 'MeshConsole'

    def test_static_files_and_cache_policy(self, tmp_db, tmp_path):
        _, app, client = make(tmp_db)
        app.static_folder = str(tmp_path)
        (tmp_path / 'js').mkdir()
        (tmp_path / 'vendor').mkdir()
        (tmp_path / 'js' / 'app.js').write_text('export const x = 1;')
        (tmp_path / 'vendor' / 'lib.js').write_text('var lib = 1;')
        (tmp_path / 'font.woff2').write_bytes(b'wOF2')

        own = client.get('/static/js/app.js')
        assert own.status_code == 200
        assert own.headers['Cache-Control'] == 'no-cache'
        assert own.headers.get('ETag')
        again = client.get('/static/js/app.js', headers={'If-None-Match': own.headers['ETag']})
        assert again.status_code == 304

        assert 'immutable' in client.get('/static/vendor/lib.js').headers['Cache-Control']
        assert 'immutable' in client.get('/static/font.woff2').headers['Cache-Control']
        assert client.get('/static/../web.py').status_code == 404

    def _asset_base(self, client):
        import re as _re
        found = _re.search(r'(/static/v-[^/"]+)/js/app\.js', client.get('/').get_data(as_text=True))
        assert found, "the page does not load app.js from a versioned address"
        return found.group(1)

    def test_page_loads_its_files_from_a_versioned_address(self, tmp_db):
        _, _, client = make(tmp_db)
        html = client.get('/').get_data(as_text=True)
        base = self._asset_base(client)
        assert base.startswith(f'/static/v-{__version__}-')
        assert '{{' not in html
        import re as _re
        refs = _re.findall(r'(?:src|href)="(/static/[^"]+)"', html)
        loaded = [r for r in refs if r.endswith(('.js', '.css', '.woff2'))]
        assert len(loaded) >= 10 and all(r.startswith(base + '/') for r in loaded)

        script = client.get(f'{base}/js/app.js')
        assert script.status_code == 200 and 'javascript' in script.mimetype
        assert script.headers['Cache-Control'] == 'public, max-age=31536000, immutable'
        assert client.get(f'{base}/css/tokens.css').status_code == 200
        assert client.get(f'{base}/vendor/fonts/inter-latin-wght-normal.woff2').status_code == 200
        # the worker is told the same version, and the same address still works without it
        assert base[len('/static/v-'):] in client.get('/service-worker.js').get_data(as_text=True)
        assert client.get('/static/js/app.js').get_data() == script.get_data()

    def test_versioned_address_cache_policy(self, tmp_db, tmp_path):
        import gzip as _gzip, os as _os
        _, app, client = make(tmp_db)
        app.static_folder = str(tmp_path)
        (tmp_path / 'js').mkdir()
        script = tmp_path / 'js' / 'app.js'
        source = 'export const answer = 42;\n' * 400
        script.write_text(source)
        app_assets = web.AssetVersion(lambda: app.static_folder, __version__, check_every=0)
        token = app_assets.token
        assert token.startswith(__version__ + '-') and token == app_assets.token      # stable

        # the running app agrees once its own check interval has passed
        deadline = time.time() + 5
        while True:
            resp = client.get(f'/static/v-{token}/js/app.js', headers={'Accept-Encoding': 'gzip'})
            if 'immutable' in resp.headers['Cache-Control'] or time.time() > deadline:
                break
            time.sleep(0.2)
        assert resp.headers['Cache-Control'] == 'public, max-age=31536000, immutable'
        assert resp.headers['Content-Encoding'] == 'gzip'
        assert int(resp.headers['Content-Length']) == len(resp.data)
        assert _gzip.decompress(resp.data).decode() == source

        # an address from another build still answers, but is never kept for good
        old = client.get('/static/v-0.0.0-deadbeef00/js/app.js')
        assert old.status_code == 200 and old.headers['Cache-Control'] == 'no-cache'
        assert old.get_data(as_text=True) == source
        assert client.get(f'/static/v-{token}/js/missing.js').status_code == 404
        assert client.get(f'/static/v-{token}/../web.py').status_code == 404
        assert client.get(f'/static/v-{token}/js/../../../web.py').status_code == 404

        # editing a file gives it a new address; the old one stops being permanent
        script.write_text(source + 'export const more = 1;\n')
        _os.utime(script, (1_900_000_000, 1_900_000_000))
        changed = app_assets.token
        assert changed != token and changed.startswith(__version__ + '-')
        deadline = time.time() + 5
        while True:
            stale = client.get(f'/static/v-{token}/js/app.js')
            if stale.headers['Cache-Control'] == 'no-cache' or time.time() > deadline:
                break
            time.sleep(0.2)
        assert stale.headers['Cache-Control'] == 'no-cache'
        assert stale.get_data(as_text=True).endswith('export const more = 1;\n')
        assert 'immutable' in client.get(f'/static/v-{changed}/js/app.js').headers['Cache-Control']

    def test_asset_version_is_about_content_not_timestamps(self, tmp_path):
        import os as _os
        a, b = tmp_path / 'a', tmp_path / 'b'
        for folder, stamp in ((a, 1_700_000_000), (b, 1_800_000_000)):
            (folder / 'js').mkdir(parents=True)
            (folder / 'js' / 'app.js').write_text('export const x = 1;')
            (folder / 'app.css').write_text('body { margin: 0 }')
            _os.utime(folder / 'js' / 'app.js', (stamp, stamp))
        one = web.AssetVersion(lambda: str(a), '9.9.9').token
        two = web.AssetVersion(lambda: str(b), '9.9.9').token
        assert one == two and one.startswith('9.9.9-')
        assert web.AssetVersion(lambda: str(a), '9.9.10').token != one
        (b / 'app.css').write_text('body { margin: 1px }')
        assert web.AssetVersion(lambda: str(b), '9.9.9').token != one
        # a folder that does not exist still yields a usable token
        assert web.AssetVersion(lambda: str(tmp_path / 'nope'), '9.9.9').token.startswith('9.9.9-')

    def test_static_scripts_and_styles_are_compressed(self, tmp_db, tmp_path):
        import gzip as _gzip
        _, app, client = make(tmp_db)
        app.static_folder = str(tmp_path)
        (tmp_path / 'js').mkdir()
        source = 'export const answer = 42;\n' * 400
        script = tmp_path / 'js' / 'big.js'
        script.write_text(source)
        (tmp_path / 'js' / 'tiny.js').write_text('export const x = 1;')
        (tmp_path / 'font.woff2').write_bytes(b'wOF2' * 2000)
        gz = {'Accept-Encoding': 'gzip, br'}

        plain = client.get('/static/js/big.js')
        assert 'Content-Encoding' not in plain.headers and plain.get_data(as_text=True) == source

        for _ in range(2):                              # second pass is served from memory
            packed = client.get('/static/js/big.js', headers=gz)
            assert packed.headers['Content-Encoding'] == 'gzip'
            assert 'Accept-Encoding' in packed.headers['Vary']
            assert packed.headers['Cache-Control'] == 'no-cache'
            assert int(packed.headers['Content-Length']) == len(packed.data) < len(source) // 10
            assert _gzip.decompress(packed.data).decode() == source

        # revalidation still short-circuits, and an edited file is not served stale
        etag = packed.headers['ETag']
        assert client.get('/static/js/big.js', headers={**gz, 'If-None-Match': etag}).status_code == 304
        script.write_text(source + 'export const more = 1;\n')
        import os as _os
        _os.utime(script, (1_900_000_000, 1_900_000_000))
        fresh = client.get('/static/js/big.js', headers=gz)
        assert _gzip.decompress(fresh.data).decode().endswith('export const more = 1;\n')

        # small files and already-compressed formats are left alone
        assert 'Content-Encoding' not in client.get('/static/js/tiny.js', headers=gz).headers
        assert 'Content-Encoding' not in client.get('/static/font.woff2', headers=gz).headers

    def test_service_worker_fallback_and_substitution(self, tmp_db, tmp_path, monkeypatch):
        _, _, client = make(tmp_db)
        resp = client.get('/service-worker.js')
        assert resp.status_code == 200
        assert resp.headers['Service-Worker-Allowed'] == '/'
        assert resp.headers['Cache-Control'] == 'no-cache'
        assert 'javascript' in resp.mimetype

        static = tmp_path / 'static'
        static.mkdir()
        (static / 'sw.js').write_text("const CACHE = 'mc-__VERSION__';")
        monkeypatch.setattr(web.importlib.resources, 'files', lambda name: tmp_path)
        (tmp_path / 'templates').mkdir()
        (tmp_path / 'templates' / 'index.html').write_text('v{{ version }}')
        _, _, client2 = make(tmp_db)
        body = client2.get('/service-worker.js').get_data(as_text=True)
        assert body.startswith(f"const CACHE = 'mc-{__version__}-") and body.endswith("';")
        assert '__VERSION__' not in body
        assert client2.get('/').get_data(as_text=True) == f'v{__version__}'


# ── Authentication ────────────────────────────────────────────────

class TestAuth:
    def test_login_logout_flow(self, tmp_db):
        _, _, client = make(tmp_db)
        st = client.get('/auth/status').get_json()
        assert st == {'auth_required': True, 'authenticated': False, 'auth_configured': True,
                      'transmit_enabled': True, 'public_read': True,
                      'setup_available': False, 'password_changeable': False}
        assert login(client, 'nope').status_code == 401
        resp = login(client)
        assert resp.status_code == 200
        cookie = resp.headers['Set-Cookie']
        assert 'HttpOnly' in cookie and 'SameSite=Lax' in cookie and 'Secure' not in cookie
        assert client.get('/auth/status').get_json()['authenticated'] is True
        client.post('/auth/logout', headers=CSRF)
        assert client.get('/auth/status').get_json()['authenticated'] is False

    def test_cookie_secure_over_https(self, tmp_db):
        _, _, client = make(tmp_db)
        resp = login(client, base_url='https://mesh.example')
        assert 'Secure' in resp.headers['Set-Cookie']

    def test_cookie_secure_behind_trusted_proxy(self, tmp_db):
        _, _, client = make(tmp_db, web_cfg={'trusted_proxies': '1'})
        resp = client.post('/auth/login', json={'password': PASSWORD},
                           headers={**CSRF, 'X-Forwarded-Proto': 'https', 'X-Forwarded-For': '203.0.113.9'})
        assert resp.status_code == 200
        assert 'Secure' in resp.headers['Set-Cookie']

    def test_proxy_headers_ignored_by_default(self, tmp_db):
        _, _, client = make(tmp_db)
        resp = client.post('/auth/login', json={'password': PASSWORD},
                           headers={**CSRF, 'X-Forwarded-Proto': 'https'})
        assert 'Secure' not in resp.headers['Set-Cookie']

    def test_login_rate_limit(self, tmp_db):
        _, _, client = make(tmp_db)
        for _ in range(5):
            assert login(client, 'wrong').status_code == 401
        blocked = login(client)                # even the right password waits now
        assert blocked.status_code == 429
        assert int(blocked.headers['Retry-After']) > 0

    def test_rate_limit_is_per_client_behind_proxy(self, tmp_db):
        _, _, client = make(tmp_db, web_cfg={'trusted_proxies': '1'})
        for _ in range(5):
            client.post('/auth/login', json={'password': 'x'},
                        headers={**CSRF, 'X-Forwarded-For': '198.51.100.1'})
        assert client.post('/auth/login', json={'password': 'x'},
                           headers={**CSRF, 'X-Forwarded-For': '198.51.100.1'}).status_code == 429
        assert client.post('/auth/login', json={'password': PASSWORD},
                           headers={**CSRF, 'X-Forwarded-For': '198.51.100.2'}).status_code == 200

    def test_forwarding_headers_only_believed_from_named_proxies(self, tmp_db):
        cfg = {'trusted_proxies': '1', 'trusted_proxy_ips': '203.0.113.7, 10.9.0.0/24'}
        _, _, client = make(tmp_db, web_cfg=cfg)
        wrong = {'password': 'x'}
        direct = {'REMOTE_ADDR': '198.51.100.50'}        # a visitor connecting straight to the port
        proxy = {'REMOTE_ADDR': '203.0.113.7'}

        # A direct visitor cannot dodge the login limit by inventing addresses...
        for i in range(5):
            client.post('/auth/login', json=wrong, environ_base=direct,
                        headers={**CSRF, 'X-Forwarded-For': f'192.0.2.{i}'})
        assert client.post('/auth/login', json={'password': PASSWORD}, environ_base=direct,
                           headers={**CSRF, 'X-Forwarded-For': '192.0.2.99'}).status_code == 429
        # ...nor claim https to get a Secure cookie decision made for them.
        # Visitors arriving through the proxy are still told apart.
        for _ in range(5):
            client.post('/auth/login', json=wrong, environ_base=proxy,
                        headers={**CSRF, 'X-Forwarded-For': '192.0.2.200'})
        assert client.post('/auth/login', json=wrong, environ_base=proxy,
                           headers={**CSRF, 'X-Forwarded-For': '192.0.2.200'}).status_code == 429
        ok = client.post('/auth/login', json={'password': PASSWORD}, environ_base={'REMOTE_ADDR': '10.9.0.4'},
                         headers={**CSRF, 'X-Forwarded-For': '192.0.2.201', 'X-Forwarded-Proto': 'https'})
        assert ok.status_code == 200 and 'Secure' in ok.headers['Set-Cookie']

    def test_bad_trusted_proxy_entries_are_ignored(self, tmp_db):
        cfg = {'trusted_proxies': '1', 'trusted_proxy_ips': 'not-an-ip'}
        _, _, client = make(tmp_db, web_cfg=cfg)          # falls back to trusting the one proxy hop
        resp = client.post('/auth/login', json={'password': PASSWORD},
                           headers={**CSRF, 'X-Forwarded-Proto': 'https', 'X-Forwarded-For': '203.0.113.9'})
        assert resp.status_code == 200 and 'Secure' in resp.headers['Set-Cookie']

    def test_password_hash_login(self, tmp_db):
        _, _, client = make(tmp_db, security={'auth_password_hash': hash_password(PASSWORD)})
        assert login(client, 'wrong').status_code == 401
        assert login(client).status_code == 200

    def test_invalid_hash_is_ignored(self, tmp_db):
        _, _, client = make(tmp_db, security={'auth_password_hash': 'sha256$abc'})
        assert client.get('/auth/status').get_json()['auth_configured'] is False

    def test_session_timeout(self, tmp_db, monkeypatch):
        _, _, client = make(tmp_db, security={'auth_password': PASSWORD, 'auth_timeout': '1'})
        login(client)
        assert client.get('/conversations').status_code == 200
        real = web.time.time
        monkeypatch.setattr(web.time, 'time', lambda: real() + 120)
        assert client.get('/conversations').status_code == 401
        assert client.get('/auth/status').get_json()['authenticated'] is False

    def test_malformed_login_bodies(self, tmp_db):
        _, _, client = make(tmp_db)
        assert client.post('/auth/login', data='not json', headers=CSRF).status_code == 400
        assert client.post('/auth/login', json=['x'], headers=CSRF).status_code == 400
        assert client.post('/auth/login', json={'password': 5}, headers=CSRF).status_code == 401

    def test_secret_key_persists_across_restarts(self, tmp_db):
        _, app1, client1 = make(tmp_db)
        _, app2, client2 = make(tmp_db)
        assert app1.secret_key == app2.secret_key
        key_file = os.path.join(os.path.dirname(tmp_db.db_file), web.SECRET_KEY_FILENAME)
        assert os.path.exists(key_file)
        assert (os.stat(key_file).st_mode & 0o777) == 0o600
        # A session from the first "process" is honoured by the second
        cookie = login(client1).headers['Set-Cookie'].split(';')[0]
        name, value = cookie.split('=', 1)
        client2.set_cookie(name, value)
        assert client2.get('/auth/status').get_json()['authenticated'] is True

    def test_secret_key_from_config_and_env(self, tmp_db, monkeypatch):
        _, app, _ = make(tmp_db, security={'auth_password': PASSWORD, 'secret_key': 'from-config'})
        assert app.secret_key == 'from-config'
        monkeypatch.setenv(web.ENV_SECRET_KEY, 'from-env')
        _, app, _ = make(tmp_db, security={'auth_password': PASSWORD, 'secret_key': 'from-config'})
        assert app.secret_key == 'from-env'


class TestTransmitFailsClosed:
    @pytest.mark.parametrize('security', [{}, {'auth_password': ''}, {'auth_password': 'changeme'}])
    def test_disabled_without_a_real_password(self, tmp_db, security):
        orch, _, client = make(tmp_db, security=security)
        st = client.get('/auth/status').get_json()
        assert st['transmit_enabled'] is False and st['authenticated'] is False
        for path, body in [
            ('/send-message', {'destination': '!11112222', 'message': 'hi'}),
            ('/send-channel', {'channel': 0, 'message': 'hi'}),
            ('/set-channel', {'channel': 1, 'name': 'x'}),
            ('/traceroute', {'destination': '!11112222'}),
            ('/meshcore/flood-advert', {}),
            ('/conversations/!11112222/send', {'message': 'hi'}),
        ]:
            resp = client.post(path, json=body, headers=CSRF)
            assert resp.status_code == 403, path
            assert resp.get_json()['transmit_enabled'] is False
        assert orch.sent == []
        # The default password cannot be used to sign in either
        assert login(client, 'changeme').status_code == 403
        assert client.get('/conversations').status_code == 403
        assert client.get('/export').status_code == 403

    def test_explicit_open_mode(self, tmp_db):
        orch, _, client = make(tmp_db, security={'allow_unauthenticated_send': 'true'})
        st = client.get('/auth/status').get_json()
        assert st['auth_required'] is False and st['authenticated'] is True and st['transmit_enabled'] is True
        resp = client.post('/send-message', json={'destination': '!11112222', 'message': 'hi'}, headers=CSRF)
        assert resp.status_code == 200
        assert orch.sent[0][:3] == ('dm', '!11112222', 'hi')

    def test_open_mode_ignored_when_a_password_exists(self, tmp_db):
        _, _, client = make(tmp_db, security={'auth_password': PASSWORD, 'allow_unauthenticated_send': 'true'})
        assert client.post('/send-message', json={'destination': '!1', 'message': 'hi'},
                           headers=CSRF).status_code == 401


class TestCsrf:
    def test_every_post_needs_the_header(self, tmp_db):
        orch, app, client = make(tmp_db)
        login(client)
        posts = [r.rule for r in app.url_map.iter_rules() if 'POST' in r.methods]
        assert len(posts) >= 8
        for rule in posts:
            path = rule.replace('<path:node_id>', '!11112222')
            resp = client.post(path, json={'destination': '!11112222', 'message': 'x', 'channel': 0, 'name': 'n'})
            assert resp.status_code == 403, path
            assert resp.get_json()['csrf'] is True
        assert orch.sent == []
        # logout without the header must not clear the session
        assert client.get('/auth/status').get_json()['authenticated'] is True

    def test_wrong_header_value(self, tmp_db):
        _, _, client = make(tmp_db)
        resp = client.post('/auth/login', json={'password': PASSWORD}, headers={CSRF_HEADER: 'XMLHttpRequest'})
        assert resp.status_code == 403


# ── Direct messages stay private ──────────────────────────────────

def _all_text(resp):
    return resp.get_data(as_text=True)


class TestOwnStationNameInFeed:
    def test_packets_loaded_before_the_radio_connected_get_the_station_name(self, seeded):
        db, rows = seeded
        mine = dict(rows[0], from_id='!0000aaaa', from_name='0000aaaa', to_id='^all', to_name='all',
                    port_name='ROUTING')
        theirs = dict(rows[0], from_id='!99998888', from_name='Someone', to_id='!0000aaaa',
                      to_name='0000aaaa', port_name='ROUTING')
        orch, _, client = make(db, feed=[mine, theirs])
        orch.resolve_node_names_bulk = lambda ids, db_fallback=True: {
            i: ('Hilltop Station' if i == '!0000aaaa' else i) for i in ids}
        got = client.get('/packets').get_json()['packets']
        by_from = {p['from_id']: p for p in got}
        assert by_from['!0000aaaa']['from_name'] == 'Hilltop Station'
        assert by_from['!99998888']['to_name'] == 'Hilltop Station'
        assert by_from['!99998888']['from_name'] == 'Someone'
        # the shared feed itself is not modified
        assert mine['from_name'] == '0000aaaa'


class TestDmNonDisclosure:
    def _clients(self, seeded):
        db, rows = seeded
        orch, _, anon = make(db, feed=rows)
        authed = orch_client = create_app(orch).test_client()
        login(authed)
        return orch, anon, authed

    PUBLIC_GETS = [
        '/packets',
        '/packets?limit=1000',
        '/packets?port_filter=TEXT_MESSAGE_APP',
        '/packets?port_filter=TEXT_MESSAGE',
        '/packets?port_filter=TEXT_MESSAGE_APP,TEXT_MESSAGE',
        '/packets?node_filter=!11112222',
        '/packets?node_filter=!0000aaaa',
        '/packets?node_filter=mc:bbbbbbbbbbbb',
        '/packets?backend=meshtastic',
        '/packets?backend=meshcore',
        '/packets?device_id=',
        '/api/node/!11112222',
        '/api/node/mc:bbbbbbbbbbbb',
        '/api/node/!11112222/telemetry',
        '/cinema/window',
        '/nodes', '/stats', '/status', '/channels', '/network-map-data',
        '/channel-messages/Public', '/stats/devices', '/api/health',
        '/channel-people/Public', '/api/path?path=aabb',
    ]

    def test_anonymous_never_sees_dm_text_or_dm_packets(self, seeded):
        _, anon, _ = self._clients(seeded)
        for path in self.PUBLIC_GETS:
            resp = anon.get(path)
            text = _all_text(resp)
            assert DM_SECRET not in text, path
            assert MC_DM_SECRET not in text, path
            assert resp.status_code in (200, 404), path

        for path in ('/packets', '/packets?port_filter=TEXT_MESSAGE_APP', '/packets?node_filter=!11112222'):
            for p in anon.get(path).get_json()['packets']:
                assert not (p['port_name'].startswith('TEXT_MESSAGE') and p['to_id'] == '!0000aaaa'), path

        # cinema carries no DM metadata either
        for p in anon.get('/cinema/window').get_json()['packets']:
            assert p['to_id'] not in ('!0000aaaa', 'mc:aaaaaaaaaaaa') or not p['port_name'].startswith('TEXT')

    def test_public_text_is_still_served(self, seeded):
        _, anon, _ = self._clients(seeded)
        assert PUBLIC_TEXT in _all_text(anon.get('/packets'))
        assert PUBLIC_TEXT in _all_text(anon.get('/packets?port_filter=TEXT_MESSAGE_APP'))

    def test_auth_only_routes_refuse_anonymous(self, seeded):
        _, anon, _ = self._clients(seeded)
        for path in ('/export', '/export?format=csv', '/conversations', '/conversations/!11112222',
                     '/traceroute-results', '/api/alerts'):
            resp = anon.get(path)
            assert resp.status_code == 401, path
            assert resp.get_json()['auth_required'] is True
            assert DM_SECRET not in _all_text(resp)

    def test_signed_in_sees_dms(self, seeded):
        _, _, authed = self._clients(seeded)
        assert DM_SECRET in _all_text(authed.get('/packets'))
        assert DM_SECRET in _all_text(authed.get('/packets?port_filter=TEXT_MESSAGE_APP'))
        assert MC_DM_SECRET in _all_text(authed.get('/packets?backend=meshcore'))
        assert DM_SECRET in _all_text(authed.get('/api/node/!11112222'))
        assert DM_SECRET in _all_text(authed.get('/export'))
        assert DM_SECRET in _all_text(authed.get('/conversations/!11112222'))
        dm_meta = [p for p in authed.get('/cinema/window').get_json()['packets']
                   if p['to_id'] == '!0000aaaa']
        assert dm_meta

    def test_cache_is_not_shared_across_auth_states(self, seeded):
        _, anon, authed = self._clients(seeded)
        qs = '/cinema/window?start=2020-01-01T00:00:00&end=2020-01-20T00:00:00'
        assert authed.get('/cinema/window').status_code == 200      # warm as signed-in
        anon_packets = anon.get('/cinema/window').get_json()['packets']
        assert all(p['to_id'] != '!0000aaaa' for p in anon_packets)
        assert authed.get(qs).status_code == 200

    def test_live_stream_withholds_dm_events(self, seeded):
        db, rows = seeded
        orch, app, anon = make(db, feed=rows)
        resp = anon.get('/stream', buffered=False)
        chunks = resp.response
        assert next(chunks) == b': connected\n\n'
        q = orch.sse_queues[0]
        q.put({'event': 'packet', 'from_id': '!dm', 'dm': True})
        q.put({'event': 'packet', 'from_id': '!public', 'dm': False})
        data = next(chunks).decode()
        assert '!public' in data and '!dm' not in data and '"dm"' not in data
        resp.close()

        authed = app.test_client()
        login(authed)
        resp = authed.get('/stream', buffered=False)
        chunks = resp.response
        next(chunks)
        orch.sse_queues[0].put({'event': 'packet', 'from_id': '!dm', 'dm': True})
        assert '!dm' in next(chunks).decode()
        resp.close()
        assert orch.sse_queues == []


class TestPrivateMode:
    def test_public_read_off_gates_every_data_route(self, seeded):
        db, rows = seeded
        _, app, client = make(db, feed=rows, security={'auth_password': PASSWORD, 'public_read': 'false'})
        gets = [r.rule for r in app.url_map.iter_rules()
                if 'GET' in r.methods and r.endpoint not in web._ALWAYS_OPEN]
        assert len(gets) >= 15
        for rule in gets:
            path = (rule.replace('<path:node_id>', '!11112222')
                        .replace('<path:channel_name>', 'Public'))
            assert client.get(path).status_code == 401, path

        shell = client.get('/')
        assert shell.status_code == 200
        import re as _re
        script = _re.search(r'src="(/static/v-[^"]+/js/app\.js)"', shell.get_data(as_text=True)).group(1)
        assert client.get(script).status_code == 200          # the sign-in page needs its scripts
        assert client.get('/static/icon-192.png').status_code == 200
        assert client.get('/manifest.webmanifest').status_code == 200
        assert client.get('/service-worker.js').status_code == 200
        st = client.get('/auth/status').get_json()
        assert st['public_read'] is False
        health = client.get('/api/health').get_json()
        assert set(health) == {'status', 'version'}

        login(client)
        assert client.get('/packets').status_code == 200
        assert 'database' in client.get('/api/health').get_json()


# ── Validation and clamping ───────────────────────────────────────

class TestValidation:
    def test_garbage_numbers_are_400(self, tmp_db):
        _, _, client = make(tmp_db)
        for path in ('/packets?limit=abc', '/packets?offset=1.5', '/mesh-graph?max_nodes=x',
                     '/channel-messages/Public?hours=many', '/cinema/window?max_packets=lots',
                     '/api/node/!1/telemetry?hours=x', '/packets?backend=evil',
                     '/cinema/window?start=yesterday',
                     '/cinema/window?start=2026-01-02T00:00:00&end=2026-01-01T00:00:00',
                     '/cinema/window?start=2020-01-01T00:00:00&end=2026-01-01T00:00:00'):
            resp = client.get(path)
            assert resp.status_code == 400, path
            assert resp.get_json()['success'] is False

    def test_limits_are_clamped(self, seeded):
        db, rows = seeded
        feed = [_packet('!11112222', '^all', 'POSITION_APP', 1) for _ in range(1500)]
        orch, _, client = make(db, feed=feed)
        orch.max_packets_memory = 5000
        body = client.get('/packets?limit=100000000').get_json()
        assert len(body['packets']) == 1000 and body['total'] == 1500
        assert len(client.get('/packets?limit=-5').get_json()['packets']) == 1
        assert len(client.get('/packets').get_json()['packets']) == 1000

    def test_graph_parameters_are_clamped(self, tmp_db):
        orch, _, client = make(tmp_db)
        seen = {}
        orch.get_mesh_graph_data = lambda **kw: seen.update(kw) or {'nodes': [], 'links': []}
        assert client.get('/mesh-graph?max_nodes=999999&max_hops=99&min_count=-4').status_code == 200
        assert seen['max_nodes'] == 500 and seen['max_hops'] == 6 and seen['min_count'] == 0

    def test_feed_dicts_are_not_mutated(self, seeded):
        db, rows = seeded
        orch, _, client = make(db, feed=rows)
        before = [dict(p) for p in orch.latest_packets]
        client.get('/packets')
        assert orch.latest_packets == before
        assert 'latitude' not in orch.latest_packets[3]

    def test_filtered_total_counts_all_matches(self, tmp_db):
        for i in range(30):
            tmp_db.log_packet(_packet('!11112222', '^all', 'POSITION_APP', i + 1))
        tmp_db.log_packet(_packet('!33334444', '^all', 'NODEINFO_APP', 1))
        _, _, client = make(tmp_db)
        body = client.get('/packets?port_filter=POSITION_APP&limit=5').get_json()
        assert len(body['packets']) == 5 and body['total'] == 30 and body['filtered'] is True
        assert 'total_capped' not in body
        page2 = client.get('/packets?port_filter=POSITION_APP&limit=5&offset=5').get_json()
        assert len(page2['packets']) == 5 and page2['total'] == 30
        ids = {p['id'] for p in body['packets']} | {p['id'] for p in page2['packets']}
        assert len(ids) == 10 and all(isinstance(i, int) for i in ids)
        assert client.get('/packets?node_filter=!33334444').get_json()['total'] == 1

    def test_send_validation(self, tmp_db):
        orch, _, client = make(tmp_db, security={'auth_password': PASSWORD, 'transmit_per_minute': '100'})
        login(client)
        bad = [
            ('/send-message', {'message': 'hi'}),
            ('/send-message', {'destination': '!1', 'message': ''}),
            ('/send-message', {'destination': 7, 'message': 'hi'}),
            ('/send-message', {'destination': '!1', 'message': 'x' * 229}),
            ('/send-message', {'destination': 'mc:aa', 'message': 'x' * 201}),
            ('/send-message', {'destination': '!' + 'a' * 200, 'message': 'hi'}),
            ('/send-channel', {'channel': 'zero', 'message': 'hi'}),
            ('/send-channel', {'channel': 999, 'message': 'hi'}),
            ('/send-channel', {'message': 'hi'}),
            ('/set-channel', {'channel': 1}),
            ('/traceroute', {}),
            ('/traceroute', {'destination': '!1', 'hopLimit': 99}),
            ('/conversations/!1/send', {'message': None}),
        ]
        for path, body in bad:
            resp = client.post(path, json=body, headers=CSRF)
            assert resp.status_code == 400, (path, body)
        assert client.post('/send-message', data='{{', headers={**CSRF, 'Content-Type': 'application/json'}).status_code == 400
        assert client.post('/send-message', json=None, headers=CSRF).status_code == 400
        assert orch.sent == []

    def test_oversized_body(self, tmp_db):
        _, _, client = make(tmp_db)
        login(client)
        resp = client.post('/send-message', json={'destination': '!1', 'message': 'x' * 100000}, headers=CSRF)
        assert resp.status_code == 413


# ── Sending ───────────────────────────────────────────────────────

class TestSending:
    def test_send_logs_to_thread_only_after_success(self, tmp_db):
        orch, _, client = make(tmp_db)
        login(client)
        resp = client.post('/send-message', json={'destination': '!11112222', 'message': 'on my way'}, headers=CSRF)
        assert resp.status_code == 200 and resp.get_json()['success'] is True
        thread = client.get('/conversations/!11112222').get_json()['messages']
        assert [m['message'] for m in thread] == ['on my way']
        assert thread[0]['from_id'] == '!0000aaaa'

        orch.send_error = ConnectionError('port /dev/ttyACM9 vanished')
        resp = client.post('/conversations/!11112222/send', json={'message': 'lost'}, headers=CSRF)
        assert resp.status_code == 503
        assert '/dev/ttyACM9' not in _all_text(resp)
        thread = client.get('/conversations/!11112222').get_json()['messages']
        assert [m['message'] for m in thread] == ['on my way']

    def test_failure_statuses(self, tmp_db):
        orch, _, client = make(tmp_db)
        login(client)
        orch.send_error = UnknownDeviceError('nope')
        assert client.post('/send-channel', json={'channel': 0, 'message': 'x', 'device_id': 'zz'},
                           headers=CSRF).status_code == 404
        orch.send_error = RuntimeError('Traceback: secret internals at /home/user/x.py')
        resp = client.post('/send-message', json={'destination': '!1', 'message': 'x'}, headers=CSRF)
        assert resp.status_code == 502
        body = resp.get_json()
        assert 'secret internals' not in json.dumps(body) and body['error_id'] in body['error']

    def test_channel_and_flood(self, tmp_db):
        orch, _, client = make(tmp_db)
        login(client)
        assert client.post('/send-channel', json={'channel': 0, 'message': 'hello', 'device_id': 'mc-1'},
                           headers=CSRF).status_code == 200
        assert client.post('/set-channel', json={'channel': 2, 'name': ' #test '}, headers=CSRF).status_code == 200
        assert client.post('/meshcore/flood-advert', headers=CSRF).status_code == 200
        assert orch.sent == [('channel', 0, 'hello', 'mc-1'), ('set-channel', 2, '#test', None), ('flood', None)]

    def test_transmit_rate_limit(self, tmp_db):
        orch, _, client = make(tmp_db, security={'auth_password': PASSWORD, 'transmit_per_minute': '3'})
        login(client)
        codes = [client.post('/send-channel', json={'channel': 0, 'message': 'x'}, headers=CSRF).status_code
                 for _ in range(5)]
        assert codes == [200, 200, 200, 429, 429]
        assert len(orch.sent) == 3

    def test_traceroute(self, tmp_db):
        orch, _, client = make(tmp_db)
        login(client)
        resp = client.post('/traceroute', json={'destination': '!11112222', 'hopLimit': 5}, headers=CSRF)
        assert resp.status_code == 200 and resp.get_json()['success'] is True
        assert orch.sent == [('traceroute', '!11112222', 5)]

        orch.traceroute_result = {'success': False, 'timeout': True, 'error': 'Traceroute timed out'}
        resp = client.post('/traceroute', json={'destination': '!11112222'}, headers=CSRF)
        assert resp.status_code == 504 and resp.get_json()['timeout'] is True

        orch.traceroute_error = TracerouteBusyError('busy')
        resp = client.post('/traceroute', json={'destination': '!11112222'}, headers=CSRF)
        assert resp.status_code == 409 and resp.get_json()['busy'] is True

    def test_traceroute_uses_the_device_from_the_body(self, tmp_db):
        orch, _, client = make(tmp_db)
        login(client)
        client.post('/traceroute', json={'destination': '!11112222'}, headers=CSRF)
        assert orch.traceroute_device is None
        resp = client.post('/traceroute', json={'destination': '!11112222', 'device_id': 'mt-1'}, headers=CSRF)
        assert resp.status_code == 200 and orch.traceroute_device == 'mt-1'
        orch.traceroute_error = UnknownDeviceError('nope')
        assert client.post('/traceroute', json={'destination': '!11112222', 'device_id': 'zz'},
                           headers=CSRF).status_code == 404
        assert client.post('/traceroute', json={'destination': '!11112222', 'device_id': 7},
                           headers=CSRF).status_code == 400

    def test_sent_channel_message_is_recorded(self, tmp_db):
        orch, _, client = make(tmp_db)
        login(client)
        before = client.get('/channel-messages/Public').get_json()['messages']     # warms the cache
        assert before == []
        assert client.post('/send-channel', json={'channel': 0, 'message': 'on air now', 'device_id': 'mc-1'},
                           headers=CSRF).status_code == 200
        msgs = client.get('/channel-messages/Public').get_json()['messages']
        assert [(m['message'], m['from_id'], m['backend'], m['device_id'], m['is_self']) for m in msgs] == \
            [('on air now', 'mc:aaaaaaaaaaaa', 'meshcore', 'mc-1', True)]
        # ... and from the Meshtastic radio it lands under that backend
        assert client.post('/send-channel', json={'channel': 0, 'message': 'mt side', 'device_id': 'mt-1'},
                           headers=CSRF).status_code == 200
        msgs = client.get('/channel-messages/Public?backend=meshtastic').get_json()['messages']
        assert [(m['message'], m['from_id']) for m in msgs] == [('mt side', '!0000aaaa')]

    def test_a_received_message_is_visible_at_once_despite_the_cache(self, seeded):
        db, _ = seeded
        _, _, client = make(db)
        assert len(client.get('/channel-messages/Public').get_json()['messages']) == 1     # cached now
        channels = client.get('/channels').get_json()
        db.log_message(_ts(0), '!33334444', 'channel:Public', 'TEXT_MESSAGE_APP', 'just arrived',
                       backend='meshtastic')
        msgs = client.get('/channel-messages/Public').get_json()['messages']
        assert [m['message'] for m in msgs] == [PUBLIC_TEXT, 'just arrived']
        assert client.get('/channels').get_json() != channels

    def test_failed_channel_send_is_not_recorded(self, tmp_db):
        orch, _, client = make(tmp_db)
        login(client)
        orch.send_error = ConnectionError('radio gone')
        assert client.post('/send-channel', json={'channel': 0, 'message': 'lost'},
                           headers=CSRF).status_code == 503
        assert client.get('/channel-messages/Public').get_json()['messages'] == []

    def test_channel_send_to_an_unnamed_slot_uses_the_hint(self, tmp_db):
        orch, _, client = make(tmp_db)
        login(client)
        assert client.post('/send-channel', json={'channel': 5, 'message': 'slot five', 'channel_name': 'ch5'},
                           headers=CSRF).status_code == 200
        assert [m['message'] for m in client.get('/channel-messages/ch5').get_json()['messages']] == ['slot five']
        # No name anywhere: sent, but nothing to file it under
        assert client.post('/send-channel', json={'channel': 6, 'message': 'nowhere'},
                           headers=CSRF).status_code == 200
        assert orch.sent[-1] == ('channel', 6, 'nowhere', None)


# ── First-run setup and the browser-set password ──────────────────

FIRST_RUN = {'first_run_setup': 'true'}
NEW_PASSWORD = 'a fresh operator secret'
LAN = {'REMOTE_ADDR': '192.168.1.50'}
WAN = {'REMOTE_ADDR': '203.0.113.9'}


def _auth_file(db):
    return os.path.join(os.path.dirname(db.db_file), web.AUTH_FILENAME)


def setup(client, password=NEW_PASSWORD, env=None, headers=None):
    return client.post('/auth/setup', json={'password': password},
                       headers={**CSRF, **(headers or {})}, environ_base=env or LAN)


class TestFirstRunSetup:
    @pytest.mark.parametrize('addr,local', [
        ('127.0.0.1', True), ('10.1.2.3', True), ('172.16.0.9', True), ('172.31.255.1', True),
        ('192.168.50.4', True), ('169.254.10.10', True), ('::1', True), ('fe80::1', True),
        ('fe80::1%eth0', True), ('fd12:3456::1', True), ('::ffff:192.168.1.9', True),
        ('8.8.8.8', False), ('203.0.113.9', False), ('172.32.0.1', False), ('100.64.0.1', False),
        ('2001:4860:4860::8888', False), ('::ffff:8.8.8.8', False), ('', False), (None, False),
        ('not an address', False),
    ])
    def test_local_address_classification(self, addr, local):
        assert web.is_local_address(addr) is local

    def test_off_by_default(self, tmp_db):
        _, _, client = make(tmp_db, security={})
        st = client.get('/auth/status', environ_base=LAN).get_json()
        assert st['setup_available'] is False and st['auth_configured'] is False
        assert setup(client).status_code == 403
        assert not os.path.exists(_auth_file(tmp_db))

    @pytest.mark.parametrize('security', [FIRST_RUN, {**FIRST_RUN, 'auth_password': 'changeme'},
                                          {**FIRST_RUN, 'auth_password': ''}])
    def test_offered_to_local_clients_only(self, tmp_db, security):
        _, _, client = make(tmp_db, security=security)
        assert client.get('/auth/status', environ_base=LAN).get_json()['setup_available'] is True
        assert client.get('/auth/status').get_json()['setup_available'] is True          # 127.0.0.1
        st = client.get('/auth/status', environ_base=WAN).get_json()
        assert st['setup_available'] is False and st['auth_configured'] is False
        resp = setup(client, env=WAN)
        assert resp.status_code == 403 and 'local network' in resp.get_json()['error']
        assert not os.path.exists(_auth_file(tmp_db))

    def test_forwarded_request_is_not_local_without_a_trusted_proxy(self, tmp_db):
        """Behind an undeclared reverse proxy every client looks like 127.0.0.1."""
        _, _, client = make(tmp_db, security=FIRST_RUN)
        fwd = {'X-Forwarded-For': '192.168.1.20'}
        assert client.get('/auth/status', headers=fwd).get_json()['setup_available'] is False
        assert setup(client, env={'REMOTE_ADDR': '127.0.0.1'}, headers=fwd).status_code == 403
        assert setup(client, env={'REMOTE_ADDR': '127.0.0.1'}, headers={'X-Real-IP': '10.0.0.2'}).status_code == 403
        assert not os.path.exists(_auth_file(tmp_db))

    def test_client_address_comes_from_the_trusted_proxy(self, tmp_db):
        _, _, client = make(tmp_db, security=FIRST_RUN, web_cfg={'trusted_proxies': '1'})
        public = {'X-Forwarded-For': '198.51.100.7'}
        private = {'X-Forwarded-For': '192.168.1.20'}
        assert client.get('/auth/status', headers=public).get_json()['setup_available'] is False
        assert client.get('/auth/status', headers=private).get_json()['setup_available'] is True
        assert setup(client, env={'REMOTE_ADDR': '127.0.0.1'}, headers=public).status_code == 403
        # A forged extra hop does not help: only the address the proxy appended counts
        assert setup(client, env={'REMOTE_ADDR': '127.0.0.1'},
                     headers={'X-Forwarded-For': '192.168.1.20, 198.51.100.7'}).status_code == 403
        assert setup(client, env={'REMOTE_ADDR': '127.0.0.1'}, headers=private).status_code == 200

    def test_setup_signs_in_and_enables_transmit_without_a_restart(self, tmp_db):
        orch, _, client = make(tmp_db, security=FIRST_RUN)
        assert client.post('/send-message', json={'destination': '!11112222', 'message': 'x'},
                           headers=CSRF).status_code == 403
        resp = setup(client)
        assert resp.status_code == 200 and resp.get_json()['authenticated'] is True
        st = client.get('/auth/status', environ_base=LAN).get_json()
        assert st == {'auth_required': True, 'authenticated': True, 'auth_configured': True,
                      'transmit_enabled': True, 'public_read': True,
                      'setup_available': False, 'password_changeable': True}
        assert client.post('/send-message', json={'destination': '!11112222', 'message': 'x'},
                           headers=CSRF).status_code == 200
        assert orch.sent[-1][:3] == ('dm', '!11112222', 'x')
        # the file: a salted hash, private, and not the password
        path = _auth_file(tmp_db)
        stored = open(path).read().strip()
        assert stored.startswith('scrypt$') and NEW_PASSWORD not in stored
        assert verify_password_hash(NEW_PASSWORD, stored)
        assert (os.stat(path).st_mode & 0o777) == 0o600
        assert [f for f in os.listdir(os.path.dirname(path)) if f.endswith('.tmp')] == []
        # a second browser has to log in with it
        other = client.application.test_client()
        assert other.get('/auth/status').get_json()['authenticated'] is False
        assert login(other, 'wrong').status_code == 401
        assert login(other, NEW_PASSWORD).status_code == 200

    def test_second_setup_is_refused(self, tmp_db):
        _, app, client = make(tmp_db, security=FIRST_RUN)
        assert setup(client).status_code == 200
        again = setup(app.test_client(), 'someone else was here')
        assert again.status_code == 409
        assert verify_password_hash(NEW_PASSWORD, open(_auth_file(tmp_db)).read().strip())

    @pytest.mark.parametrize('security', [{**FIRST_RUN, 'auth_password': PASSWORD},
                                          {**FIRST_RUN, 'auth_password_hash': hash_password(PASSWORD)}])
    def test_setup_refused_when_config_has_a_password(self, tmp_db, security):
        _, _, client = make(tmp_db, security=security)
        st = client.get('/auth/status', environ_base=LAN).get_json()
        assert st['setup_available'] is False and st['password_changeable'] is False
        assert setup(client).status_code == 409
        assert not os.path.exists(_auth_file(tmp_db))

    @pytest.mark.parametrize('bad', ['short', '', 'x' * 129, 'changeme', 'password', None, 12345678, ['abcdefgh']])
    def test_password_rules(self, tmp_db, bad):
        _, _, client = make(tmp_db, security=FIRST_RUN)
        assert setup(client, bad).status_code == 400
        assert client.get('/auth/status', environ_base=LAN).get_json()['setup_available'] is True
        assert not os.path.exists(_auth_file(tmp_db))

    @pytest.mark.parametrize('ok', ['x' * 8, 'x' * 128, 'pässwörd mit ümlauten'])
    def test_length_limits_are_inclusive(self, tmp_db, ok):
        _, app, client = make(tmp_db, security=FIRST_RUN)
        assert setup(client, ok).status_code == 200
        assert login(app.test_client(), ok).status_code == 200

    def test_needs_the_csrf_header_and_a_json_object(self, tmp_db):
        _, _, client = make(tmp_db, security=FIRST_RUN)
        assert client.post('/auth/setup', json={'password': NEW_PASSWORD}, environ_base=LAN).status_code == 403
        assert client.post('/auth/setup', data='nope', headers=CSRF, environ_base=LAN).status_code == 400
        assert not os.path.exists(_auth_file(tmp_db))

    def test_refused_setup_never_counts_against_the_login_limit(self, tmp_db):
        """Spamming /auth/setup must not be a way to lock the operator out."""
        # 409: a password exists (config)
        _, _, client = make(tmp_db, security={**FIRST_RUN, 'auth_password': PASSWORD})
        assert [setup(client).status_code for _ in range(12)] == [409] * 12
        assert login(client, environ_base=LAN).status_code == 200        # same address, right password

        # 403: setup is not enabled
        _, _, client = make(tmp_db, security={'auth_password': ''})
        assert [setup(client).status_code for _ in range(12)] == [403] * 12

    def test_spam_after_setup_does_not_block_the_operator(self, tmp_db):
        _, app, client = make(tmp_db, security=FIRST_RUN)
        assert [setup(client, env=WAN).status_code for _ in range(12)] == [403] * 12   # not local: no strikes
        assert setup(client).status_code == 200
        intruder = app.test_client()
        assert [setup(intruder, 'let me in please').status_code for _ in range(12)] == [409] * 12
        assert [setup(intruder, 'let me in please', env=WAN).status_code for _ in range(12)] == [409] * 12
        for env in (LAN, WAN):
            assert login(app.test_client(), NEW_PASSWORD, environ_base=env).status_code == 200

    def test_wrong_logins_are_still_limited_per_address(self, tmp_db):
        _, app, client = make(tmp_db, security=FIRST_RUN)
        assert setup(client).status_code == 200
        attacker = app.test_client()
        for _ in range(5):
            assert login(attacker, 'guess', environ_base=WAN).status_code == 401
        assert login(attacker, NEW_PASSWORD, environ_base=WAN).status_code == 429
        # a different address is a different client: the right password gets in
        assert login(app.test_client(), NEW_PASSWORD, environ_base=LAN).status_code == 200

    def test_works_with_private_reads(self, tmp_db):
        _, _, client = make(tmp_db, security={**FIRST_RUN, 'public_read': 'false'})
        assert client.get('/packets', environ_base=LAN).status_code == 403
        assert setup(client).status_code == 200
        assert client.get('/packets', environ_base=LAN).status_code == 200

    def test_stored_password_survives_a_restart(self, tmp_db):
        _, _, client1 = make(tmp_db, security=FIRST_RUN)
        cookie = setup(client1).headers['Set-Cookie'].split(';')[0]
        _, _, client2 = make(tmp_db, security=FIRST_RUN)                 # "restart"
        st = client2.get('/auth/status', environ_base=LAN).get_json()
        assert st['auth_configured'] is True and st['setup_available'] is False
        assert st['password_changeable'] is True and st['authenticated'] is False
        assert setup(client2, 'try to take over').status_code == 409
        assert login(client2, NEW_PASSWORD).status_code == 200
        # the session from before the restart is still good too
        client3 = make(tmp_db, security=FIRST_RUN)[2]
        name, value = cookie.split('=', 1)
        client3.set_cookie(name, value)
        assert client3.get('/auth/status').get_json()['authenticated'] is True

    def test_stored_password_is_used_even_when_setup_is_switched_off_again(self, tmp_db):
        _, _, client = make(tmp_db, security=FIRST_RUN)
        assert setup(client).status_code == 200
        _, _, later = make(tmp_db, security={})
        assert later.get('/auth/status').get_json()['auth_configured'] is True
        assert login(later, NEW_PASSWORD).status_code == 200

    def test_config_password_takes_precedence_over_the_stored_one(self, tmp_db):
        _, _, client = make(tmp_db, security=FIRST_RUN)
        assert setup(client).status_code == 200
        for security in ({**FIRST_RUN, 'auth_password': PASSWORD},
                         {**FIRST_RUN, 'auth_password_hash': hash_password(PASSWORD)}):
            _, _, c = make(tmp_db, security=security)
            st = c.get('/auth/status', environ_base=LAN).get_json()
            assert st['auth_configured'] is True and st['password_changeable'] is False
            assert login(c, NEW_PASSWORD).status_code == 401
            assert login(c, PASSWORD).status_code == 200
            assert c.post('/auth/change-password', json={'current': PASSWORD, 'new': 'another one entirely'},
                          headers=CSRF).status_code == 403
        # the placeholder password does not count as a configured one
        _, _, c = make(tmp_db, security={'auth_password': 'changeme'})
        assert login(c, NEW_PASSWORD).status_code == 200

    def test_damaged_file_is_ignored(self, tmp_db):
        with open(_auth_file(tmp_db), 'w') as f:
            f.write('not a hash\n')
        _, _, client = make(tmp_db, security=FIRST_RUN)
        st = client.get('/auth/status', environ_base=LAN).get_json()
        assert st['auth_configured'] is False and st['setup_available'] is True

    def test_login_403_says_whether_setup_is_possible(self, tmp_db):
        _, _, client = make(tmp_db, security=FIRST_RUN)
        body = client.post('/auth/login', json={'password': 'x'}, headers=CSRF, environ_base=LAN).get_json()
        assert body['setup_available'] is True and body['auth_configured'] is False
        body = client.post('/auth/login', json={'password': 'x'}, headers=CSRF, environ_base=WAN).get_json()
        assert body['setup_available'] is False

    def test_open_access_until_a_password_is_chosen(self, tmp_db):
        _, _, client = make(tmp_db, security={**FIRST_RUN, 'allow_unauthenticated_send': 'true'})
        st = client.get('/auth/status', environ_base=LAN).get_json()
        assert st['auth_required'] is False and st['setup_available'] is True
        assert setup(client).status_code == 200
        st = client.application.test_client().get('/auth/status', environ_base=LAN).get_json()
        assert st['auth_required'] is True and st['authenticated'] is False


class TestChangePassword:
    def _ready(self, tmp_db):
        orch, app, client = make(tmp_db, security=FIRST_RUN)
        assert setup(client).status_code == 200
        return app, client

    def change(self, client, current=NEW_PASSWORD, new='second operator secret'):
        return client.post('/auth/change-password', json={'current': current, 'new': new}, headers=CSRF)

    def test_change_keeps_caller_and_signs_out_everyone_else(self, tmp_db):
        app, client = self._ready(tmp_db)
        other = app.test_client()
        assert login(other, NEW_PASSWORD).status_code == 200
        assert other.get('/conversations').status_code == 200

        resp = self.change(client)
        assert resp.status_code == 200 and resp.get_json()['authenticated'] is True
        assert client.get('/conversations').status_code == 200                 # caller stays in
        assert other.get('/conversations').status_code == 401                  # everyone else is out
        assert other.get('/auth/status').get_json()['authenticated'] is False
        assert login(other, NEW_PASSWORD).status_code == 401
        assert login(other, 'second operator secret').status_code == 200
        assert verify_password_hash('second operator secret', open(_auth_file(tmp_db)).read().strip())
        # and it holds across a restart
        _, _, later = make(tmp_db, security=FIRST_RUN)
        assert login(later, 'second operator secret').status_code == 200

    def test_requires_login(self, tmp_db):
        app, _ = self._ready(tmp_db)
        assert self.change(app.test_client()).status_code == 401

    def test_wrong_current_password(self, tmp_db):
        _, client = self._ready(tmp_db)
        resp = self.change(client, current='not it')
        assert resp.status_code == 401 and resp.get_json()['field'] == 'current'
        assert client.get('/auth/status').get_json()['authenticated'] is True   # still signed in
        assert verify_password_hash(NEW_PASSWORD, open(_auth_file(tmp_db)).read().strip())

    @pytest.mark.parametrize('bad', ['short', 'x' * 129, 'changeme', None, 7])
    def test_new_password_rules(self, tmp_db, bad):
        _, client = self._ready(tmp_db)
        resp = self.change(client, new=bad)
        assert resp.status_code == 400 and resp.get_json()['field'] == 'new'
        assert verify_password_hash(NEW_PASSWORD, open(_auth_file(tmp_db)).read().strip())

    def test_a_rejected_new_password_does_not_lock_out_a_correct_current(self, tmp_db):
        # Regression: the limiter records every attempt up front, but a correct
        # current password with a rejected new one is not a guess. It must not
        # count toward lockout, or an operator fumbling the rules gets a 429.
        _, client = self._ready(tmp_db)
        for _ in range(8):
            assert self.change(client, new='short').status_code == 400   # right current, bad new
        assert self.change(client).status_code == 200                    # still free to change it

    def test_guessing_the_current_password_is_rate_limited_per_session(self, tmp_db):
        app, client = self._ready(tmp_db)
        for _ in range(5):
            assert self.change(client, current='guess').status_code == 401
        assert self.change(client).status_code == 429
        # ...but those guesses are that session's alone: the same address can
        # still sign in, and another signed-in browser can still change it
        other = app.test_client()
        assert login(other, NEW_PASSWORD).status_code == 200
        assert self.change(other).status_code == 200

    def test_not_available_for_a_config_password(self, tmp_db):
        _, _, client = make(tmp_db)
        login(client)
        resp = client.post('/auth/change-password', json={'current': PASSWORD, 'new': 'another one entirely'},
                           headers=CSRF)
        assert resp.status_code == 403 and 'config.ini' in resp.get_json()['error']
        assert not os.path.exists(_auth_file(tmp_db))

    def test_needs_the_csrf_header(self, tmp_db):
        _, client = self._ready(tmp_db)
        assert client.post('/auth/change-password',
                           json={'current': NEW_PASSWORD, 'new': 'second operator secret'}).status_code == 403


class TestResetPasswordCommand:
    def test_removes_the_stored_password_only(self, tmp_db, tmp_path, monkeypatch, capsys):
        from meshconsole import cli
        from meshconsole.config import ENV_CONFIG_FILE
        _, _, client = make(tmp_db, security=FIRST_RUN)
        assert setup(client).status_code == 200
        cfg_file = tmp_path / 'config.ini'
        cfg_file.write_text(f"[Database]\nfile = {tmp_db.db_file}\n[Security]\nfirst_run_setup = true\n")
        monkeypatch.setenv(ENV_CONFIG_FILE, str(cfg_file))
        assert web.stored_password_path(tmp_db.db_file) == _auth_file(tmp_db)
        assert cli._reset_password_command(None) == 0
        assert not os.path.exists(_auth_file(tmp_db))
        assert os.path.exists(tmp_db.db_file)
        assert 'Removed' in capsys.readouterr().out
        assert cli._reset_password_command(None) == 0            # nothing left: still fine
        # after the "restart" the appliance is back at first-run setup
        _, _, fresh = make(tmp_db, security=FIRST_RUN)
        assert fresh.get('/auth/status', environ_base=LAN).get_json()['setup_available'] is True

    def test_no_storage_for_in_memory_databases(self):
        assert web.stored_password_path(':memory:') is None
        assert web.stored_password_path('') is None


# ── Live stream ───────────────────────────────────────────────────

class TestStream:
    def test_503_when_broker_is_full(self, tmp_db):
        orch, _, client = make(tmp_db)
        orch.sse_limit = 0
        resp = client.get('/stream')
        assert resp.status_code == 503
        assert resp.headers['Retry-After']

    def test_per_address_cap_and_release(self, tmp_db):
        orch, _, client = make(tmp_db, web_cfg={'sse_max_per_ip': '2'})
        env = {'REMOTE_ADDR': '203.0.113.5'}
        open_streams = [client.get('/stream', buffered=False, environ_base=env) for _ in range(2)]
        assert all(r.status_code == 200 for r in open_streams)
        assert client.get('/stream', environ_base=env).status_code == 503
        # another address is unaffected
        other = client.get('/stream', buffered=False, environ_base={'REMOTE_ADDR': '203.0.113.6'})
        assert other.status_code == 200
        # closing a stream that never started still frees its slot
        for r in open_streams + [other]:
            r.close()
        assert orch.sse_queues == []
        again = client.get('/stream', buffered=False, environ_base=env)
        assert again.status_code == 200
        again.close()

    def test_loopback_is_not_capped(self, tmp_db):
        orch, _, client = make(tmp_db, web_cfg={'sse_max_per_ip': '1'})
        streams = [client.get('/stream', buffered=False) for _ in range(3)]
        assert all(r.status_code == 200 for r in streams)
        for r in streams:
            r.close()


# ── Export ────────────────────────────────────────────────────────

class TestExport:
    def test_json_export(self, seeded):
        db, rows = seeded
        _, _, client = make(db)
        login(client)
        resp = client.get('/export')
        assert resp.status_code == 200
        assert 'attachment' in resp.headers['Content-Disposition']
        data = json.loads(resp.get_data(as_text=True))
        assert len(data) == len(rows)
        assert set(data[0]) == {'timestamp', 'from_id', 'to_id', 'port_name', 'payload',
                                'backend', 'device_id', 'raw_packet'}
        assert isinstance(data[0]['raw_packet'], dict)

    def test_csv_export_columns_and_formula_guard(self, tmp_db):
        tmp_db.log_packet(_packet('=HYPERLINK("http://evil")', '^all', 'TEXT_MESSAGE_APP', 1, text='@SUM(A1)'))
        _, _, client = make(tmp_db)
        login(client)
        resp = client.get('/export?format=csv')
        assert resp.mimetype == 'text/csv'
        table = list(csv.reader(io.StringIO(resp.get_data(as_text=True))))
        assert table[0] == ['timestamp', 'from_id', 'to_id', 'port_name', 'payload',
                            'backend', 'device_id', 'raw_packet']
        row = table[1]
        assert len(row) == 8
        assert row[1].startswith("'=") and row[4].startswith("'@")
        assert json.loads(row[7])['decoded']['text'] == '@SUM(A1)'      # decoded, not a blob repr

    def test_mesh_graph_counts_read_through_the_pool_not_the_writer_lock(self, tmp_db):
        # The topology edge query (open to anonymous visitors) pulls 30 days of
        # blobs; it must go through the read pool, not block packet ingest.
        import meshconsole.mesh_graph as mg
        acquired = []
        real = tmp_db.lock

        class Probe:
            def __enter__(self): acquired.append(1); return real.__enter__()
            def __exit__(self, *a): return real.__exit__(*a)

        tmp_db.lock = Probe()
        host = type('H', (), {'db_handler': tmp_db})()
        mg.build_device_edge_counts(host, ['meshcore:aa'], days=30)
        assert acquired == []            # the writer lock was never taken

    def test_export_pages_the_window_in_bounded_chunks(self, tmp_db):
        # M9: /export must page the window, never fetchall it into memory.
        import contextlib
        for i in range(55):
            tmp_db.log_packet(_packet(f'!{i:08x}', '^all', 'TELEMETRY_APP', i + 1))
        sizes = []
        real = tmp_db._reader

        @contextlib.contextmanager
        def probe():
            with real() as cur:
                class C:
                    def execute(self, sql, params=()):
                        return cur.execute(sql, params)
                    def fetchall(self):
                        rows = cur.fetchall(); sizes.append(len(rows)); return rows
                    def __getattr__(self, n):
                        return getattr(cur, n)
                yield C()

        tmp_db._reader = probe
        got = list(tmp_db.iter_packets(hours=720, chunk=20))
        assert len(got) == 55                       # every row, lazily
        assert sizes and max(sizes) <= 20           # never more than one chunk resident
        assert got[0][0] >= got[-1][0]              # newest first (timestamp is column 0)

    def test_bad_format_and_reuse(self, tmp_db):
        _, _, client = make(tmp_db)
        login(client)
        assert client.get('/export?format=xml').status_code == 400
        assert client.get('/export').status_code == 200
        assert client.get('/export').status_code == 200        # lock released after each


# ── New endpoints ─────────────────────────────────────────────────

class TestNewEndpoints:
    def test_health(self, seeded):
        db, _ = seeded
        _, _, client = make(db)
        health = client.get('/api/health').get_json()
        assert health['status'] == 'ok' and health['version'] == __version__
        assert set(health['database']) == {'size_bytes', 'packets', 'messages', 'retention_days', 'oldest_packet'}
        assert health['database']['packets'] == 6
        assert 'utc_offset_minutes' in health['time']
        assert all('last_error' not in b for b in health['backends'])     # no device paths for the public
        login(client)
        assert client.get('/api/health').get_json()['backends'][0]['last_error']

    def test_node_detail(self, seeded):
        db, _ = seeded
        _, _, client = make(db)
        node = client.get('/api/node/!11112222').get_json()
        assert set(node) == {'id', 'name', 'short_name', 'backend', 'hw_model', 'role', 'first_seen',
                             'last_seen', 'last_relayed', 'position', 'telemetry', 'packets_24h', 'port_counts',
                             'neighbors', 'recent_packets', 'channel_messages', 'said_last', 'said_24h',
                             'name_only'}
        assert node['name_only'] is False
        assert node['name'] == 'Hilltop' and node['short_name'] == 'HILL'
        assert node['hw_model'] == 'TBEAM' and node['role'] == 'ROUTER' and node['backend'] == 'meshtastic'
        assert node['position']['lat'] == pytest.approx(50.7)
        assert node['telemetry']['battery'] == 77 and node['telemetry']['snr'] == 6.5
        assert node['packets_24h'] == 5 and node['port_counts']['POSITION_APP'] == 1
        assert node['neighbors'] == []
        assert 0 < len(node['recent_packets']) <= 20
        assert all('id' in p for p in node['recent_packets'])

    def test_unknown_node_is_404(self, tmp_db):
        _, _, client = make(tmp_db)
        assert client.get('/api/node/!deadbeef').status_code == 404

    def test_node_telemetry(self, seeded):
        db, _ = seeded
        _, _, client = make(db)
        body = client.get('/api/node/!11112222/telemetry?hours=6').get_json()
        assert body['node_id'] == '!11112222' and body['hours'] == 6
        assert body['points'] and set(body['points'][0]) >= {
            'ts', 'battery', 'voltage', 'channel_util', 'air_util_tx',
            'temperature', 'humidity', 'pressure', 'snr', 'rssi'}
        assert client.get('/api/node/!11112222/telemetry?hours=99999').get_json()['hours'] == 720

    def test_alerts(self, tmp_db):
        _, _, client = make(tmp_db)
        assert client.get('/api/alerts').status_code == 401
        login(client)
        body = client.get('/api/alerts').get_json()
        assert body['enabled'] is True and body['webhook_configured'] is True
        assert body['rules'] == {'battery_below': 20, 'keywords': ['sos']}
        assert body['events'][0]['kind'] == 'battery'

    def test_status_additions(self, tmp_db):
        _, _, client = make(tmp_db)
        st = client.get('/status').get_json()
        assert st['version'] == __version__ and isinstance(st['utc_offset_minutes'], int)
        assert st['connected'] is True and 'backends_list' in st

    def test_last_seen_is_the_newest_packet_not_the_last_announcement(self, seeded):
        db, rows = seeded
        _, _, client = make(db)
        [node] = [n for n in client.get('/nodes').get_json()['nodes'] if n['id'] == '!11112222']
        announced, newest = rows[4]['timestamp'], rows[5]['timestamp']      # NODEINFO, then TELEMETRY
        assert node['lastSeen'] == newest and newest > announced
        # and the backend filter still applies
        assert [n['id'] for n in client.get('/nodes?backend=meshcore').get_json()['nodes']] == []

    DAY = 24 * 60

    def _quiet(self, db, node_id, announced_days, heard_days, name='Sleeper'):
        """A node that announced itself once, and sent something else since."""
        announced = _packet(node_id, '^all', 'NODEINFO_APP', announced_days * self.DAY,
                            raw={'decoded': {'user': {'longName': name, 'shortName': name[:3].upper()}}})
        heard = _packet(node_id, '^all', 'TELEMETRY_APP', heard_days * self.DAY)
        db.log_packet(announced)
        db.log_packet(heard)
        return announced['timestamp'], heard['timestamp']

    @staticmethod
    def _last_seen(client, query=''):
        return {n['id']: n['lastSeen'] for n in client.get('/nodes' + query).get_json()['nodes']}

    def test_last_seen_counts_every_packet_for_as_long_as_a_node_is_listed(self, tmp_db):
        # Announced itself six weeks ago and reported telemetry a fortnight ago: heard a fortnight ago.
        # By its announcement alone it would be left out of every list as silent for thirty days.
        _, fortnight = self._quiet(tmp_db, '!55556666', 42, 14)
        # Silent for longer than nodes are listed for: it keeps the time it last announced itself.
        announced, _ = self._quiet(tmp_db, '!77778888', 60, 45, name='Gone')
        _, _, client = make(tmp_db)
        body = client.get('/nodes').get_json()
        assert body['hide_after_days'] == 30
        seen = {n['id']: n['lastSeen'] for n in body['nodes']}
        assert seen['!55556666'] == fortnight
        assert seen['!77778888'] == announced

    def test_every_node_is_returned_however_long_silent(self, tmp_db):
        # Leaving a node out of the lists is the page's doing: names and senders are matched against all of them.
        self._quiet(tmp_db, '!77778888', 400, 399, name='Gone')
        _, _, client = make(tmp_db)
        assert '!77778888' in self._last_seen(client)
        assert client.get('/api/node/!77778888').status_code == 200

    def test_how_long_a_node_is_listed_for_is_the_stations_choice(self, tmp_db):
        _, heard = self._quiet(tmp_db, '!55556666', 80, 50)
        for value, days in (('90', 90), ('0', 0), ('-4', 0), ('soon', 30), ('', 30)):
            _, _, client = make(tmp_db, web_cfg={'hide_nodes_after_days': value})
            assert client.get('/nodes').get_json()['hide_after_days'] == days, value
        # A longer period reads further back for what was heard...
        _, _, client = make(tmp_db, web_cfg={'hide_nodes_after_days': '90'})
        assert self._last_seen(client)['!55556666'] == heard
        # ...and with every node listed, the day within which a node is online or quiet is all that is read.
        announced, _ = self._quiet(tmp_db, '!99990000', 3, 2, name='Dozer')
        _, _, client = make(tmp_db, web_cfg={'hide_nodes_after_days': '0'})
        assert self._last_seen(client)['!99990000'] == announced

    def test_what_arrives_later_is_read_without_starting_again(self, tmp_db):
        self._quiet(tmp_db, '!55556666', 42, 14)
        _, _, client = make(tmp_db)
        first = self._last_seen(client)['!55556666']
        fresh = _packet('!55556666', '^all', 'TELEMETRY_APP', 1)
        tmp_db.log_packet(fresh)
        # Another answer of the same server (a different one is kept for each network): only the new packet is read.
        later = self._last_seen(client, '?backend=meshtastic')
        assert later['!55556666'] == fresh['timestamp'] > first

    def test_a_repeater_seen_passing_packets_on_has_been_heard(self, tmp_db):
        # Its own announcement was last heard in the spring, and routes go through it every day:
        # it is not left out of the lists while paths are drawn through it.
        for key, name in (('aa1100000000', 'Tor Relay'), ('bb2200000000', 'Moor Top')):
            tmp_db.log_packet(_packet(f'mc:{key}', 'broadcast', 'NODEINFO', 200 * self.DAY, backend='meshcore',
                                      raw={'adv_name': name, 'adv_key': key.ljust(64, '0')}))
        _, _, client = make(tmp_db)
        announced = self._last_seen(client)
        seen, earlier = _ts(2 * self.DAY), _ts(5 * self.DAY)
        # Tor Relay: named by three bytes.  Moor Top: by two, on one day only, which is too little to go by.
        tmp_db.batch_upsert_relay_seen([('aa1100000000', seen, earlier, seen), ('bb2200000000', seen, '', '')])
        _, _, client = make(tmp_db)
        later = self._last_seen(client)
        assert later['mc:aa1100000000'] == seen > announced['mc:aa1100000000']
        assert later['mc:bb2200000000'] == announced['mc:bb2200000000']
        assert 'mc:aa1100000000' not in self._last_seen(client, '?backend=meshtastic')

    def test_a_node_detail_says_when_it_was_last_seen_relaying(self, tmp_db):
        # A repeater last heard from in the spring but relaying every day: its
        # panel should be able to say "probably still up", so last_relayed is
        # returned alongside last_seen (which stays the node's own announcement).
        for key, name in (('aa1100000000', 'Tor Relay'), ('bb2200000000', 'Moor Top')):
            tmp_db.log_packet(_packet(f'mc:{key}', 'broadcast', 'NODEINFO', 200 * self.DAY, backend='meshcore',
                                      raw={'adv_name': name, 'adv_key': key.ljust(64, '0')}))
        seen, earlier = _ts(2 * self.DAY), _ts(5 * self.DAY)
        # Tor Relay: three bytes -> a sighting.  Moor Top: two bytes once -> too little to go by.
        tmp_db.batch_upsert_relay_seen([('aa1100000000', seen, earlier, seen), ('bb2200000000', seen, '', '')])
        _, _, client = make(tmp_db)
        tor = client.get('/api/node/mc:aa1100000000').get_json()
        assert tor['last_relayed'] == seen
        assert tor['last_seen'] == tmp_db.fetch_node_summary('mc:aa1100000000')['last_seen']  # own packet, untouched
        assert tor['last_seen'] < seen                                   # heard from long before it was seen relaying
        moor = client.get('/api/node/mc:bb2200000000').get_json()
        assert moor['last_relayed'] is None                             # too little to go by: not called a sighting

    def test_a_meshtastic_node_detail_has_no_relay_sighting(self, tmp_db):
        # Relaying sightings are a MeshCore notion; a Meshtastic node's panel
        # simply gets a null, never a stray value.
        tmp_db.log_packet(_packet('!12341234', '^all', 'NODEINFO_APP', 10 * self.DAY,
                                  raw={'decoded': {'user': {'longName': 'Shack'}}}))
        _, _, client = make(tmp_db)
        assert client.get('/api/node/!12341234').get_json()['last_relayed'] is None

    def test_nodes_include_role(self, seeded):
        db, _ = seeded
        _, _, client = make(db)
        nodes = client.get('/nodes').get_json()['nodes']
        assert nodes[0]['longName'] == 'Hilltop' and nodes[0]['role'] == 'ROUTER'


# ── Caching and errors ────────────────────────────────────────────

class TestMessagePaths:
    """How a channel message got here: its packet, and the repeaters on its path."""

    A, B = 'aa11' + '0' * 60, 'bb22' + '0' * 60

    def _mesh(self, db):
        db.upsert_node(self.A, 'meshcore', 'Tor Relay', 50.5, -4.0)
        db.upsert_node(self.B, 'meshcore', 'Moor Top', 50.6, -3.8)
        db.upsert_node('aa99' + '0' * 60, 'meshcore', 'Far Away', 57.0, -3.0)
        now = _ts()
        db.batch_upsert_path_steps([(self.A[:12], self.B[:12], 3, now), (self.B[:12], '@station', 2, now)])

    def test_the_table_that_held_links_without_their_direction_is_gone(self, tmp_db):
        tables = {r[0] for r in tmp_db.cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert 'path_steps' in tables and 'path_links' not in tables

    def test_a_station_position_can_be_given_in_the_configuration(self, tmp_db):
        self._mesh(tmp_db)
        orch = FakeOrchestrator(tmp_db, security={'auth_password': PASSWORD})
        orch.config.add_section('Station')
        orch.config.set('Station', 'latitude', '50.72')
        orch.config.set('Station', 'longitude', '-3.53')
        client = create_app(orch).test_client()
        station = client.get('/api/path?path=aabb').get_json()['station']
        assert (station['lat'], station['lon'], station['id']) == (50.72, -3.53, 'mc:aaaaaaaaaaaa')
        ours = [n for n in client.get('/network-map-data').get_json()['nodes'] if n['is_local']]
        assert ours and all((n['lat'], n['lon']) == (50.72, -3.53) for n in ours)

    def test_a_position_that_is_not_one_is_ignored(self, tmp_db):
        for lat, lon in (('north', '-3.5'), ('95', '-3.5'), ('0', '0'), ('', '')):
            orch = FakeOrchestrator(tmp_db, security={'auth_password': PASSWORD})
            orch.config.add_section('Station')
            orch.config.set('Station', 'latitude', lat)
            orch.config.set('Station', 'longitude', lon)
            client = create_app(orch).test_client()
            assert client.get('/api/path?path=aabb').get_json()['station'] is None, (lat, lon)

    def test_a_path_is_named_by_known_links(self, tmp_db):
        self._mesh(tmp_db)
        _, _, client = make(tmp_db)
        body = client.get('/api/path?path=aabb&size=1').get_json()
        assert [(h['hash'], h['how'], h['name']) for h in body['hops']] == [
            ('aa', 'linked', 'Tor Relay'), ('bb', 'linked', 'Moor Top')]
        assert body['named'] == 2 and body['hops'][0]['lat'] == 50.5
        assert body['station'] is None                       # the radio has not said where it is

    def test_a_path_with_no_links_names_nobody(self, tmp_db):
        tmp_db.upsert_node(self.A, 'meshcore', 'Tor Relay', 50.5, -4.0)
        _, _, client = make(tmp_db)
        body = client.get('/api/path?path=aabb').get_json()
        assert body['named'] == 0 and [h['how'] for h in body['hops']] == ['unknown', 'unknown']

    def test_what_is_not_a_path_is_refused(self, tmp_db):
        _, _, client = make(tmp_db)
        for query in ('', '?path=', '?path=zz', '?path=aab', '?path=aabbcc&size=2', '?path=' + 'aa' * 65):
            assert client.get('/api/path' + query).status_code == 400, query

    def test_a_stored_message_points_at_its_packet(self, tmp_db):
        ts = _ts(5)
        tmp_db.log_packet({**_packet('M0ABC', 'channel:test', 'TEXT_MESSAGE', backend='meshcore', text='M0ABC: hello',
                                     raw={'path': 'aabb', 'path_len': 2, 'path_hash_mode': 0}), 'timestamp': ts})
        tmp_db.log_message(ts, 'M0ABC', 'channel:test', 'TEXT_MESSAGE', 'M0ABC: hello', backend='meshcore')
        tmp_db.log_message(_ts(2), 'G4XYZ', 'channel:test', 'TEXT_MESSAGE', 'G4XYZ: no packet kept', backend='meshcore')
        _, _, client = make(tmp_db)
        first, second = client.get('/channel-messages/test?backend=meshcore').get_json()['messages']
        assert first['hops'] == 2 and isinstance(first['packet_id'], int)
        assert second['hops'] is None and second['packet_id'] is None
        packet = client.get(f"/api/packet/{first['packet_id']}").get_json()['packet']
        assert packet['message'] == 'M0ABC: hello' and packet['raw_packet']['path'] == 'aabb'

    def test_a_message_read_off_the_air_does_too(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'G4XYZ: net at 8'), path='aabbcc'))
        _, _, client = make(tmp_db)
        (m,) = client.get('/channel-messages/%23Devon?backend=meshcore').get_json()['messages']
        assert m['hops'] == 3
        packet = client.get(f"/api/packet/{m['packet_id']}").get_json()['packet']
        assert packet['channel_text'] == 'G4XYZ: net at 8'

    def test_a_two_byte_path_is_read_two_bytes_at_a_time(self, tmp_db):
        # A delivered message gives a mode, not a size: read as one byte a hop
        # this path came out twice as long and named the wrong repeaters.
        tmp_db.log_packet(_packet('M0ABC', 'channel:test', 'TEXT_MESSAGE', backend='meshcore', text='M0ABC: hi',
                                  raw={'path': 'aa11bb22', 'path_len': 2, 'path_hash_mode': 1}))
        orch, _, client = make(tmp_db)
        seen = []
        orch.decode_route = lambda path, size=1: seen.append((path, size)) or []
        client.get('/packets?backend=meshcore')
        assert seen == [('aa11bb22', 2)]

    def test_a_packet_that_does_not_exist(self, tmp_db):
        _, _, client = make(tmp_db)
        assert client.get('/api/packet/999').status_code == 404

    def test_a_private_message_is_not_handed_out_by_id(self, seeded):
        db, _ = seeded
        _, _, anon = make(db)
        for packet_id in range(1, 40):
            body = anon.get(f'/api/packet/{packet_id}').get_data(as_text=True)
            assert DM_SECRET not in body and MC_DM_SECRET not in body


class TestBackbone:
    """The busiest trunks between repeaters, and what each carried."""

    A, B, C, D = ('aa11' + '0' * 60, 'bb22' + '0' * 60, 'cc33' + '0' * 60, 'dd44' + '0' * 60)

    def _site(self, db, station=True):
        db.upsert_node(self.A, 'meshcore', 'Tor Relay', 50.5, -4.0)
        db.upsert_node(self.B, 'meshcore', 'Moor Top', 50.6, -3.8)
        db.upsert_node(self.C, 'meshcore', 'Quay Node', 50.7, -3.5)
        db.upsert_node(self.D, 'meshcore', 'No Fix')                        # has given no position
        orch = FakeOrchestrator(db, security={'auth_password': PASSWORD})
        if station:
            orch.config.add_section('Station')
            orch.config.set('Station', 'latitude', '50.72')
            orch.config.set('Station', 'longitude', '-3.53')
        orch.path_solver = PathSolver(db)
        orch.backbone = Backbone(orch.path_solver)
        for n in range(6):
            orch.backbone.record({'path': 'aa11bb22cc33', 'path_hash_size': 2, 'pkt_hash': n})
        for n in range(6, 9):
            orch.backbone.record({'path': 'dd44cc33', 'path_hash_size': 2, 'pkt_hash': n})
        orch.backbone.record({'path': 'cc33aa11', 'path_hash_size': 2, 'pkt_hash': 99})   # once: not a trunk
        return orch, create_app(orch).test_client()

    def test_trunks_come_busiest_first_with_their_ends_placed(self, tmp_db):
        _, client = self._site(tmp_db)
        body = client.get('/api/backbone').get_json()
        assert [(t['a'], t['b'], t['packets']) for t in body['trunks']] == [
            ('mc:cc3300000000', 'station', 9), ('mc:aa1100000000', 'mc:bb2200000000', 6),
            ('mc:bb2200000000', 'mc:cc3300000000', 6)]
        assert body['hours'] == 24 and len(body['series']) == 24 and body['packets'] == 10
        assert body['station']['lat'] == 50.72 and body['active'] == 4
        nodes = {n['id']: n for n in body['nodes']}
        assert set(nodes) == {'mc:aa1100000000', 'mc:bb2200000000', 'mc:cc3300000000'}
        assert nodes['mc:cc3300000000']['name'] == 'Quay Node' and nodes['mc:cc3300000000']['packets'] == 10
        assert all(t['km'] > 0 and len(t['series']) == 24 for t in body['trunks'])

    def test_a_trunk_with_an_end_nobody_can_place_is_counted_not_drawn(self, tmp_db):
        _, client = self._site(tmp_db)
        body = client.get('/api/backbone').get_json()
        assert body['unplaced'] == 1 and body['at_station'] == 0
        assert not any('dd44' in t['a'] + t['b'] for t in body['trunks'])

    def test_without_a_station_position_its_trunks_are_counted_apart(self, tmp_db):
        _, client = self._site(tmp_db, station=False)
        body = client.get('/api/backbone').get_json()
        assert body['station'] is None and body['at_station'] == 1
        assert [t['b'] for t in body['trunks']] == ['mc:bb2200000000', 'mc:cc3300000000']

    def test_the_period_and_the_number_of_trunks_can_be_asked_for(self, tmp_db):
        _, client = self._site(tmp_db)
        hour = client.get('/api/backbone?hours=1&limit=5').get_json()
        assert hour['hours'] == 1 and len(hour['series']) == 12 and hour['point_seconds'] == 300
        assert client.get('/api/backbone?hours=6').get_json()['hours'] == 6
        assert client.get('/api/backbone?hours=nine').status_code == 400

    def test_nothing_heard_is_an_empty_answer_not_an_error(self, tmp_db):
        _, _, client = make(tmp_db)
        body = client.get('/api/backbone').get_json()
        assert body['trunks'] == [] and body['nodes'] == [] and body['packets'] == 0


class TestNodeChannelMessages:
    """A node's panel lists what was said on channels under its name."""

    KEY = 'mc:1111aaaa2222'

    def _node(self, db, name='Hill Top'):
        db.log_packet(_packet(self.KEY, 'broadcast', 'NODEINFO', 50, backend='meshcore',
                              raw={'adv_name': name, 'adv_key': self.KEY[3:] * 5}))

    def test_messages_on_own_and_listened_channels_are_listed_newest_first(self, tmp_db):
        pytest.importorskip('Crypto')
        self._node(tmp_db)
        tmp_db.log_packet(_packet('Hill Top', 'channel:Public', 'TEXT_MESSAGE', 9, backend='meshcore', text='Hill Top: on public'))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'Hill Top: on devon'), minutes_ago=4))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'Somebody Else: not this one'), minutes_ago=3))
        orch, _, client = make(tmp_db)
        orch.resolve_node_name = lambda node_id: 'Hill Top' if node_id == self.KEY else node_id
        said = client.get(f'/api/node/{self.KEY}').get_json()['channel_messages']
        assert [(p.get('channel_text') or p.get('message')) for p in said] == ['Hill Top: on devon', 'Hill Top: on public']

    def test_a_node_with_no_name_has_none(self, tmp_db):
        tmp_db.log_packet(_packet(self.KEY, 'broadcast', 'ROUTING', 5, backend='meshcore'))
        _, _, client = make(tmp_db)
        assert client.get(f'/api/node/{self.KEY}').get_json()['channel_messages'] == []

    def test_a_name_only_sender_keeps_its_one_list(self, tmp_db):
        tmp_db.log_packet(_packet('Hill Top', 'channel:Public', 'TEXT_MESSAGE', 9, backend='meshcore', text='Hill Top: hello'))
        _, _, client = make(tmp_db)
        body = client.get('/api/node/Hill%20Top').get_json()
        assert body['name_only'] is True and body['channel_messages'] == [] and len(body['recent_packets']) == 1


class TestHeardByItsMessages:
    """A MeshCore channel message names its sender and carries no key.  Where
    one node alone goes by that name, the message is the node being heard."""

    KEY = 'mc:1111aaaa2222'
    TWIN = 'mc:3333bbbb4444'
    DAYS = 24 * 60

    def _node(self, db, key=None, name='Hill Top', minutes_ago=90 * 24 * 60):
        key = key or self.KEY
        db.log_packet(_packet(key, 'broadcast', 'NODEINFO', minutes_ago, backend='meshcore',
                              raw={'adv_name': name, 'adv_key': key[3:] * 5}))

    def _said(self, db, minutes_ago, name='Hill Top', channel='Public'):
        packet = _packet(name, f'channel:{channel}', 'TEXT_MESSAGE', minutes_ago, backend='meshcore', text=f'{name}: hello')
        db.log_packet(packet)
        return packet['timestamp']

    @staticmethod
    def _last_seen(client, query=''):
        return {n['id']: n['lastSeen'] for n in client.get('/nodes' + query).get_json()['nodes']}

    def test_the_nodes_list_says_when_it_last_spoke(self, tmp_db):
        self._node(tmp_db)                                  # announced itself three months ago
        self._said(tmp_db, 3 * self.DAYS)
        newest = self._said(tmp_db, 12)
        _, _, client = make(tmp_db)
        assert self._last_seen(client)[self.KEY] == newest

    def test_a_message_on_a_listened_channel_counts_too(self, tmp_db):
        pytest.importorskip('Crypto')
        self._node(tmp_db)
        heard = _overheard('GRP_TXT', _craft_group('#Devon', 'Hill Top: on devon'), minutes_ago=7)
        tmp_db.log_packet(heard)
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'Somebody Else: not this one'), minutes_ago=3))
        _, _, client = make(tmp_db)
        assert self._last_seen(client)[self.KEY] == heard['timestamp']

    def test_a_newer_packet_of_its_own_stands(self, tmp_db):
        self._node(tmp_db, minutes_ago=5)
        self._said(tmp_db, 40)
        _, _, client = make(tmp_db)
        assert self._last_seen(client)[self.KEY] == tmp_db.fetch_node_summary(self.KEY)['last_seen']

    def test_a_name_two_nodes_go_by_marks_neither(self, tmp_db):
        self._node(tmp_db)
        self._node(tmp_db, key=self.TWIN, name='hill top', minutes_ago=60 * self.DAYS)      # same name but for its case
        self._said(tmp_db, 12)
        self._said(tmp_db, 9, name='hill top')
        _, _, client = make(tmp_db)
        seen = self._last_seen(client)
        assert seen[self.KEY] == tmp_db.fetch_node_summary(self.KEY)['last_seen']
        assert seen[self.TWIN] == tmp_db.fetch_node_summary(self.TWIN)['last_seen']

    def test_only_a_meshcore_node_and_only_its_exact_name(self, tmp_db):
        self._node(tmp_db)
        tmp_db.log_packet(_packet('!0a0b0c0d', 'broadcast', 'NODEINFO_APP', 3 * self.DAYS,
                                  raw={'decoded': {'user': {'longName': 'Hill Top', 'shortName': 'HT'}}}))
        self._said(tmp_db, 12, name='Hill Top 2')
        self._said(tmp_db, 9, name='Hill')
        newest = self._said(tmp_db, 30)
        _, _, client = make(tmp_db)
        seen = self._last_seen(client)
        # The Meshtastic node of the same name is no namesake, and is not touched.
        assert seen[self.KEY] == newest
        assert seen['!0a0b0c0d'] == tmp_db.fetch_node_summary('!0a0b0c0d')['last_seen']
        assert self._last_seen(client, '?backend=meshtastic')['!0a0b0c0d'] == seen['!0a0b0c0d']

    def test_what_arrives_later_is_added_without_reading_it_all_again(self, tmp_db, monkeypatch):
        import meshconsole.web as web
        monkeypatch.setattr(web, 'SAID_EVERY_SECONDS', 0)
        self._node(tmp_db)
        first = self._said(tmp_db, 50)
        _, _, client = make(tmp_db)
        assert self._last_seen(client, '?backend=meshcore')[self.KEY] == first
        asked = []
        speakers = tmp_db.fetch_channel_speakers
        monkeypatch.setattr(tmp_db, 'fetch_channel_speakers', lambda since: asked.append(since) or speakers(since))
        newest = self._said(tmp_db, 0)
        assert self._last_seen(client)[self.KEY] == newest
        # The second reading goes back two hours, not thirty days.
        assert len(asked) == 1 and asked[0] > _ts(3 * 60) and asked[0] < _ts(60)

    def test_the_panel_is_told_when_it_spoke_and_how_much(self, tmp_db):
        pytest.importorskip('Crypto')
        self._node(tmp_db)
        self._said(tmp_db, 3 * self.DAYS)
        self._said(tmp_db, 40)
        heard = _overheard('GRP_TXT', _craft_group('#Devon', 'Hill Top: on devon'), minutes_ago=7)
        tmp_db.log_packet(heard)
        orch, _, client = make(tmp_db)
        orch.resolve_node_name = lambda node_id: 'Hill Top' if node_id == self.KEY else node_id
        body = client.get(f'/api/node/{self.KEY}').get_json()
        assert body['said_last'] == heard['timestamp'] and body['said_24h'] == 2
        # What the node's own key was heard sending is left as it is.
        assert body['last_seen'] == tmp_db.fetch_node_summary(self.KEY)['last_seen'] and body['packets_24h'] == 0

    def test_a_node_nobody_speaks_as_has_nothing_to_add(self, tmp_db):
        self._node(tmp_db)
        orch, _, client = make(tmp_db)
        orch.resolve_node_name = lambda node_id: 'Hill Top' if node_id == self.KEY else node_id
        body = client.get(f'/api/node/{self.KEY}').get_json()
        assert body['said_last'] is None and body['said_24h'] == 0
        assert client.get('/api/node/!0a0b0c0d').status_code == 404


class TestChannelPeople:
    """Who has been heard on a channel lately."""

    def test_most_recent_first_with_how_much_they_said(self, tmp_db):
        for mins, who in ((300, 'M0ABC'), (200, 'G4XYZ'), (100, 'M0ABC')):
            tmp_db.log_message(_ts(mins), who, 'channel:test', 'TEXT_MESSAGE', f'{who}: hello {mins}', backend='meshcore')
        tmp_db.log_message(_ts(50), 'channel', 'channel:test', 'TEXT_MESSAGE', 'no name on this', backend='meshcore')
        tmp_db.log_message(_ts(60 * 24 * 9), 'OLD1', 'channel:test', 'TEXT_MESSAGE', 'OLD1: long ago', backend='meshcore')
        _, _, client = make(tmp_db)
        body = client.get('/channel-people/test?backend=meshcore').get_json()
        assert body['days'] == 7
        assert [(p['id'], p['messages']) for p in body['people']] == [('M0ABC', 2), ('G4XYZ', 1)]
        assert all(p['is_self'] is False and p['name'] == p['id'] for p in body['people'])

    def test_a_channel_read_off_the_air_lists_its_people_the_same_way(self, tmp_db):
        pytest.importorskip('Crypto')
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'G4XYZ: net at 8'), minutes_ago=9))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'M0ABC: see you there'), minutes_ago=3))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'no name here'), minutes_ago=1))
        _, _, client = make(tmp_db)
        stored = client.get('/channel-people/test?backend=meshcore').get_json()
        heard = client.get('/channel-people/%23Devon?backend=meshcore').get_json()
        assert [(p['id'], p['messages']) for p in heard['people']] == [('M0ABC', 1), ('G4XYZ', 1)]
        assert set(heard) == set(stored)

    def test_the_station_itself_is_marked(self, tmp_db):
        tmp_db.log_message(_ts(5), 'mc:aaaaaaaaaaaa', 'channel:test', 'TEXT_MESSAGE', 'from the console', backend='meshcore')
        _, _, client = make(tmp_db)
        (me,) = client.get('/channel-people/test').get_json()['people']
        assert me['is_self'] is True


class TestCachingAndErrors:
    def test_channel_messages_cache_key_includes_limit(self, tmp_db):
        for i in range(5):
            tmp_db.log_message(_ts(5 - i), f'!1111000{i}', 'channel:Public', 'TEXT_MESSAGE_APP',
                               f'message {i}', backend='meshtastic')
        _, _, client = make(tmp_db)
        assert len(client.get('/channel-messages/Public?limit=1').get_json()['messages']) == 1
        assert len(client.get('/channel-messages/Public').get_json()['messages']) == 5

    def test_default_cinema_window_is_cacheable(self, seeded):
        db, _ = seeded
        orch, _, client = make(db)
        first = client.get('/cinema/window').get_json()
        db.log_packet(_packet('!55556666', '^all', 'POSITION_APP', 0))
        second = client.get('/cinema/window').get_json()
        assert (first['start'], first['end']) == (second['start'], second['end'])
        assert len(second['packets']) == len(first['packets'])        # served from cache
        assert all('id' in p for p in first['packets'])

    def test_errors_do_not_leak_details(self, tmp_db):
        orch, _, client = make(tmp_db)

        def boom(*a, **k):
            raise RuntimeError('sqlite: no such table at /home/dtm/secret.db')
        orch.get_device_telemetry = boom
        orch.get_meshcore_devices = boom
        for path in ('/stats/devices', '/meshcore/devices'):
            resp = client.get(path)
            assert resp.status_code == 500
            assert 'secret.db' not in _all_text(resp)
            assert resp.get_json()['error_id']

    def test_cors_origins_are_stripped(self, tmp_db):
        _, _, client = make(tmp_db, security={
            'auth_password': PASSWORD, 'cors_enabled': 'true',
            'cors_origins': 'https://a.example , https://b.example'})
        for path in ('/packets', '/channels', '/auth/status'):
            ok = client.get(path, headers={'Origin': 'https://b.example'})
            assert ok.headers.get('Access-Control-Allow-Origin') == 'https://b.example', path
        other = client.get('/packets', headers={'Origin': 'https://evil.example'})
        assert 'Access-Control-Allow-Origin' not in other.headers

    def test_no_cors_by_default(self, tmp_db):
        _, _, client = make(tmp_db)
        resp = client.get('/packets', headers={'Origin': 'https://b.example'})
        assert 'Access-Control-Allow-Origin' not in resp.headers


# ── Cinema message text ───────────────────────────────────────────

class TestCinemaText:
    def test_public_text_is_included_and_dm_text_follows_the_dm_rule(self, seeded):
        db, _ = seeded
        db.log_packet(_packet('Hilltop', 'channel:Public', 'TEXT_MESSAGE', 3, backend='meshcore',
                              text='Hilltop: morning all'))
        _, _, anon = make(db)
        packets = anon.get('/cinema/window').get_json()['packets']
        texts = [p.get('text') for p in packets if p.get('text')]
        assert PUBLIC_TEXT in texts and 'Hilltop: morning all' in texts
        blob = json.dumps(packets)
        assert DM_SECRET not in blob and MC_DM_SECRET not in blob
        # non-text packets carry no text key at all
        assert all('text' not in p for p in packets if not p['port_name'].startswith('TEXT'))

        _, _, authed = make(db)
        login(authed)
        blob = json.dumps(authed.get('/cinema/window').get_json()['packets'])
        assert DM_SECRET in blob and MC_DM_SECRET in blob and PUBLIC_TEXT in blob

    @pytest.mark.parametrize('port', ['TEXT_MSG', 'GRP_TXT', 'PRIVATE_APP', 'TXT_MSG'])
    def test_no_text_for_ports_the_dm_rule_does_not_know(self, tmp_db, port):
        """Text is only ever attached where the DM predicate can vouch for it."""
        secret = 'directed text on an unrecognised port'
        tmp_db.log_packet(_packet('mc:bbbbbbbbbbbb', 'mc:aaaaaaaaaaaa', port, 2, backend='meshcore', text=secret))
        tmp_db.log_packet(_packet('!11112222', '!0000aaaa', port, 2, text=secret))
        _, _, anon = make(tmp_db)
        packets = anon.get('/cinema/window').get_json()['packets']
        assert secret not in json.dumps(packets)
        assert all('text' not in p for p in packets)

    def test_text_follows_the_predicate_the_orchestrator_supplies(self, tmp_db):
        """The same is_dm() the feed uses decides here too, not a private copy."""
        tmp_db.log_packet(_packet('!11112222', '^all', 'TEXT_MESSAGE_APP', 2, text='looks public'))
        orch, _, anon = make(tmp_db)
        orch.is_dm_packet = lambda packet: True          # stricter house rule: everything is private
        assert anon.get('/cinema/window?max_packets=4999').get_json()['packets'] == []

    def test_text_is_capped(self, tmp_db):
        tmp_db.log_packet(_packet('!11112222', '^all', 'TEXT_MESSAGE_APP', 2, text='y' * 1000))
        _, _, client = make(tmp_db)
        [p] = client.get('/cinema/window').get_json()['packets']
        assert p['text'] == 'y' * 240


class TestCinemaPlacement:
    """A film places a hop only where it is known which repeater it was, and
    a position only where radio could have carried the packet."""

    A, B, C = ('aa11' + '0' * 60, 'bb22' + '0' * 60, 'cc33' + '0' * 60)
    FAR, ODD, AWAY = ('ff44' + '0' * 60, 'ee55' + '0' * 60, 'dd66' + '0' * 60)

    def _site(self, db, station=True, **kw):
        db.upsert_node(self.A, 'meshcore', 'Tor Relay', 50.5, -4.0)
        db.upsert_node(self.B, 'meshcore', 'Moor Top', 50.6, -3.8)
        db.upsert_node(self.C, 'meshcore', 'Quay Node', 50.7, -3.5)
        db.upsert_node(self.FAR, 'meshcore', 'Far Flung', 61.3, -0.5)          # open sea, heard once
        db.upsert_node(self.ODD, 'meshcore', 'Not On Earth', 959.7, -3.5)
        db.upsert_node(self.AWAY, 'meshcore', 'Two Counties Off', 52.4, -1.9)
        orch = FakeOrchestrator(db, security={'auth_password': PASSWORD}, **kw)
        if station:
            orch.config.add_section('Station')
            orch.config.set('Station', 'latitude', '50.72')
            orch.config.set('Station', 'longitude', '-3.53')
        orch.path_solver = PathSolver(db)
        for _ in range(8):
            orch.path_solver.learn('aa11bb22cc33', 2)
        return orch

    def _mc(self, path, size=1, from_id='mc:mesh', port='ROUTING', minutes_ago=1, **raw):
        return _packet(from_id, 'broadcast', port, minutes_ago, backend='meshcore',
                       raw={'path': path, 'path_hash_size': size, 'path_len': len(path) // (2 * size), **raw})

    def _film(self, db, orch):
        return create_app(orch).test_client().get('/cinema/window').get_json()

    def test_a_hop_is_placed_where_the_links_say_who_it_was_and_nowhere_else(self, tmp_db):
        orch = self._site(tmp_db)
        tmp_db.log_packet(self._mc('aabbffcc'))                       # ff: a known node, but never seen on a path
        [p] = self._film(tmp_db, orch)['packets']
        assert [(h['hash'], h['name'], h['lat']) for h in p['hops']] == [
            ('aa', 'Tor Relay', 50.5), ('bb', 'Moor Top', 50.6), ('ff', None, None), ('cc', 'Quay Node', 50.7)]
        assert [h['node_id'] for h in p['hops']] == ['mc:aa1100000000', 'mc:bb2200000000', None, 'mc:cc3300000000']
        assert [h['confidence'] for h in p['hops']] == [1.0, 1.0, 0, 1.0]

    def test_a_position_that_is_not_one_is_left_out_of_the_film(self, tmp_db):
        orch = self._site(tmp_db)
        names = {n['name'] for n in self._film(tmp_db, orch)['nodes']}
        assert 'Not On Earth' not in names and {'Tor Relay', 'Far Flung'} <= names

    def test_a_sender_is_drawn_from_where_its_packet_could_have_come(self, tmp_db):
        orch = self._site(tmp_db)
        tmp_db.log_packet(self._mc('bb22cc33', 2, from_id='mc:' + self.A[:12], port='NODEINFO', minutes_ago=3))
        tmp_db.log_packet(self._mc('cc33', 2, from_id='mc:' + self.FAR[:12], port='NODEINFO', minutes_ago=2))
        tmp_db.log_packet(self._mc('cc33', 2, from_id='mc:' + self.AWAY[:12], port='NODEINFO', minutes_ago=1))
        near, far, away = self._film(tmp_db, orch)['packets']
        assert (near['from_lat'], near['from_lon']) == (50.5, -4.0)
        # 1,200 km in two hops: it is not there, or the packet did not come by radio.
        assert far['from_lat'] is None and far['from_lon'] is None
        assert [h['lat'] for h in far['hops']] == [50.7]
        assert away['from_lat'] == 52.4                                # 220 km in two hops is possible

    def test_without_a_station_position_a_trail_is_checked_against_itself(self, tmp_db):
        orch = self._site(tmp_db, station=False)
        tmp_db.log_packet(self._mc('aa11bb22cc33', 2, from_id='mc:' + self.FAR[:12], port='NODEINFO'))
        [p] = self._film(tmp_db, orch)['packets']
        assert p['from_lat'] is None and [h['lat'] for h in p['hops']] == [50.5, 50.6, 50.7]

    def test_a_direct_routed_packet_has_no_hops_to_draw(self, tmp_db):
        orch = self._site(tmp_db)
        tmp_db.log_packet(self._mc('aa11bb22', 2, route_typename='DIRECT'))
        [p] = self._film(tmp_db, orch)['packets']
        assert p['hops'] == []

    def test_a_channel_message_overheard_says_who_and_where_when_it_can_be_read(self, tmp_db):
        orch = self._site(tmp_db, channels={'recognise': '#moorland'})
        payload = craft('#moorland', 'Hill Walker: on the tor', timestamp=int(time.time())).hex()
        tmp_db.log_packet(self._mc('aabbcc', port='GRP_TXT', payload_typename='GRP_TXT', pkt_payload=payload))
        [p] = self._film(tmp_db, orch)['packets']
        assert (p['channel'], p['said_by'], p['text']) == ('#moorland', 'Hill Walker', 'Hill Walker: on the tor')
        assert 'encrypted' not in p and 'own_copy' not in p

    def test_one_that_cannot_be_read_is_called_encrypted_with_its_channel_id(self, tmp_db):
        orch = self._site(tmp_db)
        payload = craft('#nobody-knows-this-one', 'Someone: hello', timestamp=int(time.time())).hex()
        tmp_db.log_packet(self._mc('aabbcc', port='GRP_TXT', payload_typename='GRP_TXT', pkt_payload=payload))
        tmp_db.log_packet(self._mc('aabbcc', port='GRP_TXT', payload_typename='GRP_TXT'))     # nothing to go on
        first, second = self._film(tmp_db, orch)['packets']
        assert first['encrypted'] is True and first['channel_id'] == channel_hash_for('#nobody-knows-this-one')
        assert 'text' not in first and 'channel' not in first
        assert second['encrypted'] is True and second['channel_id'] == ''

    def test_the_overheard_copy_of_a_message_the_station_was_delivered_is_marked(self, tmp_db):
        orch = self._site(tmp_db)
        orch.backends[1].channel_keys = lambda: {derive_secret('#ours-only-and-secret')}
        payload = craft('#ours-only-and-secret', 'Dad: tea?', timestamp=int(time.time())).hex()
        tmp_db.log_packet(self._mc('aabbcc', port='GRP_TXT', payload_typename='GRP_TXT', pkt_payload=payload))
        [p] = self._film(tmp_db, orch)['packets']
        assert p['own_copy'] is True and 'encrypted' not in p and 'text' not in p


# ── Packets a MeshCore radio overheard ────────────────────────────

_KEY = 'c0ffee1234567890' * 4
_OUR_MC = 'mc:aaaaaaaaaaaa'


def _overheard(kind, payload, minutes_ago=1, from_id=_OUR_MC, path='aabb', port=None):
    port = port or {'REQ': 'ROUTING', 'RESPONSE': 'ROUTING', 'PATH': 'TRACEROUTE'}.get(kind, kind)
    raw = {'payload_typename': kind, 'pkt_payload': payload, 'path': path, 'path_len': len(path) // 2,
           'path_hash_size': 1, 'snr': 4.0, 'rssi': -100}
    return _packet(from_id, 'broadcast', port, minutes_ago, backend='meshcore', raw=raw)


class _HashDecoder:
    """decode_route stand-in: one-byte hashes with a known set of candidates."""

    table = {
        '2f': dict(name='Ridge Repeater', node_id='mc:2f0000000001', candidates=1, candidate_names=['Ridge Repeater'],
                   confidence=1.0),
        'a7': dict(name='Valley Room', node_id='mc:a70000000002', candidates=4,
                   candidate_names=['Tor Relay', 'Valley Room', 'Quay Node', 'Moor Top'], confidence=0.8),
        '11': dict(name='Maybe One', node_id='mc:110000000003', candidates=9,
                   candidate_names=['Maybe One', 'Maybe Two'], confidence=0.2),
    }

    def __call__(self, path_hex, hash_size=1):
        step = hash_size * 2
        return [{'hash': h, 'ambiguous': False, 'observations': 0, **self.table.get(h, dict(
            name=None, node_id=None, candidates=0, candidate_names=[], confidence=0))}
            for h in (path_hex[i:i + step] for i in range(0, len(path_hex), step))]


class TestOverheardPackets:
    def client(self, tmp_db, names=None):
        orch, _, client = make(tmp_db)
        orch.decode_route = _HashDecoder()
        if names is not None:
            orch.resolve_node_names_bulk = lambda ids, db_fallback=True: {i: names.get(i, i) for i in ids}
        return orch, client

    def rows(self, client, query='backend=meshcore'):
        return client.get(f'/packets?{query}').get_json()['packets']

    def test_request_gets_its_two_ends_from_the_payload(self, tmp_db):
        tmp_db.log_packet(_overheard('REQ', '2fa7' + 'be' * 12))
        _, client = self.client(tmp_db)
        (p,) = self.rows(client)
        assert p['target_node']['hash'] == '2f' and p['target_node']['name'] == 'Ridge Repeater'
        assert p['target_node']['candidates'] == 1 and p['target_node']['node_id'] == 'mc:2f0000000001'
        assert p['sender'] == {'hash': 'a7', 'name': 'Valley Room', 'candidates': 4, 'confidence': 0.8,
                               'candidate_names': ['Tor Relay', 'Valley Room', 'Quay Node', 'Moor Top'],
                               'node_id': 'mc:a70000000002'}
        assert p['sender_node'] == 'Valley Room'          # the plain form older clients read
        assert 'exact' not in p['sender']                 # a one-byte match is never certain

    def test_a_weak_match_is_offered_but_not_asserted(self, tmp_db):
        tmp_db.log_packet(_overheard('RESPONSE', '2f11' + 'be' * 12))
        _, client = self.client(tmp_db)
        (p,) = self.rows(client)
        assert p['sender']['hash'] == '11' and p['sender']['confidence'] == 0.2
        assert 'sender_node' not in p

    def test_info_request_names_its_caller_exactly(self, tmp_db):
        tmp_db.log_packet(_overheard('ANON_REQ', 'a7' + _KEY + 'be' * 12))
        _, client = self.client(tmp_db, names={f'mc:{_KEY[:12]}': 'Hill Walker'})
        (p,) = self.rows(client)
        assert p['sender'] == {'key': _KEY[:12], 'node_id': f'mc:{_KEY[:12]}', 'exact': True, 'candidates': 1,
                               'confidence': 1.0, 'name': 'Hill Walker'}
        assert p['sender_node'] == 'Hill Walker'
        assert p['target_node']['name'] == 'Valley Room'

    def test_a_caller_nobody_has_named_keeps_its_key(self, tmp_db):
        tmp_db.log_packet(_overheard('ANON_REQ', 'a7' + _KEY + 'be' * 12))
        _, client = self.client(tmp_db)
        (p,) = self.rows(client)
        assert p['sender']['exact'] is True and p['sender']['name'] is None
        assert p['sender_node'] == _KEY[:12]

    def test_caller_names_are_looked_up_once_per_page(self, tmp_db):
        for minute in range(1, 9):
            tmp_db.log_packet(_overheard('ANON_REQ', 'a7' + _KEY + 'be' * 12, minute))
        orch, client = self.client(tmp_db)
        asked = []
        orch.resolve_node_names_bulk = lambda ids, db_fallback=True: (asked.append(sorted(ids)), {i: i for i in ids})[1]
        assert len(self.rows(client, 'port_filter=ANON_REQ')) == 8
        self.rows(client, 'port_filter=ANON_REQ')            # and remembered for the next page
        assert [a for a in asked if f'mc:{_KEY[:12]}' in a] == [[f'mc:{_KEY[:12]}']]

    def test_path_and_group_packets(self, tmp_db):
        tmp_db.log_packet(_overheard('PATH', '2fa7' + 'be' * 12, 2, from_id='mc:mesh'))
        tmp_db.log_packet(_overheard('GRP_DATA', 'f0' + 'be' * 12, 1, from_id='mc:mesh'))
        _, client = self.client(tmp_db)
        group, path = self.rows(client)
        assert group['channel_hash'] == 'f0' and 'sender' not in group and 'target_node' not in group
        assert path['sender']['hash'] == 'a7' and path['target_node']['hash'] == '2f'

    def test_rows_stored_under_the_station_are_marked_overheard(self, tmp_db):
        """Before 4.1 every overheard packet was stored as sent by the station."""
        tmp_db.log_packet(_overheard('GRP_DATA', 'f0' + 'be' * 12, 3))
        tmp_db.log_packet(_overheard('CONTROL', 'aa' * 6, 2))
        tmp_db.log_packet(_packet('mc:bbbbbbbbbbbb', 'broadcast', 'NODEINFO', 1, backend='meshcore', raw={
            'payload_typename': 'ADVERT', 'adv_key': 'bb' * 32, 'adv_name': 'Ridge Repeater'}))
        tmp_db.log_packet(_packet('Dad', 'channel', 'TEXT_MESSAGE', 1, backend='meshcore', text='hello'))
        _, client = self.client(tmp_db)
        login(client)
        by_port = {p['port_name']: p for p in self.rows(client)}
        assert by_port['GRP_DATA']['overheard'] is True and by_port['GRP_DATA']['channel_hash'] == 'f0'
        assert by_port['GRP_DATA']['from_id'] == _OUR_MC                    # as stored; the client decides what to show
        assert by_port['CONTROL']['overheard'] is True
        assert 'overheard' not in by_port['NODEINFO'] and 'overheard' not in by_port['TEXT_MESSAGE']

    def test_malformed_payload_is_left_alone(self, tmp_db):
        tmp_db.log_packet(_overheard('REQ', 'zz'))
        tmp_db.log_packet(_overheard('ANON_REQ', None))
        _, client = self.client(tmp_db)
        for p in self.rows(client):
            assert 'sender' not in p and 'target_node' not in p

    def test_meshtastic_packets_are_untouched(self, tmp_db):
        tmp_db.log_packet(_packet('!11112222', '^all', 'ROUTING_APP', 1, raw={'payload_typename': 'REQ',
                                                                             'pkt_payload': '2fa7beef'}))
        _, client = self.client(tmp_db)
        (p,) = client.get('/packets?port_filter=ROUTING_APP').get_json()['packets']
        assert 'sender' not in p and 'target_node' not in p


class TestPositionsOnBothNetworks:
    def seed(self, db):
        db.log_packet(_packet('!11112222', '^all', 'POSITION_APP', 6, raw={
            'decoded': {'position': {'latitude': 50.7, 'longitude': -3.5, 'altitude': 30}}}))
        db.log_packet(_packet('!11112222', '^all', 'POSITION_APP', 5, raw={'decoded': {'position': {}}}))   # no fix
        db.log_packet(_packet('mc:bbbbbbbbbbbb', 'broadcast', 'NODEINFO', 4, backend='meshcore', raw={
            'payload_typename': 'ADVERT', 'adv_name': 'Ridge Repeater', 'adv_lat': 50.4, 'adv_lon': -3.6}))
        db.log_packet(_packet('mc:cccccccccccc', 'broadcast', 'NODEINFO', 3, backend='meshcore', raw={
            'payload_typename': 'ADVERT', 'adv_name': 'No GPS'}))
        db.log_packet(_packet('!33334444', '^all', 'NODEINFO_APP', 2))
        db.log_packet(_packet('!33334444', '^all', 'TELEMETRY_APP', 1))

    def test_positions_from_either_network(self, tmp_db):
        self.seed(tmp_db)
        _, _, client = make(tmp_db)
        body = client.get('/packets?positions=1').get_json()
        assert body['filtered'] is True
        got = [(p['backend'], p['port_name'], p.get('latitude')) for p in body['packets']]
        assert got == [('meshcore', 'NODEINFO', 50.4), ('meshtastic', 'POSITION_APP', None),
                       ('meshtastic', 'POSITION_APP', 50.7)]

    def test_the_exact_port_filter_still_means_one_port(self, tmp_db):
        self.seed(tmp_db)
        _, _, client = make(tmp_db)
        assert {p['backend'] for p in client.get('/packets?port_filter=POSITION_APP').get_json()['packets']} == {'meshtastic'}

    def test_positions_respect_the_network_filter(self, tmp_db):
        self.seed(tmp_db)
        _, _, client = make(tmp_db)
        mc = client.get('/packets?positions=1&backend=meshcore').get_json()['packets']
        assert [p['from_id'] for p in mc] == ['mc:bbbbbbbbbbbb']
        mt = client.get('/packets?positions=1&backend=meshtastic').get_json()['packets']
        assert {p['port_name'] for p in mt} == {'POSITION_APP'} and len(mt) == 2

    def test_paging_is_not_cut_short_by_adverts_without_a_position(self, tmp_db):
        for i in range(40):
            tmp_db.log_packet(_packet(f'mc:{i:012x}', 'broadcast', 'NODEINFO', 100 - i, backend='meshcore', raw={
                'payload_typename': 'ADVERT', **({'adv_lat': 50.0 + i / 100, 'adv_lon': -3.0} if i % 4 == 0 else {})}))
        _, _, client = make(tmp_db)
        first = client.get('/packets?positions=1&limit=6').get_json()['packets']
        second = client.get('/packets?positions=1&limit=6&offset=6').get_json()['packets']
        assert len(first) == 6 and len(second) == 4                       # ten of the forty carry a position
        assert all(p.get('latitude') for p in first + second)
        assert len({p['id'] for p in first + second}) == 10

    def test_total_counts_positions_not_every_advert(self, tmp_db):
        for i in range(40):
            tmp_db.log_packet(_packet(f'mc:{i:012x}', 'broadcast', 'NODEINFO', 100 - i, backend='meshcore', raw={
                'payload_typename': 'ADVERT', **({'adv_lat': 50.0 + i / 100, 'adv_lon': -3.0} if i % 4 == 0 else {})}))
        _, _, client = make(tmp_db)
        # A first page reads only as far as it needs to: what it has seen is a floor, and says so.
        first = client.get('/packets?positions=1&limit=6').get_json()
        assert len(first['packets']) == 6 and 6 <= first['total'] <= 10 and first['total_capped'] is True
        # Once every row has been read the total is exact: ten of the forty adverts carry a position.
        deep = client.get('/packets?positions=1&limit=6&offset=6').get_json()
        assert len(deep['packets']) == 4 and deep['total'] == 10 and 'total_capped' not in deep
        everything = client.get('/packets?positions=1&limit=1000').get_json()
        assert len(everything['packets']) == 10 and everything['total'] == 10 and 'total_capped' not in everything

    def test_no_positions_means_a_total_of_none(self, tmp_db):
        for i in range(30):
            tmp_db.log_packet(_packet(f'mc:{i:012x}', 'broadcast', 'NODEINFO', i + 1, backend='meshcore',
                                      raw={'payload_typename': 'ADVERT'}))
        _, _, client = make(tmp_db)
        body = client.get('/packets?positions=1').get_json()
        assert body['packets'] == [] and body['total'] == 0

    def test_total_is_a_floor_when_not_everything_was_read(self, tmp_db):
        for i in range(120):
            tmp_db.log_packet(_packet('!11112222', '^all', 'POSITION_APP', i + 1, raw={
                'decoded': {'position': {'latitude': 50.7, 'longitude': -3.5}}}))
        for i in range(120):
            tmp_db.log_packet(_packet(f'mc:{i:012x}', 'broadcast', 'NODEINFO', 200 + i, backend='meshcore', raw={
                'payload_typename': 'ADVERT', **({'adv_lat': 50.4, 'adv_lon': -3.6} if i % 2 else {})}))
        _, _, client = make(tmp_db)
        body = client.get('/packets?positions=1&limit=10').get_json()
        assert len(body['packets']) == 10 and body['total_capped'] is True
        assert 120 <= body['total'] <= 180                                 # never the 240 rows on those ports

    def test_unique_locations_cover_both_networks(self, tmp_db):
        self.seed(tmp_db)
        _, _, client = make(tmp_db)
        got = client.get('/packets?unique_locations=1').get_json()['packets']
        assert sorted(p['backend'] for p in got) == ['meshcore', 'meshtastic']


class TestExcludingTypes:
    def test_everything_but_the_named_ports(self, tmp_db):
        tmp_db.log_packet(_packet('!11112222', '^all', 'POSITION_APP', 5))
        tmp_db.log_packet(_overheard('REQ', '2fa7' + 'be' * 12, 4))
        tmp_db.log_packet(_overheard('ANON_REQ', 'a7' + _KEY, 3))
        tmp_db.log_packet(_packet('!33334444', '^all', 'TELEMETRY_APP', 2))
        tmp_db.log_packet(_overheard('PATH', '2fa7' + 'be' * 12, 1))
        _, _, client = make(tmp_db)
        body = client.get('/packets?port_exclude=ROUTING,ANON_REQ,TRACEROUTE').get_json()
        assert [p['port_name'] for p in body['packets']] == ['TELEMETRY_APP', 'POSITION_APP']
        assert body['filtered'] is True and body['total'] == 2
        both = client.get('/packets?port_exclude=ROUTING,ANON_REQ,TRACEROUTE&backend=meshtastic').get_json()
        assert both['total'] == 2
        assert client.get('/packets?port_exclude=' + 'X' * 300).status_code == 400


class TestUnknownRecipient:
    def test_says_what_is_wrong_and_what_fixes_it(self, tmp_db, caplog):
        orch, _, client = make(tmp_db)
        login(client)
        orch.send_error = RecipientUnknownError("mc:565a38574447 is not in this radio's contact list")
        with caplog.at_level('INFO', logger='meshconsole.web'):
            resp = client.post('/send-message', json={'destination': 'mc:565a38574447', 'message': 'hi'}, headers=CSRF)
        assert resp.status_code == 409
        body = resp.get_json()
        assert body['success'] is False and body['unknown_recipient'] is True
        assert "isn't in the radio's contact list" in body['error'] and 'advertise' in body['error']
        assert 'error_id' not in body                              # an ordinary outcome, not a fault
        assert not [r for r in caplog.records if r.levelname in ('ERROR', 'CRITICAL') or r.exc_info]
        assert client.get('/conversations/mc:565a38574447').get_json()['messages'] == []



def _craft_group(name, text, timestamp=1796750000, flags=0):
    """An overheard group packet's clear payload, built like the firmware does
    for a hashtag channel: channel_hash | HMAC[:2] | AES-128-ECB(text)."""
    from hashlib import sha256
    from Crypto.Cipher import AES
    from Crypto.Hash import HMAC, SHA256
    secret = sha256(name.encode()).digest()[:16]
    plain = timestamp.to_bytes(4, 'little') + bytes([flags]) + text.encode('utf-8')
    plain += b'\0' * ((-len(plain)) % 16)
    cipher = AES.new(secret, AES.MODE_ECB).encrypt(plain)
    h = HMAC.new(secret, digestmod=SHA256); h.update(cipher)
    return (bytes.fromhex(sha256(secret).hexdigest()[:2]) + h.digest()[:2] + cipher).hex()


def _craft_public(text, timestamp=1796750000, flags=0):
    """An overheard packet on MeshCore's standing public channel, which is keyed
    by a fixed published value rather than by hashing a name."""
    from hashlib import sha256
    from Crypto.Cipher import AES
    from Crypto.Hash import HMAC, SHA256
    from meshconsole.meshcore_channels import PUBLIC_CHANNEL_KEY
    key = PUBLIC_CHANNEL_KEY
    plain = timestamp.to_bytes(4, 'little') + bytes([flags]) + text.encode('utf-8')
    plain += b'\0' * ((-len(plain)) % 16)
    cipher = AES.new(key, AES.MODE_ECB).encrypt(plain)
    h = HMAC.new(key, digestmod=SHA256); h.update(cipher)
    return (bytes.fromhex(sha256(key).hexdigest()[:2]) + h.digest()[:2] + cipher).hex()


class TestSamePacket:
    """Every row of one packet comes back with the same ``packet_key``."""

    def test_the_live_feed_and_a_filtered_list_both_carry_it(self, tmp_db):
        rows = [_packet('!11112222', '^all', 'POSITION_APP', 2, raw={'from': 0x11112222, 'id': 4242},
                        device_id=f'meshtastic:!0000000{n}') for n in (1, 2)]
        rows.append(_packet('!11112222', '^all', 'POSITION_APP', 1, raw={'from': 0x11112222, 'id': 4243},
                            device_id='meshtastic:!00000001'))
        for r in rows:
            tmp_db.log_packet(r)
        _, _, client = make(tmp_db, feed=[dict(r) for r in rows])
        for url in ('/packets', '/packets?backend=meshtastic'):
            got = client.get(url).get_json()['packets']
            assert sorted(p.get('packet_key') for p in got) == [
                'mt:11112222:00001092', 'mt:11112222:00001092', 'mt:11112222:00001093'], url

    def test_a_row_with_nothing_to_go_by_has_none(self, tmp_db):
        tmp_db.log_packet(_packet('!11112222', '^all', 'TELEMETRY_APP', 1))
        _, _, client = make(tmp_db)
        (p,) = client.get('/packets?backend=meshtastic').get_json()['packets']
        assert 'packet_key' not in p

    def test_the_stored_row_is_left_as_it_was(self, tmp_db):
        row = _packet('!11112222', '^all', 'POSITION_APP', 1, raw={'from': 1, 'id': 2})
        feed = [row]
        _, _, client = make(tmp_db, feed=feed)
        assert client.get('/packets').get_json()['packets'][0]['packet_key'] == 'mt:00000001:00000002'
        assert 'packet_key' not in feed[0]


class TestOverheardChannels:
    """Overheard group chat is named and read when the channel name is known,
    and shown as anonymous activity when it is not."""

    @pytest.fixture(autouse=True)
    def _need_crypto(self):
        pytest.importorskip('Crypto')

    def test_recognised_channel_chat_is_decoded_on_packets(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'net at 8 on the hill')))
        _, _, client = make(tmp_db)
        (p,) = client.get('/packets?backend=meshcore').get_json()['packets']
        assert p['channel_name'] == '#Devon'
        assert p['channel_text'] == 'net at 8 on the hill'

    def test_a_message_delivered_and_the_same_one_overheard_are_one_packet(self, tmp_db):
        # One radio is on the channel and hands the message over read; another
        # is not and overhears it, once from each repeater that passes it on.
        sent, text = 1796750000, 'Hill Top: net at 8 on the hill'
        group = _craft_group('#Devon', text, timestamp=sent)
        delivered = _packet('Hill Top', 'channel:#Devon', 'TEXT_MESSAGE', 3, backend='meshcore', text=text,
                            raw={'type': 'CHAN', 'channel_idx': 2, 'sender_timestamp': sent, 'txt_type': 0},
                            device_id='meshcore:mc:aaaaaaaaaaaa')
        tmp_db.log_packet(delivered)
        for path, pkt_hash in (('aabb', 77), ('aabbcc', 77)):
            row = _overheard('GRP_TXT', group, minutes_ago=2, path=path)
            row['raw_packet'].update(pkt_hash=pkt_hash, payload_type=5)
            row['device_id'] = 'meshcore:mc:bbbbbbbbbbbb'
            tmp_db.log_packet(row)
        other = _overheard('GRP_TXT', _craft_group('#Devon', 'Hill Top: and bring cake', timestamp=sent))
        other['raw_packet'].update(pkt_hash=78, payload_type=5)
        tmp_db.log_packet(other)
        _, _, client = make(tmp_db)
        rows = client.get('/packets?backend=meshcore').get_json()['packets']
        keys = {(p['port_name'], p.get('channel_text') or p.get('message')): p.get('packet_key') for p in rows}
        assert len(rows) == 4
        same = keys[('TEXT_MESSAGE', text)]
        assert same and same.startswith('mc:m:')
        assert keys[('GRP_TXT', text)] == same
        assert sum(1 for p in rows if p.get('packet_key') == same) == 3
        assert keys[('GRP_TXT', 'Hill Top: and bring cake')] not in ('', None, same)

    def test_overheard_chat_that_cannot_be_read_goes_by_its_payload(self, tmp_db):
        for path in ('aabb', 'ccdd'):
            row = _overheard('GRP_TXT', _craft_group('#NobodyKnowsThis', 'hush'), path=path)
            row['raw_packet'].update(pkt_hash=0xBEEF, payload_type=5)
            tmp_db.log_packet(row)
        _, _, client = make(tmp_db)
        rows = client.get('/packets?backend=meshcore').get_json()['packets']
        assert [p.get('packet_key') for p in rows] == ['mc:p:5:0000beef'] * 2

    def test_excluded_channel_is_not_decoded(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'should stay hidden')))
        _, _, client = make(tmp_db, channels={'exclude': '#Devon'})
        (p,) = client.get('/packets?backend=meshcore').get_json()['packets']
        assert p.get('channel_hash')                      # activity still visible
        assert 'channel_name' not in p and 'channel_text' not in p

    def test_unknown_channel_shows_a_hash_but_no_text(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#NobodyKnowsThis', 'hush')))
        _, _, client = make(tmp_db)
        (p,) = client.get('/packets?backend=meshcore').get_json()['packets']
        assert p.get('channel_hash')
        assert 'channel_name' not in p and 'channel_text' not in p

    def test_operator_configured_name_is_recognised(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#MyVillageNet', 'evening all')))
        _, _, client = make(tmp_db, channels={'recognise': '#MyVillageNet, #Spare'})
        (p,) = client.get('/packets?backend=meshcore').get_json()['packets']
        assert p['channel_name'] == '#MyVillageNet' and p['channel_text'] == 'evening all'

    def test_overheard_channels_endpoint_groups_recognised_and_unknown(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'first'), minutes_ago=3))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'second'), minutes_ago=2))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#NobodyKnowsThis', 'x'), minutes_ago=1))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        devon = [c for c in body['recognised'] if c['name'] == '#Devon']
        assert devon and devon[0]['messages'] == 2
        assert [m['text'] for m in devon[0]['recent']] == ['second', 'first']      # newest first
        assert 'on_radio' not in devon[0]                 # a channel a radio is on is not listed here at all
        assert body['unknown'] and body['unknown'][0]['packets'] >= 1

    def test_a_channel_is_named_only_once_a_message_is_read_on_it(self, tmp_db):
        # Data packets alone are too thin to put a name in the list: they stay
        # as activity under the hash until a message is read on the channel.
        tmp_db.log_packet(_overheard('GRP_DATA', _craft_group('#devon', 'telemetry'), minutes_ago=3))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert body['recognised'] == []
        assert [c['packets'] for c in body['unknown']] == [1]

    def test_everyday_public_channels_are_recognised_out_of_the_box(self, tmp_db):
        for i, name in enumerate(('#yorkshire', '#weather', '#isleofwight', '#devon-chat')):
            tmp_db.log_packet(_overheard('GRP_TXT', _craft_group(name, 'M0ABC: hello'), minutes_ago=i + 1))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert {c['name'] for c in body['recognised']} == {'#yorkshire', '#weather', '#isleofwight', '#devon-chat'}
        assert body['unknown'] == []

    def test_a_channel_mentioned_in_chat_is_recognised_when_heard(self, tmp_db):
        # Nobody configured '#our-village'; somebody named it in channel chat.
        tmp_db.log_message(_ts(30), 'mc:aa11', 'channel:Public', 'TEXT_MESSAGE_APP',
                           "we've moved to #our-village", backend='meshcore')
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#our-village', 'M0ABC: evening'), minutes_ago=2))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert [(c['name'], c['messages']) for c in body['recognised']] == [('#our-village', 1)]
        thread = client.get('/channel-messages/%23our-village?backend=meshcore').get_json()
        assert [m['message'] for m in thread['messages']] == ['M0ABC: evening']

    def test_the_public_channel_is_recognised_when_a_radio_is_not_on_it(self, tmp_db):
        # Overheard public chat reads under the fixed public key, so it is named
        # "Public" like any recognised channel when no radio of ours is on it.
        now = int(time.time())
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_public('Ana: morning', now), minutes_ago=2))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        pub = [c for c in body['recognised'] if c['name'] == 'Public']
        assert pub and pub[0]['messages'] == 1
        assert [m['text'] for m in pub[0]['recent']] == ['Ana: morning']

    def test_the_public_channel_a_radio_is_on_is_not_relisted_as_overheard(self, tmp_db):
        # Regression: the public channel is keyed by a fixed value, not by hashing
        # "Public".  When a radio is on it, the overheard copy must be suppressed
        # by that key -- else the channel shows up twice, once as our own and once
        # overheard, with the very same messages.
        from meshconsole.meshcore_channels import PUBLIC_CHANNEL_KEY
        now = int(time.time())
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_public('Ana: morning', now), minutes_ago=2))
        orch, _, client = make(tmp_db)
        orch.backends[1].channel_keys = lambda: {PUBLIC_CHANNEL_KEY}
        body = client.get('/overheard-channels').get_json()
        assert [c['name'] for c in body['recognised'] if c['name'] == 'Public'] == []

    def test_a_mention_alone_shows_nothing(self, tmp_db):
        # Only actual traffic is ever listed: a name being talked about is not
        # a channel being heard.
        tmp_db.log_message(_ts(30), 'mc:aa11', 'channel:Public', 'TEXT_MESSAGE_APP',
                           'has anyone tried #our-village?', backend='meshcore')
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert body['recognised'] == [] and body['unknown'] == []

    def test_names_in_direct_messages_are_never_learned(self, tmp_db):
        tmp_db.log_message(_ts(30), 'mc:aa11', 'mc:bb22', 'TEXT_MESSAGE_APP',
                           'between us: #our-village', backend='meshcore')
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#our-village', 'M0ABC: evening'), minutes_ago=2))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert body['recognised'] == []
        assert [c['packets'] for c in body['unknown']] == [1]          # heard, but not named

    def test_a_name_read_on_one_overheard_channel_opens_another(self, tmp_db):
        # '#devon' is built in; a message on it names '#our-village', and the
        # packets already heard on that are read in the same pass.
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#our-village', 'M0ABC: evening'), minutes_ago=5))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#devon', 'G4XYZ: net is on #our-village'), minutes_ago=3))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert {c['name'] for c in body['recognised']} == {'#devon', '#our-village'}
        assert body['unknown'] == []

    def test_learning_from_chat_can_be_turned_off(self, tmp_db):
        tmp_db.log_message(_ts(30), 'mc:aa11', 'channel:Public', 'TEXT_MESSAGE_APP',
                           "we've moved to #our-village", backend='meshcore')
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#our-village', 'M0ABC: evening'), minutes_ago=2))
        _, _, client = make(tmp_db, channels={'learn': 'false'})
        body = client.get('/overheard-channels').get_json()
        assert body['recognised'] == []

    def test_only_recently_active_channels_are_listed(self, tmp_db):
        # Named or not, a channel silent longer than the 48 h window drops off;
        # a recent one stays.
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'old'), minutes_ago=60 * 60))      # 60 h ago
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Cornwall', 'fresh'), minutes_ago=30))      # 30 min ago
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#NobodyKnowsThis', 'stale'), minutes_ago=60 * 60))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        names = {c['name'] for c in body['recognised']}
        assert '#Cornwall' in names
        assert '#Devon' not in names                    # recognised but stale → gone
        assert body['unknown'] == []                    # the stale unknown channel is gone too

    def test_messages_on_a_channel_we_are_on_are_not_relisted_as_unknown(self, tmp_db):
        # 'Public' is on the radio (FakeBackend) — its overheard DATA should not
        # clutter the unknown list under a bare hash once it is recognised there.
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'hi')))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert all(c['hash'] for c in body['unknown'])        # unknown entries always carry a hash

    def test_overheard_channel_opens_as_a_readonly_thread(self, tmp_db):
        # A recognised channel the station is not on has no stored channel
        # messages; its chat is decoded on demand for the unified thread view.
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'net at 8'), minutes_ago=3))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'see you there'), minutes_ago=1))
        _, _, client = make(tmp_db)
        body = client.get('/channel-messages/%23Devon?backend=meshcore').get_json()
        assert [m['message'] for m in body['messages']] == ['net at 8', 'see you there']   # oldest first
        assert all(m['is_self'] is False for m in body['messages'])

    def test_a_listened_message_is_shaped_like_a_stored_one(self, tmp_db):
        # The reader shows both kinds of channel the same way, so a message read
        # from a group packet has to carry what a stored one does: above all its
        # sender, which is what makes the name in the thread a node to click.
        tmp_db.log_message(_ts(4), 'M0ABC', 'channel:test', 'TEXT_MESSAGE', 'M0ABC: on our own channel',
                           backend='meshcore')
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'G4XYZ: net at 8'), minutes_ago=3))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'no name on this one'), minutes_ago=2))
        _, _, client = make(tmp_db)
        (stored,) = client.get('/channel-messages/test?backend=meshcore').get_json()['messages']
        named, bare = client.get('/channel-messages/%23Devon?backend=meshcore').get_json()['messages']
        assert set(named) == set(stored)                     # the same fields, nothing to tell them apart by
        assert (named['from_id'], named['from_name']) == ('G4XYZ', 'G4XYZ')
        assert named['message'] == 'G4XYZ: net at 8'         # as stored ones are: the reader trims the name
        assert named['to_id'] == 'channel:#Devon' and named['backend'] == 'meshcore'
        assert bare['from_id'] == 'channel'                  # what a stored message with no name gets too

    def test_a_message_read_off_the_air_says_who_sent_it(self, tmp_db):
        # The packet list shows the sender of a channel message the same way
        # whichever kind of channel it was on.
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'G4XYZ: net at 8'), minutes_ago=2))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'no name on this one'), minutes_ago=1))
        _, _, client = make(tmp_db)
        bare, named = client.get('/packets?backend=meshcore').get_json()['packets']
        assert named['channel_text'] == 'G4XYZ: net at 8' and named['channel_sender'] == 'G4XYZ'
        assert bare['channel_text'] == 'no name on this one' and 'channel_sender' not in bare

    def test_a_sender_known_by_name_only_has_a_page(self, tmp_db):
        # Stored under the name on one of the station's own channels: there is
        # no key, so the name is all there is to look it up by.
        tmp_db.log_packet(_packet('M0ABC', 'channel:test', 'TEXT_MESSAGE', 5, backend='meshcore',
                                  text='M0ABC: on our own channel'))
        _, _, client = make(tmp_db)
        who = client.get('/api/node/M0ABC').get_json()
        assert who['name_only'] is True and who['backend'] == 'meshcore'
        assert who['name'] == 'M0ABC' and who['packets_24h'] == 1
        assert [p['message'] for p in who['recent_packets']] == ['M0ABC: on our own channel']

    def test_a_sender_heard_only_off_the_air_has_one_too(self, tmp_db):
        again = _craft_group('#Devon', 'G4XYZ: net at 8')
        tmp_db.log_packet(_overheard('GRP_TXT', again, minutes_ago=9))
        tmp_db.log_packet(_overheard('GRP_TXT', again, minutes_ago=8))            # passed on by a repeater
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#cornwall', 'G4XYZ: and here'), minutes_ago=3))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'M0ABC: somebody else'), minutes_ago=2))
        _, _, client = make(tmp_db)
        who = client.get('/api/node/G4XYZ').get_json()
        assert who['name_only'] is True and who['backend'] == 'meshcore'
        assert who['packets_24h'] == 2 and who['port_counts'] == {'GRP_TXT': 2}   # heard twice is one message
        assert [(p['channel_name'], p['channel_text']) for p in who['recent_packets']] == [
            ('#cornwall', 'G4XYZ: and here'), ('#Devon', 'G4XYZ: net at 8')]      # newest first
        assert who['first_seen'] < who['last_seen']
        assert client.get('/api/node/G4XY').status_code == 404                    # the whole name, or nothing

    def test_what_a_sender_said_on_both_kinds_of_channel_is_together(self, tmp_db):
        tmp_db.log_packet(_packet('G4XYZ', 'channel:test', 'TEXT_MESSAGE', 6, backend='meshcore',
                                  text='G4XYZ: on our own channel'))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'G4XYZ: net at 8'), minutes_ago=2))
        _, _, client = make(tmp_db)
        who = client.get('/api/node/G4XYZ').get_json()
        assert who['packets_24h'] == 2
        assert [p['port_name'] for p in who['recent_packets']] == ['GRP_TXT', 'TEXT_MESSAGE']

    def test_the_list_names_who_spoke_last(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'G4XYZ: first'), minutes_ago=3))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'M0ABC: latest'), minutes_ago=1))
        _, _, client = make(tmp_db)
        (devon,) = client.get('/overheard-channels').get_json()['recognised']
        assert (devon['recent'][0]['sender'], devon['recent'][0]['text']) == ('M0ABC', 'M0ABC: latest')

    def test_channels_are_listed_most_recent_first(self, tmp_db):
        for _ in range(3):
            tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#devon', 'G4XYZ: busy'), minutes_ago=30))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#cornwall', 'M0ABC: just now'), minutes_ago=1))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert [c['name'] for c in body['recognised']] == ['#cornwall', '#devon']

    def test_the_radios_that_hear_a_channel_are_named(self, tmp_db):
        packet = _overheard('GRP_TXT', _craft_group('#Devon', 'G4XYZ: hello'))
        tmp_db.log_packet({**packet, 'device_id': 'mc-1'})
        _, _, client = make(tmp_db)
        (devon,) = client.get('/overheard-channels').get_json()['recognised']
        assert devon['devices'] == ['mc-1']

    def test_a_channel_a_radio_is_on_is_not_listed_a_second_time(self, tmp_db):
        # With two radios, the one that is not on '#test' hears it as group
        # packets while the one that is stores its messages. It is one channel.
        from meshconsole.meshcore_channels import derive_secret
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#test', 'G4XYZ: one of ours'), minutes_ago=2))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Test', 'G4XYZ: another spelling'), minutes_ago=1))
        orch, _, client = make(tmp_db)
        orch.backends[1].channel_keys = lambda: {derive_secret('#test')}
        body = client.get('/overheard-channels').get_json()
        # '#Test' has its own key: it is a different channel, and still listed.
        assert [c['name'] for c in body['recognised']] == ['#Test']
        assert body['unknown'] == []                         # nor does ours turn up as a bare hash

    def test_a_message_heard_twice_is_one_message(self, tmp_db):
        # Two radios hear the same packet, and one of them hears it again as a
        # repeater passes it on. Saying the same thing a second time is a new
        # packet, and stays.
        once = _craft_group('#Devon', 'G4XYZ: net at 8', timestamp=1796750000)
        again = _craft_group('#Devon', 'G4XYZ: net at 8', timestamp=1796750090)
        tmp_db.log_packet({**_overheard('GRP_TXT', once, minutes_ago=5), 'device_id': 'mc-1'})
        tmp_db.log_packet({**_overheard('GRP_TXT', once, minutes_ago=5), 'device_id': 'mc-2'})
        tmp_db.log_packet({**_overheard('GRP_TXT', once.upper(), minutes_ago=4), 'device_id': 'mc-1'})
        tmp_db.log_packet({**_overheard('GRP_TXT', again, minutes_ago=3), 'device_id': 'mc-1'})
        _, _, client = make(tmp_db)
        (devon,) = client.get('/overheard-channels').get_json()['recognised']
        assert devon['messages'] == 2 and len(devon['recent']) == 2
        assert sorted(devon['devices']) == ['mc-1', 'mc-2']
        thread = client.get('/channel-messages/%23Devon?backend=meshcore').get_json()['messages']
        assert [m['message'] for m in thread] == ['G4XYZ: net at 8', 'G4XYZ: net at 8']

    def test_a_new_message_shows_without_waiting_for_the_cache(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'G4XYZ: first'), minutes_ago=2))
        _, _, client = make(tmp_db)
        url = '/channel-messages/%23Devon?backend=meshcore'
        assert len(client.get(url).get_json()['messages']) == 1
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'M0ABC: second'), minutes_ago=1))
        assert [m['from_id'] for m in client.get(url).get_json()['messages']] == ['G4XYZ', 'M0ABC']

    def test_unknown_channel_thread_stays_empty(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#NobodyKnowsThis', 'hush')))
        _, _, client = make(tmp_db)
        body = client.get('/channel-messages/%23NobodyKnowsThis?backend=meshcore').get_json()
        assert body['messages'] == []

    def test_overheard_thread_search_filters_the_decoded_text(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'net at 8'), minutes_ago=2))
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'weather looks wet'), minutes_ago=1))
        _, _, client = make(tmp_db)
        body = client.get('/channel-messages/%23Devon?backend=meshcore&search=weather').get_json()
        assert [m['message'] for m in body['messages']] == ['weather looks wet']

    def test_excluded_channel_has_no_readable_thread(self, tmp_db):
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#Devon', 'should stay hidden')))
        _, _, client = make(tmp_db, channels={'exclude': '#Devon'})
        body = client.get('/channel-messages/%23Devon?backend=meshcore').get_json()
        assert body['messages'] == []


class TestChannelNamesAreKept:
    """A channel name learned from chat is stored, so a restart does not forget it."""

    def _forget_packets(self, db):
        with db.lock:
            db.cursor.execute('DELETE FROM packets')
            db.conn.commit()

    def test_names_come_back_longest_unmentioned_first(self, tmp_db):
        tmp_db.remember_channel_names(['#first-net'])
        tmp_db.remember_channel_names(['#second-net'])
        tmp_db.remember_channel_names(['#first-net', '', None])          # mentioned again
        assert tmp_db.load_channel_names() == ['#second-net', '#first-net']

    def test_only_so_many_are_stored(self, tmp_db):
        for i in range(6):
            tmp_db.remember_channel_names([f'#net{i}'], keep=4)
        assert tmp_db.load_channel_names() == ['#net2', '#net3', '#net4', '#net5']

    def test_a_name_read_on_a_listened_channel_outlives_a_restart(self, tmp_db):
        # '#devon' is built in; a message on it names '#our-village'.
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#devon', 'G4XYZ: net is on #our-village'), minutes_ago=3))
        _, _, client = make(tmp_db)
        client.get('/overheard-channels')
        assert tmp_db.load_channel_names() == ['#our-village']
        # Long after that message has gone, and after a restart, the channel is heard.
        self._forget_packets(tmp_db)
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#our-village', 'M0ABC: evening'), minutes_ago=1))
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert [(c['name'], c['messages']) for c in body['recognised']] == [('#our-village', 1)]
        thread = client.get('/channel-messages/%23our-village?backend=meshcore').get_json()
        assert [m['message'] for m in thread['messages']] == ['M0ABC: evening']

    def test_a_name_said_on_one_of_our_own_channels_is_stored_too(self, tmp_db):
        tmp_db.log_message(_ts(30), 'mc:aa11', 'channel:Public', 'TEXT_MESSAGE_APP',
                           "we've moved to #our-village", backend='meshcore')
        _, _, client = make(tmp_db)
        client.get('/overheard-channels')
        assert tmp_db.load_channel_names() == ['#our-village']

    def test_a_stored_name_still_shows_nothing_until_it_is_heard(self, tmp_db):
        tmp_db.remember_channel_names(['#our-village'])
        _, _, client = make(tmp_db)
        body = client.get('/overheard-channels').get_json()
        assert body['recognised'] == [] and body['unknown'] == []

    def test_stored_names_stay_out_with_learning_off(self, tmp_db):
        tmp_db.remember_channel_names(['#our-village'])
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#our-village', 'M0ABC: evening'), minutes_ago=1))
        orch, _, client = make(tmp_db, channels={'learn': 'false'})
        assert client.get('/overheard-channels').get_json()['recognised'] == []
        assert orch.packet_listeners == []

    def test_an_excluded_name_stays_out_even_when_stored(self, tmp_db):
        tmp_db.remember_channel_names(['#our-village'])
        tmp_db.log_packet(_overheard('GRP_TXT', _craft_group('#our-village', 'M0ABC: evening'), minutes_ago=1))
        _, _, client = make(tmp_db, channels={'exclude': '#Our-Village'})
        assert client.get('/overheard-channels').get_json()['recognised'] == []

    def test_names_are_learned_as_chat_arrives(self, tmp_db):
        # Nobody has to open Chat for a name to be picked up.
        orch, _, _ = make(tmp_db)
        (arrived,) = orch.packet_listeners
        arrived(_overheard('GRP_TXT', _craft_group('#devon', 'G4XYZ: net is on #our-village')))
        assert tmp_db.load_channel_names() == ['#our-village']
        arrived(_packet('mc:aa11', 'channel:Public', 'TEXT_MESSAGE', backend='meshcore', text='also #other-net'))
        assert tmp_db.load_channel_names() == ['#our-village', '#other-net']

    def test_arriving_direct_messages_and_unread_chat_teach_nothing(self, tmp_db):
        orch, _, _ = make(tmp_db)
        (arrived,) = orch.packet_listeners
        arrived(_packet('mc:aa11', 'mc:bb22', 'TEXT_MESSAGE', backend='meshcore', text='between us: #secret-net'))
        arrived(_overheard('GRP_TXT', _craft_group('#NobodyKnowsThis', 'G4XYZ: try #hidden-net')))
        arrived(_overheard('GRP_TXT', 'not a payload'))
        assert tmp_db.load_channel_names() == []

