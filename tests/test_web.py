"""
Tests for the web/API layer (meshconsole.web).

A small fake orchestrator plus a real temp-file DatabaseHandler drive the
Flask test client; no radios are involved.
"""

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
from meshconsole.errors import TracerouteBusyError, UnknownDeviceError
from meshconsole.models import BackendType
from meshconsole.web import (
    AttemptLimiter, CSRF_HEADER, CSRF_VALUE, ResponseCache, TokenBucket,
    create_app, hash_password, verify_password_hash,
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

    def __init__(self, db, security=None, web_cfg=None, feed=()):
        self.config = configparser.ConfigParser(interpolation=None)
        self.config['Security'] = dict(security or {})
        self.config['Web'] = dict(web_cfg or {})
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


def make(db, feed=(), security=None, web_cfg=None):
    sec = {'auth_password': PASSWORD}
    if security is not None:
        sec = security
    orch = FakeOrchestrator(db, security=sec, web_cfg=web_cfg, feed=feed)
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
            assert 'https://*.tile.openstreetmap.org' in csp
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
        assert body == f"const CACHE = 'mc-{__version__}';"
        assert client2.get('/').get_data(as_text=True) == f'v{__version__}'


# ── Authentication ────────────────────────────────────────────────

class TestAuth:
    def test_login_logout_flow(self, tmp_db):
        _, _, client = make(tmp_db)
        st = client.get('/auth/status').get_json()
        assert st == {'auth_required': True, 'authenticated': False, 'auth_configured': True,
                      'transmit_enabled': True, 'public_read': True}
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

        assert client.get('/').status_code == 200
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
                             'last_seen', 'position', 'telemetry', 'packets_24h', 'port_counts',
                             'neighbors', 'recent_packets'}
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

    def test_nodes_include_role(self, seeded):
        db, _ = seeded
        _, _, client = make(db)
        nodes = client.get('/nodes').get_json()['nodes']
        assert nodes[0]['longName'] == 'Hilltop' and nodes[0]['role'] == 'ROUTER'


# ── Caching and errors ────────────────────────────────────────────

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
