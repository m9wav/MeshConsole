"""
MeshConsole Web Server
-----------------------
Flask application and all HTTP routes.

Usage:
    app = create_app(orchestrator)
    orchestrator.serve_app(app)          # or any WSGI server

Access model
~~~~~~~~~~~~
* Reading the public mesh feed is open by default (``[Security] public_read``).
* Direct messages never leave the server without authentication.
* Anything that transmits, changes a radio, exports the database or reads
  DM threads requires authentication.  With no usable password configured
  those routes are disabled, unless ``allow_unauthenticated_send = true``.
* Every non-GET request must carry ``X-Requested-With: MeshConsole``.

Author: M9WAV
License: MIT
"""

import sqlite3
import base64
import csv
import gzip
import hashlib
import hmac
import importlib.resources
import io
import ipaddress
import json
import logging
import os
import secrets
import threading
import time
import uuid
import zlib

from collections import OrderedDict, deque
from datetime import datetime, timedelta
from functools import wraps

from flask import Flask, render_template, jsonify, Response, request, session
from flask.sessions import SecureCookieSessionInterface

from meshconsole.config import node_list_days
from meshconsole.database import (
    PLACEHOLDER_NODE_IDS, decode_raw_packet, is_dm_packet as _db_is_dm_packet, _TEXT_PORTS as _DM_TEXT_PORTS,
)
from meshconsole.errors import MeshtasticToolError, RecipientUnknownError, TracerouteBusyError, UnknownDeviceError
from meshconsole.meshcore_rx import rx_parties, sender_prefix
from meshconsole.meshcore_channels import (
    MAX_LEARNED, ChannelBook, channel_hash_for, decode_group, derive_hash,
    directory_refresh_seconds, fetch_directory_names, group_channel_hash, group_sender)
from meshconsole.models import BackendType
from meshconsole.backend.feeder import MAX_BATCH_NAME, MAX_FRAMES_PER_POST, FeederNotRunning
from meshconsole.backbone import Backbone
from meshconsole.path_solver import MAX_PATH_BYTES, STATION, PathSolver, _km, is_travelled, path_hash_size, split_path
from meshconsole.placement import place, usable
from meshconsole.quiet import hour_of
from meshconsole.regions import RegionBook, scope_of
from meshconsole.same_packet import message_key, packet_key

logger = logging.getLogger(__name__)

GUNICORN_STREAM_CAP = 16     # live streams allowed under the gunicorn entry point


def cap_gunicorn_streams(tool, cap: int = GUNICORN_STREAM_CAP) -> int | None:
    """Clamp the live-stream (SSE) cap for the gunicorn entry point.

    Under gunicorn each open live stream holds a worker thread for ~60 s, so more
    streams than ``--threads`` would starve every other request (login, feeder
    posts, the API).  Clamp however the operator set it -- the example config's
    ``sse_max_clients = 64`` would otherwise let a few dozen open tabs take every
    thread.  Returns the effective cap, or ``None`` when there is no broker."""
    broker = getattr(tool, '_sse', None)
    if broker is None:
        return None
    if broker.max_subscribers > cap:
        logger.warning("[Web] sse_max_clients=%s capped at %s under gunicorn "
                       "(one worker thread per live stream)", broker.max_subscribers, cap)
        broker.max_subscribers = cap
    return broker.max_subscribers


CSRF_HEADER = 'X-Requested-With'
CSRF_VALUE = 'MeshConsole'

CONTENT_SECURITY_POLICY = (
    "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data: blob: https://tile.openstreetmap.org https://*.tile.openstreetmap.org; font-src 'self'; "
    "connect-src 'self'; worker-src 'self'; manifest-src 'self'; "
    "frame-ancestors 'none'; base-uri 'self'; form-action 'self'"
)

DEFAULT_PASSWORDS = {'changeme', 'change-me', 'password'}
ENV_SECRET_KEY = 'MESHCONSOLE_SECRET_KEY'
SECRET_KEY_FILENAME = '.meshconsole_secret'
AUTH_FILENAME = '.meshconsole_auth'      # operator password set in the browser (scrypt hash)
PASSWORD_MIN_LENGTH, PASSWORD_MAX_LENGTH = 8, 128

# Longest text accepted for transmission, in UTF-8 bytes.
MAX_MESSAGE_BYTES = {'meshtastic': 228, 'meshcore': 200}
MAX_ID_LENGTH = 96
# Overheard channels (named and unknown alike) are listed only while they are
# active: a channel silent longer than this drops off, matching the 48 h window
# the rest of the app uses for channel activity.
OVERHEARD_WINDOW_HOURS = 48
LEARN_FROM_DAYS = 30            # how far back channel chat is read for channel names
LEARN_EVERY_SECONDS = 60        # ...and how often it is read again
SAID_DAYS = 30                  # how far back "last spoke on a channel" is read
SAID_EVERY_SECONDS = 20         # ...and how often what has arrived since is added
SAID_REREAD_HOURS = 2           # each reading goes back this far, so a clock set back loses nothing
REMEMBER_EVERY_SECONDS = 600    # how often names that were only mentioned again are stored
HEARD_HOURS = 25                # "last heard" covers at least the day a list calls a node online or quiet in
HEARD_REREAD_HOURS = 2          # each later reading goes back this far, so a clock set back loses nothing
_VALID_BACKENDS = ('meshtastic', 'meshcore')
_SAFE_METHODS = ('GET', 'HEAD', 'OPTIONS')

# Routes that stay reachable when public_read is off.
_ALWAYS_OPEN = frozenset({
    'index', 'static', 'static_versioned', 'pwa_manifest', 'pwa_icon', 'pwa_service_worker',
    'login', 'logout', 'auth_status', 'auth_setup', 'api_health',
    # A feeder is let in by its own key, not by a session.
    'api_feeder',
})

# What one feeder may post in a minute.  A radio on one LoRa channel cannot
# hear frames faster than they fit on the air, which is far below this; the
# limits are there so that a key in the wrong hands cannot fill the database.
FEEDER_POSTS_PER_MINUTE = 120
FEEDER_FRAMES_PER_MINUTE = 300

# The two routes that serve files from the static folder.
_STATIC_ENDPOINTS = ('static', 'static_versioned')


class AssetVersion:
    """A short token naming the exact set of static files being served.

    The page loads its scripts and styles from ``/static/v-<token>/...``.
    Because the token is derived from the files' contents, such an address
    never changes meaning, so browsers may keep the response for good and a
    return visit fetches none of them.  An upgrade (or an edited file)
    produces a new token and therefore new addresses.

    The contents are only re-read when a file's size or modification time
    changes; that is checked at most every ``check_every`` seconds.
    """

    def __init__(self, folder, release: str, check_every: float = 2.0):
        self._folder = folder                # a callable: tests swap the folder
        self._release = release
        self._check_every = check_every
        self._lock = threading.Lock()
        self._checked = 0.0
        self._signature = None
        self._token = release

    def _scan(self):
        folder = self._folder()
        entries = []
        for root, dirs, files in os.walk(folder):
            dirs.sort()
            for name in sorted(files):
                full = os.path.join(root, name)
                try:
                    st = os.stat(full)
                except OSError:
                    continue
                entries.append((os.path.relpath(full, folder).replace(os.sep, '/'),
                                full, st.st_size, st.st_mtime_ns))
        return folder, entries

    @property
    def token(self) -> str:
        now = time.monotonic()
        with self._lock:
            if self._signature is not None and now - self._checked < self._check_every:
                return self._token
            self._checked = now
            try:
                folder, entries = self._scan()
            except OSError:
                return self._token
            signature = (folder, tuple((rel, size, mtime) for rel, _full, size, mtime in entries))
            if signature != self._signature:
                digest = hashlib.sha256()
                for rel, full, _size, _mtime in entries:
                    digest.update(rel.encode('utf-8', 'replace') + b'\0')
                    try:
                        with open(full, 'rb') as f:
                            for chunk in iter(lambda: f.read(65536), b''):
                                digest.update(chunk)
                    except OSError:
                        pass
                    digest.update(b'\0')
                self._signature = signature
                self._token = f'{self._release}-{digest.hexdigest()[:10]}'
            return self._token

# Addresses first-run setup accepts: this machine, RFC 1918 / unique-local
# networks and link-local.  Spelled out rather than ``ip.is_private``, which
# also covers documentation and benchmarking ranges.
_LOCAL_NETWORKS = tuple(ipaddress.ip_network(n) for n in (
    '127.0.0.0/8', '10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', '169.254.0.0/16',
    '::1/128', 'fc00::/7', 'fe80::/10',
))


def is_local_address(addr) -> bool:
    """True for loopback, private-network and link-local client addresses."""
    try:
        ip = ipaddress.ip_address(str(addr or '').split('%', 1)[0].strip())
    except ValueError:
        return False
    mapped = getattr(ip, 'ipv4_mapped', None)
    if mapped is not None:
        ip = mapped
    return any(ip.version == net.version and ip in net for net in _LOCAL_NETWORKS)

_FALLBACK_SERVICE_WORKER = """// MeshConsole: no cached shell in this build.
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (event) => {
    event.waitUntil(
        caches.keys().then((names) => Promise.all(names.map((n) => caches.delete(n))))
            .then(() => self.clients.claim())
    );
});
"""


# ── Small infrastructure ──────────────────────────────────────────

class BadRequest(ValueError):
    """A request parameter failed validation (answered with HTTP 400)."""


class ResponseCache:
    """Bounded, thread-safe LRU cache of rendered responses.

    Entries expire after their TTL; an entry stored with a ``generation``
    stays valid for as long as the caller presents the same generation.
    """

    def __init__(self, max_entries: int = 64):
        self._max = max(1, max_entries)
        self._lock = threading.Lock()
        self._store: 'OrderedDict[str, tuple]' = OrderedDict()

    def __len__(self) -> int:
        with self._lock:
            return len(self._store)

    def get(self, key, ttl, generation=None):
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return None
            stored_at, value, stored_gen = entry
            fresh = (now - stored_at) < ttl
            if generation is not None:
                fresh = fresh or stored_gen == generation
            if not fresh:
                del self._store[key]
                return None
            self._store.move_to_end(key)
            return value

    def set(self, key, value, generation=None):
        with self._lock:
            self._store[key] = (time.monotonic(), value, generation)
            self._store.move_to_end(key)
            while len(self._store) > self._max:
                self._store.popitem(last=False)

    def drop_prefix(self, prefix: str) -> None:
        """Forget every entry whose key starts with ``prefix``."""
        with self._lock:
            for key in [k for k in self._store if str(k).startswith(prefix)]:
                del self._store[key]


# Kept under its old private name for anything that imported it.
_ResponseCache = ResponseCache


class AttemptLimiter:
    """Sliding-window counter per key (login failures per client address)."""

    MAX_KEYS = 10000      # hard cap on tracked keys, so a flood cannot grow the table

    def __init__(self, max_attempts: int, window_seconds: float, clock=time.monotonic):
        self.max_attempts = max_attempts
        self.window = window_seconds
        self._clock = clock
        self._lock = threading.Lock()
        self._events: 'dict[str, deque]' = {}

    def _trim(self, key, now):
        q = self._events.get(key)
        if q is None:
            return None
        while q and now - q[0] >= self.window:
            q.popleft()
        if not q:
            del self._events[key]
            return None
        return q

    def retry_after(self, key) -> int:
        """Seconds until ``key`` may try again; 0 when it is not blocked."""
        now = self._clock()
        with self._lock:
            q = self._trim(key, now)
            if q is None or len(q) < self.max_attempts:
                return 0
            return max(1, int(self.window - (now - q[0])) + 1)

    def _bound(self, now) -> None:
        """Keep the table from growing without bound under a flood of distinct
        keys: trim expired keys, then, if still over the cap, drop the keys whose
        most recent attempt is oldest.  Without the hard cap, a table stuck above
        the cap is rescanned in full on every attempt, under the lock."""
        if len(self._events) <= self.MAX_KEYS:
            return
        for k in list(self._events):
            self._trim(k, now)
        over = len(self._events) - self.MAX_KEYS
        if over > 0:
            for k in sorted(self._events, key=lambda k: self._events[k][-1])[:over]:
                del self._events[k]

    def record(self, key) -> None:
        now = self._clock()
        with self._lock:
            self._events.setdefault(key, deque()).append(now)
            self._bound(now)

    def attempt(self, key) -> int:
        """Count one attempt and, in the same locked step, return the seconds to
        wait if that key is now over the limit (0 if not).  Checking and
        recording atomically is what stops many parallel guesses from all
        passing a check taken before any of them was recorded."""
        now = self._clock()
        with self._lock:
            q = self._trim(key, now)
            if q is not None and len(q) >= self.max_attempts:
                return max(1, int(self.window - (now - q[0])) + 1)
            self._events.setdefault(key, deque()).append(now)
            self._bound(now)
            return 0

    def reset(self, key) -> None:
        with self._lock:
            self._events.pop(key, None)


class TokenBucket:
    """Token bucket per key (airtime protection on transmit routes)."""

    def __init__(self, capacity: float, per_seconds: float, clock=time.monotonic):
        self.capacity = float(capacity)
        self.rate = float(capacity) / float(per_seconds)
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: 'dict[str, tuple[float, float]]' = {}

    def take(self, key, cost: float = 1.0) -> int:
        """Consume ``cost`` tokens (one unless told).  Returns 0 on success,
        else seconds to wait."""
        now = self._clock()
        with self._lock:
            if len(self._buckets) > 10000:
                self._buckets.clear()
            tokens, stamp = self._buckets.get(key, (self.capacity, now))
            tokens = min(self.capacity, tokens + (now - stamp) * self.rate)
            if tokens >= cost:
                self._buckets[key] = (tokens - cost, now)
                return 0
            self._buckets[key] = (tokens, now)
            return max(1, int((cost - tokens) / self.rate) + 1)


# ── Password hashing ──────────────────────────────────────────────
#
# ``[Security] auth_password_hash`` holds:  scrypt$<n>$<r>$<p>$<salt>$<hash>
# with salt and hash url-safe base64.  Create one with
# ``meshconsole hash-password``.

_SCRYPT_N, _SCRYPT_R, _SCRYPT_P, _SCRYPT_LEN = 2 ** 14, 8, 1, 32


def hash_password(password: str) -> str:
    """Return a salted scrypt hash string for ``auth_password_hash``."""
    salt = secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode('utf-8'), salt=salt,
                            n=_SCRYPT_N, r=_SCRYPT_R, p=_SCRYPT_P, dklen=_SCRYPT_LEN)
    return 'scrypt${}${}${}${}${}'.format(
        _SCRYPT_N, _SCRYPT_R, _SCRYPT_P,
        base64.urlsafe_b64encode(salt).decode('ascii'),
        base64.urlsafe_b64encode(digest).decode('ascii'))


def verify_password_hash(password: str, stored: str) -> bool:
    """Check ``password`` against a string produced by :func:`hash_password`."""
    try:
        scheme, n, r, p, salt_b64, hash_b64 = stored.strip().split('$')
        if scheme != 'scrypt':
            return False
        n, r, p = int(n), int(r), int(p)
        if not (2 <= n <= 2 ** 20 and 1 <= r <= 32 and 1 <= p <= 16):
            return False
        salt = base64.urlsafe_b64decode(salt_b64.encode('ascii'))
        expected = base64.urlsafe_b64decode(hash_b64.encode('ascii'))
        digest = hashlib.scrypt(password.encode('utf-8'), salt=salt,
                                n=n, r=r, p=p, dklen=len(expected),
                                maxmem=256 * 1024 * 1024)
        return hmac.compare_digest(digest, expected)
    except Exception:
        return False


def check_password(password: str, hashed: str) -> bool:
    """Backward-compatible name for :func:`verify_password_hash`."""
    return verify_password_hash(password, hashed)


def is_valid_password_hash(stored: str) -> bool:
    parts = (stored or '').strip().split('$')
    return len(parts) == 6 and parts[0] == 'scrypt'


def _data_dir(orchestrator):
    """Directory of the database file, where private state files live; or None."""
    db_file = getattr(getattr(orchestrator, 'db_handler', None), 'db_file', None)
    if isinstance(db_file, str) and db_file and db_file != ':memory:' and not db_file.startswith('file:'):
        return os.path.dirname(os.path.abspath(db_file))
    return None


def stored_password_path(db_file):
    """Where the browser-set operator password hash lives for a database file."""
    if not isinstance(db_file, str) or not db_file or db_file == ':memory:' or db_file.startswith('file:'):
        return None
    return os.path.join(os.path.dirname(os.path.abspath(db_file)), AUTH_FILENAME)


def read_stored_password_hash(path) -> str:
    """The stored scrypt hash, or '' when there is none (or it is unusable)."""
    if not path:
        return ''
    try:
        with open(path, 'r', encoding='ascii') as f:
            value = f.read().strip()
    except FileNotFoundError:
        return ''
    except (OSError, UnicodeError) as e:
        logger.warning(f"Cannot read the stored operator password {path}: {e}")
        return ''
    if not is_valid_password_hash(value):
        logger.error(f"{path} does not hold a valid password hash; ignoring it.")
        return ''
    return value


def write_stored_password_hash(path, hashed: str) -> None:
    """Atomically write the hash to a 0600 file.  Raises OSError on failure."""
    tmp = f"{path}.{os.getpid()}.{secrets.token_hex(4)}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, 'w', encoding='ascii') as f:
            f.write(hashed + '\n')
            f.flush()
            os.fsync(f.fileno())
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _load_secret_key(config, orchestrator) -> str:
    """Session-signing key that survives restarts.

    Order: ``MESHCONSOLE_SECRET_KEY`` env, ``[Security] secret_key``, then a
    0600 file next to the database (created on first use).  Falls back to a
    per-process random key if nothing can be persisted.
    """
    key = os.getenv(ENV_SECRET_KEY, '').strip() or config.get('Security', 'secret_key', fallback='').strip()
    if key:
        return key

    db_file = getattr(getattr(orchestrator, 'db_handler', None), 'db_file', None)
    if isinstance(db_file, str) and db_file and db_file != ':memory:' and not db_file.startswith('file:'):
        path = os.path.join(os.path.dirname(os.path.abspath(db_file)), SECRET_KEY_FILENAME)
        try:
            with open(path, 'r', encoding='ascii') as f:
                key = f.read().strip()
            if len(key) >= 32:
                return key
        except FileNotFoundError:
            pass
        except OSError as e:
            logger.warning(f"Cannot read session key file {path}: {e}")
        key = secrets.token_hex(32)
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, 'w', encoding='ascii') as f:
                f.write(key + '\n')
            try:
                os.chmod(path, 0o600)
            except OSError:
                pass
            return key
        except OSError as e:
            logger.warning(
                f"Cannot persist the session key to {path} ({e}); "
                f"logins will not survive a restart. Set [Security] secret_key or {ENV_SECRET_KEY}.")
            return key
    return secrets.token_hex(32)


class _SessionInterface(SecureCookieSessionInterface):
    """Marks the session cookie Secure whenever the request arrived over
    HTTPS (directly, or via a trusted proxy)."""

    def get_cookie_secure(self, app):
        try:
            return bool(request.is_secure)
        except RuntimeError:
            return False


def _is_loopback(addr: str) -> bool:
    try:
        return ipaddress.ip_address(addr).is_loopback
    except ValueError:
        return False


def _csv_safe(value):
    """Neutralise spreadsheet formula injection in exported text cells."""
    if isinstance(value, str) and value[:1] in ('=', '+', '-', '@', '\t', '\r'):
        return "'" + value
    return value


def _generate_brand_icon(size: int) -> bytes:
    """Render the app icon as a PNG of the given square size, so the package
    ships no image files.

    It is the MeshConsole mark (four linked nodes and two radio waves, the
    same drawing as the ``brand-mark`` symbol in index.html) in the accent
    amber on the app's dark background.  Drawn with the standard library:
    every shape is a distance function, which gives smooth edges without an
    imaging dependency.  The mark stays inside the central 80% of the square,
    the area launchers keep when they mask an icon into a circle.
    """
    import math
    import struct
    import zlib

    bg = (11, 14, 19)           # --bg
    amber = (242, 179, 61)      # --accent

    # The mark in the template's 32-unit drawing space.
    nodes = [(5.0, 16.0, 3.4), (13.5, 7.5, 2.5), (22.0, 16.0, 3.4), (13.5, 24.5, 2.5)]
    links = [(5.0, 16.0, 13.5, 7.5), (13.5, 7.5, 22.0, 16.0),
             (22.0, 16.0, 13.5, 24.5), (13.5, 24.5, 5.0, 16.0)]
    waves = [(22.0, 16.0, 5.8, 0.85), (22.0, 16.0, 8.6, 0.5)]   # centre, radius, opacity
    half_angle = math.radians(38)
    scale = size * 0.58 / 29.75                # the mark is 29.75 units wide
    ox = size / 2 - 16.475 * scale             # (16.475, 16): the middle of the mark
    oy = size / 2 - 16.0 * scale

    px = bytearray(bytes(bg) * (size * size))

    def paint(x0, y0, x1, y1, distance, opacity):
        """Blend amber into the box x0..x1, y0..y1 where distance(x, y) <= 0."""
        for y in range(max(0, int(y0)), min(size, int(y1) + 2)):
            for x in range(max(0, int(x0)), min(size, int(x1) + 2)):
                cover = 0.5 - distance(x + 0.5, y + 0.5)
                if cover <= 0:
                    continue
                a = min(1.0, cover) * opacity
                k = (y * size + x) * 3
                for c in range(3):
                    px[k + c] = int(px[k + c] + (amber[c] - px[k + c]) * a + 0.5)

    def capsule(ax, ay, bx, by, half):
        dx, dy = bx - ax, by - ay
        length2 = dx * dx + dy * dy or 1.0

        def distance(x, y):
            t = max(0.0, min(1.0, ((x - ax) * dx + (y - ay) * dy) / length2))
            return math.hypot(x - ax - t * dx, y - ay - t * dy) - half
        return distance

    stroke = 1.5 * scale / 2
    for ax, ay, bx, by in links:
        ax, ay, bx, by = ox + ax * scale, oy + ay * scale, ox + bx * scale, oy + by * scale
        paint(min(ax, bx) - stroke - 1, min(ay, by) - stroke - 1, max(ax, bx) + stroke + 1,
              max(ay, by) + stroke + 1, capsule(ax, ay, bx, by, stroke), 0.5)

    for cx, cy, radius, opacity in waves:
        cx, cy, radius = ox + cx * scale, oy + cy * scale, radius * scale
        ex, ey = radius * math.cos(half_angle), radius * math.sin(half_angle)

        def distance(x, y, cx=cx, cy=cy, radius=radius, ex=ex, ey=ey):
            dx, dy = x - cx, abs(y - cy)
            if dx > 0 and math.atan2(dy, dx) <= half_angle:
                return abs(math.hypot(dx, dy) - radius) - stroke
            return math.hypot(dx - ex, dy - ey) - stroke           # rounded ends
        paint(cx + ex - stroke - 1, cy - ey - stroke - 1, cx + radius + stroke + 1,
              cy + ey + stroke + 1, distance, opacity)

    for cx, cy, radius in nodes:
        cx, cy, radius = ox + cx * scale, oy + cy * scale, radius * scale
        paint(cx - radius - 1, cy - radius - 1, cx + radius + 1, cy + radius + 1,
              lambda x, y, cx=cx, cy=cy, radius=radius: math.hypot(x - cx, y - cy) - radius, 1.0)

    rows = bytearray()
    line = size * 3
    for y in range(size):
        rows.append(0)                          # PNG filter byte (None)
        rows += px[y * line:(y + 1) * line]

    def _chunk(tag: bytes, data: bytes) -> bytes:
        return (struct.pack('>I', len(data)) + tag + data
                + struct.pack('>I', zlib.crc32(tag + data) & 0xFFFFFFFF))

    sig = b'\x89PNG\r\n\x1a\n'
    ihdr = struct.pack('>IIBBBBB', size, size, 8, 2, 0, 0, 0)  # 8-bit RGB
    idat = zlib.compress(bytes(rows), 6)
    return sig + _chunk(b'IHDR', ihdr) + _chunk(b'IDAT', idat) + _chunk(b'IEND', b'')


# ── App factory ───────────────────────────────────────────────────

_FORWARDING_HEADERS = ('HTTP_X_FORWARDED_FOR', 'HTTP_X_FORWARDED_PROTO', 'HTTP_X_FORWARDED_HOST',
                       'HTTP_X_FORWARDED_PORT', 'HTTP_X_FORWARDED_PREFIX', 'HTTP_FORWARDED',
                       'HTTP_X_REAL_IP')


def _parse_networks(text: str) -> list:
    """Addresses or CIDR ranges from a comma- or space-separated setting."""
    networks = []
    for item in text.replace(',', ' ').split():
        try:
            networks.append(ipaddress.ip_network(item, strict=False))
        except ValueError:
            logger.warning(f"[Web] trusted_proxy_ips: ignoring {item!r}, not an address or range")
    return networks


class _ProxyGate:
    """Believe forwarding headers only when they come from a known proxy.

    Requests from any other peer have those headers removed, so a client that
    connects directly cannot pretend to be someone else.
    """

    def __init__(self, direct, proxied, networks):
        self.direct = direct
        self.proxied = proxied
        self.networks = networks

    def __call__(self, environ, start_response):
        try:
            peer = ipaddress.ip_address((environ.get('REMOTE_ADDR') or '').split('%')[0])
            if peer.version == 6 and peer.ipv4_mapped:
                peer = peer.ipv4_mapped
            trusted = any(peer in network for network in self.networks)
        except ValueError:
            trusted = False
        if trusted:
            return self.proxied(environ, start_response)
        for header in _FORWARDING_HEADERS:
            environ.pop(header, None)
        return self.direct(environ, start_response)


def create_app(orchestrator):
    """Create and configure the Flask application.

    Args:
        orchestrator: The MeshConsole orchestrator instance that provides
                      access to backends, database, node resolution, etc.

    Returns:
        A configured Flask app ready to run.
    """
    from meshconsole import __version__

    try:
        package_dir = str(importlib.resources.files('meshconsole'))
    except (TypeError, AttributeError):
        package_dir = os.path.dirname(os.path.abspath(__file__))
    template_dir = os.path.join(package_dir, 'templates')
    static_dir = os.path.join(package_dir, 'static')

    app = Flask(__name__, template_folder=template_dir,
                static_folder=static_dir, static_url_path='/static')
    assets = AssetVersion(lambda: app.static_folder, __version__)

    config = orchestrator.config
    db = orchestrator.db_handler

    def cfg(section, key, fallback=''):
        try:
            return (config.get(section, key, fallback=fallback) or '').strip()
        except Exception:
            return fallback

    def cfg_int(section, key, fallback):
        try:
            return int(cfg(section, key, str(fallback)) or fallback)
        except ValueError:
            return fallback

    def cfg_bool(section, key, fallback):
        value = cfg(section, key, '').lower()
        if value in ('1', 'true', 'yes', 'on'):
            return True
        if value in ('0', 'false', 'no', 'off'):
            return False
        return fallback

    # ── Reverse proxy awareness ───────────────────────────────
    trusted_proxies = max(0, cfg_int('Web', 'trusted_proxies', 0))
    if trusted_proxies:
        from werkzeug.middleware.proxy_fix import ProxyFix
        direct = app.wsgi_app
        proxied = ProxyFix(direct, x_for=trusted_proxies,
                           x_proto=trusted_proxies, x_host=trusted_proxies)
        proxy_networks = _parse_networks(cfg('Web', 'trusted_proxy_ips', ''))
        if proxy_networks:
            # The server is reachable both through the proxy and directly:
            # only the proxy's word about who the client is can be believed.
            app.wsgi_app = _ProxyGate(direct, proxied, proxy_networks)
        else:
            app.wsgi_app = proxied

    # ── Sessions ──────────────────────────────────────────────
    auth_timeout = max(1, cfg_int('Security', 'auth_timeout', 60))
    app.secret_key = _load_secret_key(config, orchestrator)
    app.session_interface = _SessionInterface()
    def _channel_book():
        """Names we try to recognise in overheard group traffic: the built-in
        public list plus any the operator lists in ``[Channels] recognise``,
        less any under ``[Channels] exclude``.  The names learned from chat on
        earlier runs come back too, unless learning is turned off."""
        raw_names = cfg('Channels', 'recognise', '').replace('\n', ',')
        extra = [n.strip() for n in raw_names.split(',') if n.strip()]
        raw_excl = cfg('Channels', 'exclude', '').replace('\n', ',')
        exclude = [n.strip() for n in raw_excl.split(',') if n.strip()]
        remembered = db.load_channel_names(MAX_LEARNED) if learn_names else []
        return ChannelBook(extra=extra, exclude=exclude, remembered=remembered)

    learn_names = cfg_bool('Channels', 'learn', True)
    channel_book = _channel_book()
    learn_state = {'at': None}
    remember_state = {'at': time.monotonic()}

    def remember_channel_names(new=0):
        """Store the names learned from chat, so a restart does not forget them.

        A new name is stored at once.  Names only mentioned again are stored
        now and then: that keeps the ones still being talked about ahead of
        the ones that are not, for when the list is full."""
        now = time.monotonic()
        if not new and now - remember_state['at'] < REMEMBER_EVERY_SECONDS:
            return
        remember_state['at'] = now
        names = channel_book.take_mentioned()
        if names:
            db.remember_channel_names(names, keep=MAX_LEARNED)

    def learn_channel_names():
        """Pick up the channel names people mention in channel chat.

        Somebody saying "we're on #our-net" in open chat is how anyone finds a
        channel, so those names are tried against what the radios overhear.
        Only channel chat is read -- never direct messages.  A name on its own
        shows nothing: a channel is listed once its traffic is actually heard.
        Read from stored messages, so every worker arrives at the same names."""
        if not learn_names:
            return
        now = time.monotonic()
        if learn_state['at'] is not None and now - learn_state['at'] < LEARN_EVERY_SECONDS:
            return
        learn_state['at'] = now
        try:
            new = 0
            # Oldest first, so the names said most recently are the last to go.
            for text in reversed(db.fetch_channel_mentions(days=LEARN_FROM_DAYS)):
                new += channel_book.learn(text)
            remember_channel_names(new)
        except Exception as e:
            logger.debug(f"Could not read channel names from chat: {e}")

    def learn_from_arrival(packet):
        """Read channel chat for channel names as it comes in, so a name is
        picked up whether or not anybody has Chat open.  Channel chat only:
        a channel message of our own, or one read off the air."""
        text = None
        if packet.get('port_name') == 'GRP_TXT':
            raw = packet.get('raw_packet')
            if isinstance(raw, dict):
                dec = decode_group(raw.get('pkt_payload'), channel_book, text_only=True)
                text = dec['text'] if dec else None
        elif str(packet.get('to_id') or '').startswith('channel:'):
            text = packet.get('message')
        if text and '#' in text:
            remember_channel_names(channel_book.learn(text))

    if learn_names and isinstance(getattr(orchestrator, 'packet_listeners', None), list):
        orchestrator.packet_listeners.append(learn_from_arrival)

    # ── Channel directory ─────────────────────────────────────
    # Names pulled from a directory URL the operator trusts and tried against
    # overheard traffic, in addition to the built-in list and names learned from
    # chat.  Read-only and additive: a name only makes a channel readable, its
    # own traffic still has to confirm it, and excluded names stay out.
    directory_urls = [u.strip() for u in cfg('Channels', 'directory_url', '').replace('\n', ',').split(',') if u.strip()]
    directory_interval = directory_refresh_seconds(
        cfg_int('Channels', 'directory_refresh_minutes', 0),
        cfg_int('Channels', 'directory_refresh_hours', 0))

    def refresh_channel_directory():
        total = 0
        for url in directory_urls:
            try:
                names = fetch_directory_names(url)
            except Exception as e:
                logger.info(f"Channel directory {url}: could not read ({e})")
                continue
            # Replace this feed's previous names rather than pile new ones on
            # top: a feed that rotates names must not grow the book for ever.
            added = channel_book.set_directory(url, names)
            total += max(0, added)
            logger.info(f"Channel directory {url}: {len(names)} names, {added} new")
        return total

    if directory_urls:
        def _channel_directory_loop():
            while True:
                try:
                    refresh_channel_directory()
                except Exception as e:
                    logger.info(f"Channel directory refresh failed: {e}")
                time.sleep(directory_interval)
        threading.Thread(target=_channel_directory_loop, name='channel-directory', daemon=True).start()

    app.config.update(
        SESSION_COOKIE_NAME='meshconsole_session',
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE='Lax',
        PERMANENT_SESSION_LIFETIME=timedelta(minutes=auth_timeout),
        MAX_CONTENT_LENGTH=64 * 1024,
        JSON_SORT_KEYS=False,
    )

    # ── Access model ──────────────────────────────────────────
    #
    # Where the operator password comes from, in order:
    #   1. [Security] auth_password_hash / a real auth_password in the config
    #   2. the hash stored by first-run setup in the browser (AUTH_FILENAME)
    #   3. nothing: read-only, transmit disabled (unless explicitly opened up)
    password_plain = cfg('Security', 'auth_password')
    config_hash = cfg('Security', 'auth_password_hash')
    default_password = password_plain.lower() in DEFAULT_PASSWORDS
    if default_password:
        password_plain = ''
    if config_hash and not is_valid_password_hash(config_hash):
        logger.error("[Security] auth_password_hash is not a valid scrypt hash "
                     "(create one with 'meshconsole hash-password'); ignoring it.")
        config_hash = ''
    config_password = bool(password_plain or config_hash)
    data_dir = _data_dir(orchestrator)
    auth_file = os.path.join(data_dir, AUTH_FILENAME) if data_dir else None
    first_run_setup = cfg_bool('Security', 'first_run_setup', False)
    allow_open_send = cfg_bool('Security', 'allow_unauthenticated_send', False)
    public_read = cfg_bool('Security', 'public_read', True)

    class _Access:
        """The live password state; first-run setup changes it without a restart."""
        lock = threading.Lock()
        plain = password_plain
        hash = config_hash
        stored = False          # True when the active password is the browser-set one

        @property
        def configured(self):
            return bool(self.plain or self.hash)

        @property
        def open(self):
            # No password, and the operator explicitly accepted that: everyone is trusted.
            return (not self.configured) and allow_open_send

        @property
        def transmit_enabled(self):
            return self.configured or self.open

        def stamp(self):
            """Changes whenever the password does, so older sessions stop working."""
            material = (self.hash or self.plain or '').encode('utf-8')
            key = app.secret_key if isinstance(app.secret_key, bytes) else str(app.secret_key).encode('utf-8')
            return hmac.new(key, material, hashlib.sha256).hexdigest()[:24]

    access = _Access()
    if not config_password:
        stored_hash = read_stored_password_hash(auth_file)
        if stored_hash:
            access.hash, access.stored = stored_hash, True

    if access.open:
        logger.warning(
            "SECURITY: no password is set and allow_unauthenticated_send = true — "
            "ANYONE who can reach this web UI can transmit on your radios and read direct messages.")
    elif not access.configured:
        logger.warning(
            "SECURITY: %s. Sending messages, traceroutes, channel changes, exports and "
            "direct-message views are DISABLED until %s.",
            "auth_password is still the default" if default_password else "no auth_password is configured",
            "an operator password is chosen in the browser (first-run setup is enabled)"
            if first_run_setup and auth_file else
            "[Security] auth_password (or auth_password_hash) is set to a real password")
    if first_run_setup and not access.configured:
        logger.warning(
            "First-run setup is enabled: the first browser on the local network to open "
            "MeshConsole chooses the operator password. Do not expose this server to the "
            "internet in this state.")

    login_limiter = AttemptLimiter(max_attempts=5, window_seconds=300)
    transmit_bucket = TokenBucket(capacity=max(1, cfg_int('Security', 'transmit_per_minute', 10)),
                                  per_seconds=60)

    def client_ip() -> str:
        return request.remote_addr or 'unknown'

    def client_is_local() -> bool:
        """Is this request from the machine itself or its local network?

        With no trusted proxy configured, a request that carries forwarding
        headers came through a proxy we know nothing about; its real origin is
        unknown, so it is not treated as local.
        """
        if not trusted_proxies and (request.headers.get('X-Forwarded-For')
                                    or request.headers.get('Forwarded')
                                    or request.headers.get('X-Real-IP')):
            return False
        return is_local_address(request.remote_addr)

    def setup_available() -> bool:
        return bool(first_run_setup and auth_file and not access.configured and client_is_local())

    def start_session():
        session.clear()
        session.permanent = True
        session['authenticated'] = True
        session['auth_at'] = time.time()
        session['pw'] = access.stamp()
        session['sid'] = secrets.token_hex(8)

    def is_authenticated() -> bool:
        if access.open:
            return True
        if not access.configured or not session.get('authenticated'):
            return False
        if not hmac.compare_digest(str(session.get('pw', '')), access.stamp()):
            session.clear()          # the password changed since this session began
            return False
        try:
            started = float(session.get('auth_at', 0))
        except (TypeError, ValueError):
            started = 0.0
        if time.time() - started > auth_timeout * 60:
            session.clear()
            return False
        return True

    def _auth_refusal():
        if not access.configured:
            how = ('Choose an operator password in the browser to enable it.' if setup_available() else
                   'Set [Security] auth_password in config.ini and restart MeshConsole.')
            return jsonify({
                'success': False,
                'error': f'This feature is disabled because no password has been set. {how}',
                'transmit_enabled': False,
            }), 403
        return jsonify({'success': False, 'error': 'Authentication required', 'auth_required': True}), 401

    def require_auth(f):
        @wraps(f)
        def decorated(*args, **kwargs):
            if not is_authenticated():
                return _auth_refusal()
            return f(*args, **kwargs)
        return decorated

    def transmits(f):
        """Auth plus an airtime rate limit, for routes that key the radio."""
        @wraps(f)
        def decorated(*args, **kwargs):
            if not is_authenticated():
                return _auth_refusal()
            wait = transmit_bucket.take(client_ip())
            if wait:
                resp = jsonify({'success': False,
                                'error': f'Too many transmissions — try again in {wait}s',
                                'retry_after': wait})
                resp.status_code = 429
                resp.headers['Retry-After'] = str(wait)
                return resp
            return f(*args, **kwargs)
        return decorated

    # ── CORS ──────────────────────────────────────────────────
    if cfg_bool('Security', 'cors_enabled', False):
        origins = [o.strip() for o in cfg('Security', 'cors_origins',
                                          'http://localhost,http://127.0.0.1').split(',') if o.strip()]
        try:
            from flask_cors import CORS
            CORS(app, origins=origins, supports_credentials=True,
                 allow_headers=['Content-Type', CSRF_HEADER])
        except ImportError:
            logger.error("cors_enabled = true but Flask-CORS is not installed")

    cache = ResponseCache(max_entries=96)
    # Names of nodes that give their key in a request (see _caller_names).
    caller_names = ResponseCache(max_entries=1024)

    def messages_generation():
        """Part of every chat cache key: changes when a message is stored, so a
        cached answer can never hide a message that has just arrived."""
        return getattr(db, 'messages_generation', 0)

    def group_generation():
        """The same for channel chat that is read from group packets."""
        return getattr(db, 'group_generation', 0)

    # A node neither heard nor seen relaying for this many days is left out
    # of the site: the lists it draws (Nodes, the Topology map, search, the
    # counts) and the names given to the hops of a route (0 keeps every node).
    # Nothing is removed from the database, and /nodes goes on returning every
    # node, because names and senders are matched against all of them; the
    # page is told the period and leaves the others out.
    hide_nodes_after_days = node_list_days(cfg('Web', 'hide_nodes_after_days', ''))

    # Names the repeaters on a MeshCore path (see path_solver), and knows
    # which of them have been seen passing packets on lately.
    path_solver = (getattr(orchestrator, 'path_solver', None)
                   or PathSolver(db, keep_days=hide_nodes_after_days))
    # Counts the packets each trunk between repeaters carries (see backbone).
    backbone = getattr(orchestrator, 'backbone', None) or Backbone(path_solver)
    # The region names this station knows (see regions).
    region_book = getattr(orchestrator, 'regions', None)
    if not isinstance(region_book, RegionBook):
        region_book = RegionBook()

    def region_generation():
        """Changes when a region name is learned or dropped."""
        value = getattr(orchestrator, 'region_generation', 0)
        return value if isinstance(value, int) else 0

    def _mark_region(target, raw):
        """Say on a packet or message that it was sent to one region, and
        which, when its name is one this station knows."""
        told = region_book.describe(raw)
        if told:
            target['scoped'] = True
            if told['region']:
                target['region'] = told['region']

    def _hop_count(raw, backend):
        """How many times a packet was passed on before it was heard, or None."""
        if not isinstance(raw, dict):
            return None
        whole = lambda v: isinstance(v, int) and not isinstance(v, bool)   # noqa: E731
        if backend == 'meshcore':
            hops = raw.get('path_len')
            return hops if whole(hops) and 0 <= hops < MAX_PATH_BYTES else None
        start, limit = raw.get('hopStart'), raw.get('hopLimit')
        return start - limit if whole(start) and whole(limit) and start >= limit else None

    def _configured_point():
        """The position given under ``[Station]`` in the configuration, or None."""
        try:
            lat, lon = float(cfg('Station', 'latitude')), float(cfg('Station', 'longitude'))
        except ValueError:
            return None
        if not (abs(lat) <= 90 and abs(lon) <= 180) or (abs(lat) < 1e-6 and abs(lon) < 1e-6):
            return None
        return lat, lon

    station_at = _configured_point()

    def _station_point():
        """Where this station is, ``{lat, lon, name}``, or None: the position
        given in the configuration, or else the one its MeshCore radio gives."""
        name = node_id = ''
        for b in getattr(orchestrator, 'backends', []):
            local = getattr(b, 'local_node_id', None) or ''
            if not str(local).startswith('mc:'):
                continue
            try:
                own = b.get_nodes().get(local)
            except Exception:
                own = None
            if not node_id:
                node_id, name = local, getattr(own, 'display_name', '') or ''
            if station_at:
                continue
            lat, lon = getattr(own, 'latitude', None), getattr(own, 'longitude', None)
            if not (lat and lon):
                lat, lon = path_solver.position(local[3:]) or (None, None)
            if lat and lon:
                return {'lat': float(lat), 'lon': float(lon), 'id': local,
                        'name': getattr(own, 'display_name', '') or ''}
        if station_at:
            return {'lat': station_at[0], 'lon': station_at[1], 'id': node_id, 'name': name}
        return None

    def same_packet(payload, seen):
        """Whether this very group packet has been counted already.

        A message is often heard more than once -- by a second radio, or again
        as a repeater passes it on.  The bytes are then identical; somebody
        saying the same thing twice sends a new packet with a new time in it."""
        key = payload.lower() if isinstance(payload, str) else bytes(payload or b'').hex()
        if key in seen:
            return True
        seen.add(key)
        return False

    def own_channel_keys():
        """Keys of the channels the station's radios are on."""
        keys = set()
        for b in orchestrator.backends:
            held = getattr(b, 'channel_keys', None)
            if callable(held):
                try:
                    keys |= set(held())
                except Exception:
                    pass
        return keys

    # ── Request helpers ───────────────────────────────────────

    def int_arg(name, default, lo, hi):
        """Integer query parameter clamped to ``lo..hi``; 400 on garbage."""
        raw = request.args.get(name)
        if raw is None or raw == '':
            return default
        try:
            value = int(raw)
        except (TypeError, ValueError):
            raise BadRequest(f"'{name}' must be a whole number")
        return max(lo, min(hi, value))

    def str_arg(name, max_len=MAX_ID_LENGTH):
        value = (request.args.get(name) or '').strip()
        if len(value) > max_len:
            raise BadRequest(f"'{name}' is too long")
        return value

    def backend_arg(name='backend'):
        value = str_arg(name, 32).lower()
        if value and value not in _VALID_BACKENDS:
            raise BadRequest(f"'{name}' must be one of: {', '.join(_VALID_BACKENDS)}")
        return value or None

    def json_body() -> dict:
        try:
            data = request.get_json(silent=True)
        except RecursionError:           # brackets nested past any use
            data = None
        if not isinstance(data, dict):
            raise BadRequest('Request body must be a JSON object')
        return data

    def body_str(data, key, *, required=True, max_len=MAX_ID_LENGTH):
        value = data.get(key)
        if value is None or value == '':
            if required:
                raise BadRequest(f"Missing '{key}'")
            return None
        if not isinstance(value, str):
            raise BadRequest(f"'{key}' must be text")
        value = value.strip()
        if not value and required:
            raise BadRequest(f"Missing '{key}'")
        if len(value) > max_len:
            raise BadRequest(f"'{key}' is too long")
        return value or None

    def body_int(data, key, lo, hi, *, default=None):
        value = data.get(key, default)
        if isinstance(value, bool) or value is None:
            raise BadRequest(f"Missing or invalid '{key}'")
        try:
            value = int(value)
        except (TypeError, ValueError):
            raise BadRequest(f"'{key}' must be a whole number")
        if not lo <= value <= hi:
            raise BadRequest(f"'{key}' must be between {lo} and {hi}")
        return value

    def body_message(data, backend_name, key='message'):
        message = data.get(key)
        if not isinstance(message, str) or not message.strip():
            raise BadRequest('Message is empty')
        limit = MAX_MESSAGE_BYTES.get(backend_name, min(MAX_MESSAGE_BYTES.values()))
        size = len(message.encode('utf-8'))
        if size > limit:
            raise BadRequest(f'Message is too long ({size} bytes; the limit is {limit})')
        return message

    def dumps(obj) -> str:
        return json.dumps(obj, default=orchestrator._json_serializer)

    def json_response(payload: str, status=200):
        return Response(payload, status=status, mimetype='application/json')

    def server_error(what, exc, status=500, **extra):
        """Log the real error under a short id; tell the client only the id."""
        error_id = uuid.uuid4().hex[:8]
        logger.error(f"{what} failed [{error_id}]: {exc}", exc_info=not isinstance(exc, (ConnectionError, TimeoutError)))
        body = {'success': False, 'error': f'{what} failed (ref {error_id})', 'error_id': error_id}
        body.update(extra)
        return jsonify(body), status

    def transmit_error(what, exc):
        """Map a failed send to an honest status code."""
        if isinstance(exc, UnknownDeviceError):
            return jsonify({'success': False, 'error': 'No such device'}), 404
        if isinstance(exc, TracerouteBusyError):
            resp = jsonify({'success': False, 'error': 'Another traceroute is already running', 'busy': True})
            resp.status_code = 409
            resp.headers['Retry-After'] = '10'
            return resp
        if isinstance(exc, RecipientUnknownError):
            # An expected outcome, not a fault: say what would fix it.
            logger.info(f"{what}: {exc}")
            return jsonify({'success': False, 'unknown_recipient': True, 'error': (
                "The radio can't message this node yet: it isn't in the radio's contact list. "
                "A MeshCore node becomes a contact once this radio hears it advertise.")}), 409
        if isinstance(exc, ConnectionError):
            logger.warning(f"{what}: radio unavailable: {exc}")
            return jsonify({'success': False, 'error': 'The radio is not connected right now'}), 503
        if isinstance(exc, MeshtasticToolError):
            logger.warning(f"{what} rejected: {exc}")
            return jsonify({'success': False, 'error': 'The radio could not carry out this request'}), 502
        return server_error(what, exc, status=502)

    def local_offset_minutes() -> int:
        offset = datetime.now().astimezone().utcoffset() or timedelta(0)
        return int(offset.total_seconds() // 60)

    def is_dm(packet) -> bool:
        check = getattr(orchestrator, 'is_dm_packet', None)
        try:
            return bool(check(packet)) if check else _db_is_dm_packet(packet)
        except Exception:
            return _db_is_dm_packet(packet)

    def backend_of(node_id: str) -> str:
        return 'meshcore' if str(node_id).startswith('mc:') else 'meshtastic'

    def contacts_of(backend):
        snap = getattr(backend, 'contacts_snapshot', None)
        if snap:
            return snap()
        try:
            return list(getattr(backend, '_contacts', {}).items())
        except RuntimeError:
            return []

    # ── Request / response hooks ──────────────────────────────

    @app.errorhandler(BadRequest)
    def _bad_request(e):
        return jsonify({'success': False, 'error': str(e)}), 400

    @app.errorhandler(413)
    def _too_large(e):
        return jsonify({'success': False, 'error': 'Request is too large'}), 413

    @app.before_request
    def _gatekeeper():
        if request.method not in _SAFE_METHODS:
            if request.headers.get(CSRF_HEADER) != CSRF_VALUE:
                return jsonify({
                    'success': False,
                    'error': f'Missing {CSRF_HEADER} header',
                    'csrf': True,
                }), 403
        if not public_read and request.endpoint not in _ALWAYS_OPEN and not is_authenticated():
            return _auth_refusal()
        return None

    _gzip_types = {'application/json', 'text/html', 'application/javascript', 'text/javascript',
                   'text/css', 'text/plain', 'application/manifest+json', 'image/svg+xml'}
    _gzip_memo: 'OrderedDict[str, tuple]' = OrderedDict()
    _static_gzip: 'dict[str, tuple]' = {}       # path -> (file version, gzip bytes)
    _gzip_lock = threading.Lock()

    @app.after_request
    def _finish_response(resp):
        # Security headers on everything
        resp.headers.setdefault('Content-Security-Policy', CONTENT_SECURITY_POLICY)
        resp.headers.setdefault('X-Content-Type-Options', 'nosniff')
        resp.headers.setdefault('Referrer-Policy', 'same-origin')
        resp.headers.setdefault('X-Frame-Options', 'DENY')
        resp.headers.setdefault('Permissions-Policy',
                                'camera=(), microphone=(), payment=(), usb=(), geolocation=(self)')

        # Files under the current /static/v-<token>/ never change, so the
        # browser keeps them and a return visit asks for none of them.  The
        # same goes for pinned third-party files and fonts.  Anything else
        # (the unversioned address, or a token from a previous build) is
        # revalidated on each use.
        if request.endpoint in _STATIC_ENDPOINTS and resp.status_code in (200, 304):
            view_args = request.view_args or {}
            filename = (view_args.get('filename') or '').lower()
            current = (request.endpoint == 'static_versioned'
                       and view_args.get('token') == assets.token)
            if (current or filename.startswith('vendor/')
                    or filename.endswith(('.woff2', '.woff', '.ttf', '.otf'))):
                resp.headers['Cache-Control'] = 'public, max-age=31536000, immutable'
            else:
                resp.headers['Cache-Control'] = 'no-cache'
        elif resp.mimetype == 'application/json' and 'Cache-Control' not in resp.headers:
            resp.headers['Cache-Control'] = 'no-store'

        # Compression for our own scripts and styles.  They are sent as files
        # (not buffered), so they get their own path: the compressed bytes are
        # remembered per file version and the file is only read when it changed.
        if (request.endpoint in _STATIC_ENDPOINTS and resp.status_code == 200
                and resp.mimetype in _gzip_types
                and 'Content-Encoding' not in resp.headers
                and 'gzip' in request.headers.get('Accept-Encoding', '').lower()):
            version = resp.headers.get('ETag') or resp.headers.get('Last-Modified') or ''
            key = (request.view_args or {}).get('filename') or request.path   # one copy per file
            with _gzip_lock:
                memo = _static_gzip.get(key)
            if memo and version and memo[0] == version:
                compressed = memo[1]
                closer = getattr(resp.response, 'close', None)
                if closer:
                    closer()                      # release the unread file
            else:
                resp.direct_passthrough = False
                data = resp.get_data()
                if len(data) < 1024:
                    return resp
                compressed = gzip.compress(data, compresslevel=6)
                if version:
                    with _gzip_lock:
                        _static_gzip[key] = (version, compressed)
                        while len(_static_gzip) > 256:
                            _static_gzip.pop(next(iter(_static_gzip)))
            resp.direct_passthrough = False
            resp.set_data(compressed)
            resp.headers['Content-Encoding'] = 'gzip'
            resp.headers.add('Vary', 'Accept-Encoding')
            return resp

        # Compression: the JSON feeds are large and repetitive.
        if (resp.status_code != 200
                or resp.direct_passthrough
                or resp.is_streamed               # SSE and exports must not buffer
                or 'Content-Encoding' in resp.headers
                or resp.mimetype not in _gzip_types
                or 'gzip' not in request.headers.get('Accept-Encoding', '').lower()):
            return resp
        data = resp.get_data()
        if len(data) < 1024:
            return resp
        # Cached endpoints return identical bytes many times in a row; a
        # checksum is far cheaper than compressing them again.
        key = request.full_path
        crc = zlib.crc32(data)
        with _gzip_lock:
            memo = _gzip_memo.get(key)
            if memo and memo[0] == crc and memo[1] == len(data):
                _gzip_memo.move_to_end(key)
                compressed = memo[2]
            else:
                compressed = None
        if compressed is None:
            compressed = gzip.compress(data, compresslevel=5)
            if len(key) <= 512:
                with _gzip_lock:
                    _gzip_memo[key] = (crc, len(data), compressed)
                    _gzip_memo.move_to_end(key)
                    while len(_gzip_memo) > 48:
                        _gzip_memo.popitem(last=False)
        resp.set_data(compressed)
        resp.headers['Content-Encoding'] = 'gzip'
        resp.headers.add('Vary', 'Accept-Encoding')
        return resp

    # ── Shell and PWA ─────────────────────────────────────────

    @app.route('/')
    def index():
        rendered = render_template('index.html', version=__version__,
                                   assets=f'/static/v-{assets.token}')
        return Response(rendered, mimetype='text/html', headers={
            'Cache-Control': 'no-cache, no-store, must-revalidate',
            'Pragma': 'no-cache',
            'Expires': '0',
        })

    @app.route('/static/v-<token>/<path:filename>')
    def static_versioned(token, filename):
        """The static files again, at an address that names their version
        (see AssetVersion).  The cache policy is set in _finish_response."""
        return app.send_static_file(filename)

    @app.route('/manifest.webmanifest')
    def pwa_manifest():
        resp = jsonify({
            "name": "MeshConsole",
            "short_name": "MeshConsole",
            "description": "Live monitoring and control for Meshtastic and MeshCore mesh radio networks",
            "start_url": "/",
            "scope": "/",
            "display": "standalone",
            "orientation": "any",
            "background_color": "#0b0e13",
            "theme_color": "#0b0e13",
            "icons": [
                {"src": "/static/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any maskable"},
                {"src": "/static/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any maskable"},
            ],
            "share_target": {
                "action": "/",
                "method": "GET",
                "params": {"title": "title", "text": "share", "url": "share"},
            },
        })
        resp.mimetype = 'application/manifest+json'
        resp.headers['Cache-Control'] = 'public, max-age=3600'
        return resp

    _icon_cache: dict = {}

    @app.route('/static/icon-<int:size>.png')
    def pwa_icon(size):
        """Brand icon rendered on demand, so the package ships no binaries."""
        if size not in (192, 512):
            return Response(status=404)
        png = _icon_cache.get(size)
        if png is None:
            png = _icon_cache[size] = _generate_brand_icon(size)
        return Response(png, mimetype='image/png',
                        headers={'Cache-Control': 'public, max-age=86400'})

    @app.route('/service-worker.js')
    def pwa_service_worker():
        """Serve static/sw.js with the asset version stamped in, so each
        build invalidates the previous cached shell."""
        sw_path = os.path.join(static_dir, 'sw.js')
        try:
            with open(sw_path, 'r', encoding='utf-8') as f:
                body = f.read().replace('__VERSION__', assets.token)
        except OSError:
            body = _FALLBACK_SERVICE_WORKER
        return Response(body, mimetype='application/javascript', headers={
            'Cache-Control': 'no-cache',
            'Service-Worker-Allowed': '/',
        })

    # ── Authentication ────────────────────────────────────────

    @app.route('/auth/login', methods=['POST'])
    def login():
        if not access.configured:
            can_setup = setup_available()
            return jsonify({
                'success': False,
                'error': ('No password has been set on this MeshConsole. ' + (
                    'Choose one in the browser to finish setting it up.' if can_setup else
                    'Set [Security] auth_password in config.ini and restart.')),
                'auth_configured': False,
                'setup_available': can_setup,
            }), 403

        ip = client_ip()
        limited = _too_many_attempts(ip)
        if limited:
            return limited

        password = json_body().get('password')
        if not isinstance(password, str) or not password or len(password) > 1024:
            # Already counted by _too_many_attempts above.
            return jsonify({'success': False, 'error': 'Invalid password'}), 401

        ok = password_matches(password)

        if not ok:
            logger.warning(f"Failed login from {ip}")
            return jsonify({'success': False, 'error': 'Invalid password'}), 401

        login_limiter.reset(ip)
        start_session()
        logger.info(f"Login from {ip}")
        return jsonify({'success': True, 'message': 'Authentication successful'})

    def password_matches(password: str) -> bool:
        ok = False
        if access.hash:
            ok = verify_password_hash(password, access.hash)
        if not ok and access.plain:
            ok = hmac.compare_digest(password.encode('utf-8'), access.plain.encode('utf-8'))
        return ok

    def _too_many_attempts(ip):
        # Count this attempt and check the limit together: a read-only check
        # followed by a later record lets parallel guesses all slip through.
        wait = login_limiter.attempt(ip)
        if not wait:
            return None
        resp = jsonify({'success': False,
                        'error': f'Too many failed attempts — try again in {wait}s',
                        'retry_after': wait})
        resp.status_code = 429
        resp.headers['Retry-After'] = str(wait)
        return resp

    def _new_password(data, key):
        """A new operator password from the request body, or (None, error)."""
        value = data.get(key)
        if not isinstance(value, str):
            return None, 'Choose a password'
        if len(value) < PASSWORD_MIN_LENGTH:
            return None, f'Use at least {PASSWORD_MIN_LENGTH} characters'
        if len(value) > PASSWORD_MAX_LENGTH:
            return None, f'Use at most {PASSWORD_MAX_LENGTH} characters'
        if value.strip().lower() in DEFAULT_PASSWORDS:
            return None, 'Choose a less obvious password'
        return value, None

    @app.route('/auth/setup', methods=['POST'])
    def auth_setup():
        """First-run setup: choose the operator password from the browser.

        Only when ``[Security] first_run_setup`` is on, no password exists yet
        and the caller is on the local network.
        """
        # No password is being guessed here, so a refused request is never a
        # strike against the caller's address: spamming this route must not be
        # a way to lock the operator out of /auth/login.
        ip = client_ip()
        data = json_body()
        with access.lock:
            if access.configured:
                return jsonify({'success': False,
                                'error': 'An operator password is already set'}), 409
            if not (first_run_setup and auth_file):
                return jsonify({'success': False,
                                'error': 'First-run setup is not enabled on this server'}), 403
            if not client_is_local():
                logger.warning(f"Refused first-run setup from non-local address {ip}")
                return jsonify({'success': False,
                                'error': 'First-run setup is only available from the local network'}), 403
            password, problem = _new_password(data, 'password')
            if problem:
                return jsonify({'success': False, 'error': problem}), 400
            hashed = hash_password(password)
            try:
                write_stored_password_hash(auth_file, hashed)
            except OSError as e:
                return server_error('Saving the operator password', e)
            access.hash, access.stored = hashed, True
        start_session()
        logger.warning(f"Operator password set through first-run setup from {ip}")
        return jsonify({'success': True, 'authenticated': True,
                        'message': 'Operator password set'})

    @app.route('/auth/change-password', methods=['POST'])
    def auth_change_password():
        """Replace the browser-set operator password (not one from config.ini)."""
        if access.open or not is_authenticated():
            return _auth_refusal() if not access.open else (jsonify({
                'success': False, 'error': 'No operator password is in use'}), 403)
        if not (access.stored and auth_file):
            return jsonify({
                'success': False,
                'error': 'The operator password is set in config.ini; change it there.'}), 403
        # Wrong guesses of the current password count against this signed-in
        # session, not its address: they never block anyone's /auth/login.
        ip = client_ip()
        guess_key = f"session:{session.get('sid') or ip}"
        limited = _too_many_attempts(guess_key)
        if limited:
            return limited
        data = json_body()
        current = data.get('current')
        if not isinstance(current, str) or not current or len(current) > 1024 \
                or not password_matches(current):
            # A wrong current password is the guess that counts (already recorded
            # by _too_many_attempts above).
            return jsonify({'success': False, 'error': 'The current password is not right',
                            'field': 'current'}), 401
        # The current password was right, so this was not a guess: clear the
        # limiter now, before validating the new one — fumbling the new-password
        # rules must not lock a signed-in operator out of changing it.
        login_limiter.reset(guess_key)
        password, problem = _new_password(data, 'new')
        if problem:
            return jsonify({'success': False, 'error': problem, 'field': 'new'}), 400
        hashed = hash_password(password)
        with access.lock:
            try:
                write_stored_password_hash(auth_file, hashed)
            except OSError as e:
                return server_error('Saving the operator password', e)
            access.hash, access.stored = hashed, True
        start_session()      # new stamp: this browser stays in, every other session is out
        logger.warning(f"Operator password changed from {ip}")
        return jsonify({'success': True, 'authenticated': True,
                        'message': 'Operator password changed; other sessions were signed out'})

    @app.route('/auth/logout', methods=['POST'])
    def logout():
        session.clear()
        return jsonify({'success': True, 'message': 'Logged out successfully'})

    @app.route('/auth/status')
    def auth_status():
        return jsonify({
            # False only when the operator runs with no password on purpose.
            'auth_required': not access.open,
            'authenticated': is_authenticated(),
            'auth_configured': access.configured,
            'transmit_enabled': access.transmit_enabled,
            'public_read': public_read,
            # First-run setup: no password anywhere yet, and this client is local.
            'setup_available': setup_available(),
            # The active password is the browser-set one, so it can be changed here.
            'password_changeable': bool(access.stored and auth_file),
        })

    # ── Health ────────────────────────────────────────────────

    # ── Feeders: radios on other computers ────────────────────
    feeder_bad_keys = AttemptLimiter(max_attempts=10, window_seconds=300)
    feeder_posts = TokenBucket(capacity=FEEDER_POSTS_PER_MINUTE, per_seconds=60)
    feeder_frames = TokenBucket(capacity=FEEDER_FRAMES_PER_MINUTE, per_seconds=60)

    def _feeder_wait(wait, what):
        resp = jsonify({'success': False, 'error': f'{what} — try again in {wait}s',
                        'retry_after': wait})
        resp.status_code = 429
        resp.headers['Retry-After'] = str(wait)
        return resp

    @app.route('/api/feeder', methods=['POST'])
    def api_feeder():
        """What a radio on another computer has heard (``meshconsole feeder``).

        ``Authorization: Bearer <that feeder's key>``, the header every POST
        here carries (``X-Requested-With: MeshConsole``) and a JSON body
        ``{"frames": [{"raw": hex, "snr": dB, "rssi": dBm, "age": seconds}]}``;
        no frames at all is a heartbeat.  ``"batch"``, optional, names the
        frames of this post: a post whose answer was lost is sent again under
        the same name and is not filed twice.  There is no such address
        unless the station has feeders set up.
        """
        feeders = [b for b in orchestrator.backends if getattr(b, 'is_feeder', False)]
        if not feeders:
            return jsonify({'success': False, 'error': 'Not found'}), 404
        given = request.headers.get('Authorization', '')
        key = given[7:].strip() if given[:7].lower() == 'bearer ' else ''
        feeder = None
        for b in feeders:       # each is tried, found or not: the time taken tells nothing
            if b.key_matches(key) and feeder is None:
                feeder = b
        if feeder is None:
            # Only a caller without a key is ever turned away for guessing: a
            # feeder with its key is never held up by somebody else's guesses,
            # whoever it shares an address with.
            ip = client_ip()
            wait = feeder_bad_keys.retry_after(ip)
            if wait:
                return _feeder_wait(wait, 'Too many posts with a key that is not known')
            feeder_bad_keys.record(ip)
            return jsonify({'success': False, 'error': 'Feeder key not known'}), 401

        body = json_body()
        frames = body.get('frames', [])
        if not isinstance(frames, list):
            raise BadRequest("'frames' must be a list")
        if len(frames) > MAX_FRAMES_PER_POST:
            raise BadRequest(f'Too many frames in one post (the limit is {MAX_FRAMES_PER_POST})')
        batch = body.get('batch')
        if batch is not None and not (isinstance(batch, str) and 0 < len(batch) <= MAX_BATCH_NAME):
            raise BadRequest(f"'batch' is a name of at most {MAX_BATCH_NAME} characters")
        wait = feeder_posts.take(feeder.device_id)
        if not wait and frames:
            wait = feeder_frames.take(feeder.device_id, len(frames))
        if wait:
            return _feeder_wait(wait, 'This feeder is posting more than a radio can hear')
        try:
            taken = feeder.ingest(frames, batch=batch)
        except FeederNotRunning:
            # The station is still starting: the feeder keeps its frames and
            # asks again.
            resp = jsonify({'success': False, 'error': 'The station is starting — try again shortly',
                            'retry_after': 5})
            resp.status_code = 503
            resp.headers['Retry-After'] = '5'
            return resp
        except Exception as e:
            return server_error('Taking the feeder post', e)
        return jsonify({'success': True, **taken})

    @app.route('/api/health')
    def api_health():
        get_health = getattr(orchestrator, 'get_health', None)
        health = dict(get_health()) if get_health else {
            'status': 'ok' if getattr(orchestrator, 'is_connected', False) else 'degraded',
            'version': __version__,
            'uptime_seconds': 0,
            'backends': [],
            'sse_clients': 0,
            'time': {
                'utc': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ'),
                'utc_offset_minutes': local_offset_minutes(),
            },
        }
        authed = is_authenticated()
        if not public_read and not authed:
            return jsonify({'status': health.get('status'), 'version': health.get('version', __version__)})

        if not authed:
            # Error strings can name serial ports and hosts.
            health['backends'] = [{k: v for k, v in b.items() if k != 'last_error'}
                                  for b in health.get('backends', [])]

        database = {'size_bytes': 0, 'packets': 0, 'messages': 0,
                    'retention_days': 0, 'oldest_packet': None}
        db_info = getattr(db, 'db_info', None)
        if db_info:
            try:
                info = db_info()
                retention = info.get('retention') or {}
                database = {
                    'size_bytes': info.get('size_bytes', 0),
                    'packets': info.get('packets', 0),
                    'messages': info.get('messages', 0),
                    'retention_days': retention.get('max_age_days', 0) or 0,
                    'oldest_packet': info.get('oldest_packet'),
                }
            except Exception as e:
                logger.debug(f"db_info unavailable: {e}")
        health['database'] = database
        return json_response(dumps(health))

    # ── Packets ───────────────────────────────────────────────

    def _enrich_packets(packets):
        """Add map coordinates and decoded MeshCore routing to packet dicts.

        Only top-level keys are added; nested structures are shared with
        the live feed and must not be modified.
        """
        # One name lookup for all the callers on the page that give their key.
        callers = set()
        for packet in packets:
            raw = packet.get('raw_packet')
            if packet.get('backend') == 'meshcore' and isinstance(raw, dict):
                prefix = sender_prefix(raw)
                if prefix:
                    callers.add(f'mc:{prefix}')
        names = _caller_names(callers) if callers else {}

        for packet in packets:
            raw = packet.get('raw_packet')
            if not isinstance(raw, dict):
                raw = {}

            # The same for every row of one packet: see same_packet.
            same = packet_key(packet, raw)
            if same:
                packet['packet_key'] = same

            if not packet.get('latitude'):
                port = packet.get('port_name', '')
                if port in ('POSITION_APP', 'POSITION'):
                    pos = (raw.get('decoded') or {}).get('position') or {}
                    lat = pos.get('latitude', pos.get('latitudeI', 0) / 1e7 if 'latitudeI' in pos else None)
                    lon = pos.get('longitude', pos.get('longitudeI', 0) / 1e7 if 'longitudeI' in pos else None)
                    if lat and lon:
                        packet['latitude'] = lat
                        packet['longitude'] = lon
                        packet['altitude'] = pos.get('altitude', 0)
                elif port in ('NODEINFO', 'NODEINFO_APP') and packet.get('backend') == 'meshcore':
                    lat = raw.get('adv_lat') or raw.get('latitude')
                    lon = raw.get('adv_lon') or raw.get('longitude')
                    if lat and lon:
                        packet['latitude'] = lat
                        packet['longitude'] = lon

            if packet.get('backend') != 'meshcore':
                continue
            try:
                _enrich_meshcore_route(packet, raw, names)
            except Exception as e:
                logger.debug(f"Route enrichment skipped: {e}")

    def _hash_party(hash_hex, nearby):
        """Best guess at the node behind a one-byte hash, as a dict.

        ``nearby`` is the start of the packet's path: the route decoder weighs
        the candidates by who is known to neighbour those hops.
        """
        info = {'hash': hash_hex, 'name': None, 'candidates': 0, 'confidence': 0}
        hops = orchestrator.decode_route(hash_hex + nearby, 1)
        if not hops:
            return info
        hop = hops[0]
        count = hop.get('candidates') or 0
        names = hop.get('candidate_names') or []
        if count == 1:
            info.update(name=names[0] if names else hop.get('name'), candidates=1,
                        confidence=hop.get('confidence', 1.0))
        elif count > 1:
            info.update(name=hop.get('name'), candidates=count,
                        confidence=hop.get('confidence', 0.3), candidate_names=names)
        if hop.get('node_id'):
            info['node_id'] = hop['node_id']
        return info

    def _key_party(key_hex, names):
        """The node a full public key names: exact, whether or not we know it."""
        prefix = key_hex[:12]
        node_id = f'mc:{prefix}'
        name = names.get(node_id)
        if name is None:
            name = _caller_names([node_id]).get(node_id)
        return {'key': prefix, 'node_id': node_id, 'exact': True, 'candidates': 1,
                'confidence': 1.0, 'name': name if name and name != node_id and name != prefix else None}

    def _caller_names(node_ids):
        """Names for MeshCore node ids, remembered for a few minutes so a page
        of requests from the same few callers costs one lookup each."""
        found, missing = {}, []
        for node_id in node_ids:
            hit = caller_names.get(node_id, ttl=300)
            if hit is None:
                missing.append(node_id)
            else:
                found[node_id] = hit
        if missing:
            try:
                resolved = orchestrator.resolve_node_names_bulk(missing)
            except Exception:
                resolved = {}
            for node_id in missing:
                name = resolved.get(node_id) or node_id
                caller_names.set(node_id, name)
                found[node_id] = name
        return found

    def _enrich_meshcore_route(packet, raw, names=None):
        path = raw.get('path', '')
        if not isinstance(path, str):
            path = ''
        hash_size = path_hash_size(raw)
        if path and len(path) >= 4:
            packet['route_hops'] = orchestrator.decode_route(path, hash_size)
        _mark_region(packet, raw)

        # An entry of the radio's receive log that is not an advert is a
        # packet it overheard: whatever sender it was stored under (the
        # station itself, before 4.1), the station did not send it.
        if raw.get('payload_typename') and raw.get('payload_typename') != 'ADVERT' and not raw.get('adv_key'):
            packet['overheard'] = True

        # Who it is from and for: the first bytes of the payload say more
        # than the stored sender (see meshcore_rx).
        parties = rx_parties(raw)
        if not parties:
            return
        nearby = path[:hash_size * 2 * 3]            # up to three RX hops for context

        if parties.get('channel_hash'):
            packet['channel_hash'] = parties['channel_hash']
            # Name the channel and, for overheard chat, read it — when its name
            # is one we know.  Unknown channels keep just their hash (activity).
            learn_channel_names()
            is_chat = raw.get('payload_typename') == 'GRP_TXT'
            decoded = decode_group(raw.get('pkt_payload'), channel_book, text_only=is_chat)
            if decoded:
                packet['channel_name'] = decoded['channel_name']
                if is_chat and decoded['text']:
                    packet['channel_text'] = decoded['text']
                    # A radio on this channel hands the same message over
                    # read; the two are one packet.
                    same = message_key(decoded.get('timestamp'), decoded['text'])
                    if same:
                        packet['packet_key'] = same
                    who = group_sender(decoded['text'])
                    if who:
                        packet['channel_sender'] = who
            return

        target = _hash_party(parties['dest_hash'], nearby)
        packet['target_node'] = target

        sender = None
        if parties.get('src_key'):
            sender = _key_party(parties['src_key'], names or {})
        elif parties.get('src_hash'):
            sender = _hash_party(parties['src_hash'], nearby)
        if not sender:
            return
        packet['sender'] = sender
        # The plain-text form older clients read: a name when we are fairly
        # sure of one, the key prefix for a caller we cannot name.
        if sender.get('exact'):
            packet['sender_node'] = sender.get('name') or sender['key']
        elif sender.get('name') and (sender.get('candidates') == 1 or sender.get('confidence', 0) >= 0.5):
            packet['sender_node'] = sender['name']

    def _name_packets(packets):
        ids = set()
        for packet in packets:
            ids.add(packet.get('from_id', ''))
            ids.add(packet.get('to_id', ''))
        ids.discard('')
        ids.discard(None)
        if not ids:
            return
        names = orchestrator.resolve_node_names_bulk(ids)
        for packet in packets:
            packet['from_name'] = names.get(packet.get('from_id', ''), packet.get('from_id', ''))
            packet['to_name'] = names.get(packet.get('to_id', ''), packet.get('to_id', ''))

    def _own_names() -> dict:
        """``{local node id: station name}`` for the radios whose name is known."""
        ids = _local_ids()
        if not ids:
            return {}
        try:
            names = orchestrator.resolve_node_names_bulk(ids, db_fallback=False)
        except Exception:
            return {}
        return {i: n for i, n in names.items() if n and n != i}

    def _live_packets():
        """Copies of the in-memory feed, newest first."""
        snapshot = getattr(orchestrator, 'snapshot_packets', None)
        if snapshot:
            packets, _total = snapshot(newest_first=True)
        else:
            with orchestrator.latest_packets_lock:
                packets = [dict(p) for p in orchestrator.latest_packets]
            packets.reverse()
        # The feed is loaded from the database before the radios have
        # connected, so our own packets may still be labelled with a bare ID.
        own = _own_names()
        if own:
            for packet in packets:
                name = own.get(packet.get('from_id'))
                if name:
                    packet['from_name'] = name
                name = own.get(packet.get('to_id'))
                if name:
                    packet['to_name'] = name
        return packets

    # Packets that say where a node is.  Meshtastic sends positions as their
    # own packet type; a MeshCore node gives its position in its advert.
    _POSITION_PORTS = 'POSITION_APP,POSITION,NODEINFO'

    def _has_position(packet):
        lat, lon = packet.get('latitude'), packet.get('longitude')
        return (isinstance(lat, (int, float)) and isinstance(lon, (int, float))
                and not isinstance(lat, bool) and (lat != 0 or lon != 0))

    def _position_packets(want, **filters):
        """``(packets, complete)``: the newest ``want`` packets that carry a
        position, on either network, and whether that is all there are.

        An advert without coordinates is not a position, and whether it has
        any is only known once it is decoded, so a few more rows are read
        than are wanted and the read is widened if that was not enough.
        """
        fetch = min(5000, want + max(20, want // 4))
        while True:
            rows = db.fetch_packets_filtered(port_filter=_POSITION_PORTS, limit=fetch, **filters)
            kept = [p for p in rows if p.get('port_name') != 'NODEINFO' or _has_position(p)]
            complete = len(rows) < fetch            # every matching row has been read
            if len(kept) >= want or complete or fetch >= 5000:
                return kept, complete
            fetch = min(5000, fetch * 2)

    @app.route('/packets')
    def get_packets():
        max_packets = max(1, int(orchestrator.max_packets_memory))
        limit = int_arg('limit', min(max_packets, 1000), 1, 1000)
        offset = int_arg('offset', 0, 0, 100000)
        port_filter = str_arg('port_filter', 256)
        port_exclude = str_arg('port_exclude', 256)
        node_filter = str_arg('node_filter')
        backend_filter = backend_arg()
        device_filter = str_arg('device_id')
        unique_locations = request.args.get('unique_locations', '') == '1'
        # positions=1: every packet that carries a position, whichever network
        # it came from (port_filter=POSITION_APP alone is Meshtastic only).
        positions = request.args.get('positions', '') == '1' and not unique_locations
        positions_complete = True
        authed = is_authenticated()

        filtered = bool(node_filter or port_filter or port_exclude or unique_locations or positions
                        or backend_filter or device_filter)
        if positions:
            port_filter = _POSITION_PORTS
        if filtered:
            scope = dict(node_filter=node_filter or None, backend=backend_filter,
                         device_id=device_filter or None, include_dm=authed,
                         port_exclude=port_exclude or None)
            if positions:
                packets, positions_complete = _position_packets(offset + limit, **scope)
            elif unique_locations:
                seen = {}
                for packet in db.fetch_packets_filtered(port_filter=_POSITION_PORTS, limit=max_packets, **scope):
                    if _has_position(packet):
                        seen.setdefault((round(packet['latitude'], 5), round(packet['longitude'], 5)), packet)
                packets = list(seen.values())
            else:
                packets = db.fetch_packets_filtered(port_filter=port_filter or None,
                                                    limit=offset + limit, **scope)
        else:
            packets = _live_packets()

        if not authed:
            # Belt and braces: nothing private leaves on any path.
            packets = [p for p in packets if not is_dm(p)]

        total = len(packets)
        total_capped = False
        counter = getattr(db, 'count_packets_filtered', None)
        if positions:
            # An advert counts only if it carries coordinates, which is known
            # only for the ones read.  So unless everything was read, the total
            # is a floor: every Meshtastic position packet plus the adverts
            # seen so far.
            if not positions_complete:
                total_capped = True
                if counter:
                    sure_key = f"pkt-count:{node_filter}:positions-sure:{backend_filter}:{device_filter}:{int(authed)}"
                    sure = cache.get(sure_key, ttl=20)
                    if sure is None:
                        sure = counter(node_filter=node_filter or None, port_filter='POSITION_APP,POSITION',
                                       backend=backend_filter, device_id=device_filter or None,
                                       include_dm=authed, cap=100000)
                        cache.set(sure_key, sure)
                    total = max(total, sure[0] + sum(1 for p in packets if p.get('port_name') == 'NODEINFO'))
        elif filtered and not unique_locations and counter:
            # How many rows match in all, not just how many were fetched.
            count_key = (f"pkt-count:{node_filter}:{port_filter}:{port_exclude}:{backend_filter}:"
                         f"{device_filter}:{int(authed)}")
            cached_count = cache.get(count_key, ttl=20)
            if cached_count is None:
                cached_count = counter(
                    node_filter=node_filter or None, port_filter=port_filter or None,
                    backend=backend_filter, device_id=device_filter or None,
                    include_dm=authed, cap=100000, port_exclude=port_exclude or None)
                cache.set(count_key, cached_count)
            total, total_capped = max(cached_count[0], total), bool(cached_count[1])

        page = packets[offset:offset + limit]
        if filtered:
            _name_packets(page)
        _enrich_packets(page)
        try:
            payload = {'packets': page, 'total': total, 'filtered': filtered}
            if total_capped:
                payload['total_capped'] = True
            body = dumps(payload)
        except (TypeError, ValueError) as e:
            return server_error('Reading packets', e)
        return json_response(body)

    # ── Nodes ─────────────────────────────────────────────────

    # "Last heard" is read back as far as a node stays listed (see
    # hide_nodes_after_days above), and never less than a day.
    heard_hours = max(HEARD_HOURS, hide_nodes_after_days * 24 + 1)
    said_days = max(SAID_DAYS, hide_nodes_after_days)
    heard_lock = threading.Lock()
    heard_state = {'read': None, 'times': {}}

    def _recently_heard() -> dict:
        """``{node_id: newest packet timestamp}`` for senders heard lately.

        Lately is the period a node stays listed for, and never less than the
        24 hours within which the UI calls a node online or quiet: a node that
        sends telemetry or messages but seldom announces itself has been
        heard, and must not be taken for a silent one.  The first reading
        covers the whole period from the timestamp index, however large the
        packet log is (a month of a busy log is a fraction of a second);
        after that only what has arrived since is read."""
        # Without the hint SQLite walks the whole from_id index to satisfy the
        # GROUP BY (seconds on a large log); the time index reads the period.
        sql = 'SELECT from_id, MAX(timestamp) FROM packets {hint} WHERE timestamp >= ? GROUP BY from_id'

        def run(statement, params):
            reader = getattr(db, '_reader', None)
            if reader:
                with reader() as cur:
                    cur.execute(statement, params)
                    return cur.fetchall()
            with db.lock:
                db.cursor.execute(statement, params)
                return db.cursor.fetchall()

        with heard_lock:
            clock = datetime.now()
            floor = (clock - timedelta(hours=heard_hours)).isoformat()
            last = heard_state['read']
            since = max(floor, (last - timedelta(hours=HEARD_REREAD_HOURS)).isoformat()) if last else floor
            times = heard_state['times']
            try:
                try:
                    rows = run(sql.format(hint='INDEXED BY idx_packets_timestamp'), [since])
                except sqlite3.OperationalError:
                    rows = run(sql.format(hint=''), [since])
            except Exception as e:
                logger.debug(f"Last-heard lookup failed: {e}")
                return {node_id: when for node_id, when in times.items() if when >= floor}
            for node_id, when in rows:
                if node_id and when and when > times.get(node_id, ''):
                    times[node_id] = when
            for node_id in [node_id for node_id, when in times.items() if when < floor]:
                del times[node_id]
            heard_state['read'] = clock
            return dict(times)

    said_lock = threading.Lock()
    said_state = {'at': None, 'read': None, 'book': None, 'names': {}}

    def _last_said() -> dict:
        """``{sender name: when a channel message under it was last heard}``
        for as long as a node stays listed, and at least ``SAID_DAYS`` days.

        A MeshCore channel message names its sender in its text only, never by
        key.  Those delivered on the radios' own channels are stored under
        that name; those on channels the radios only listen to are read from
        the group packets kept.  The first reading covers the whole period
        (a fraction of a second on a log of months); after that only what has
        arrived since is read."""
        with said_lock:
            now = time.monotonic()
            if said_state['at'] is not None and now - said_state['at'] < SAID_EVERY_SECONDS:
                return dict(said_state['names'])
            learn_channel_names()
            clock = datetime.now()
            floor = (clock - timedelta(days=said_days)).isoformat()
            last = said_state['read']
            since = max(floor, (last - timedelta(hours=SAID_REREAD_HOURS)).isoformat()) if last else floor
            # A channel name learned since makes packets already kept readable.
            listened_since = since if said_state['book'] == len(channel_book) else floor
            names = said_state['names']
            try:
                for name, when in db.fetch_channel_speakers(since):
                    if when > names.get(name, ''):
                        names[name] = when
                for when, raw in db.fetch_group_packets(listened_since):
                    dec = decode_group(raw.get('pkt_payload'), channel_book, text_only=True)
                    who = group_sender(dec.get('text') or '') if dec else ''
                    if who and when > names.get(who, ''):
                        names[who] = when
            except Exception as e:
                logger.debug(f"Could not read who spoke on channels: {e}")
                return dict(names)
            said_state.update(at=now, read=clock, book=len(channel_book))
            return dict(names)

    @app.route('/nodes')
    def get_nodes():
        backend_filter = backend_arg()
        cache_key = f"nodes:{backend_filter or ''}"
        cached = cache.get(cache_key, ttl=15)
        if cached:
            return json_response(cached)
        try:
            rows = db.fetch_latest_per_node(('NODEINFO_APP', 'NODEINFO'), backend=backend_filter)

            nodes_by_id = {}
            for row in rows:
                try:
                    node_id = row[0]
                    raw_packet = decode_raw_packet(row[1])
                    node_backend = row[3] if len(row) > 3 and row[3] else backend_of(node_id)
                    if node_backend == 'meshcore':
                        db_name = raw_packet.get('adv_name', '') or raw_packet.get('name', '') or node_id
                        db_short = hw_model = role = ''
                    else:
                        user = (raw_packet.get('decoded') or {}).get('user') or {}
                        db_name = user.get('longName', node_id)
                        db_short = user.get('shortName', '')
                        hw_model = user.get('hwModel', '')
                        role = user.get('role', '') or ''
                    nodes_by_id[node_id] = {
                        'id': node_id,
                        'longName': db_name,
                        'shortName': db_short,
                        'hwModel': hw_model,
                        'lastSeen': row[2],
                        'backend': node_backend,
                    }
                    if role:
                        nodes_by_id[node_id]['role'] = role
                except Exception:
                    continue

            live_names = orchestrator.resolve_node_names_bulk(list(nodes_by_id.keys()), db_fallback=False)
            short_names = orchestrator.node_short_name_map
            for node_id, node in nodes_by_id.items():
                live_name = live_names.get(node_id, node_id)
                if live_name and live_name != node_id:
                    node['longName'] = live_name
                live_short = short_names.get(node_id, '')
                if live_short:
                    node['shortName'] = live_short

            # Nodes the radios know about that have not announced themselves yet
            for b in getattr(orchestrator, 'backends', []):
                if backend_filter and b.backend_type.value != backend_filter:
                    continue
                if not b.is_connected:
                    continue
                try:
                    for node_id, unified in b.get_nodes().items():
                        existing = nodes_by_id.get(node_id)
                        if existing is None:
                            nodes_by_id[node_id] = {
                                'id': node_id,
                                'longName': unified.display_name or node_id,
                                'shortName': unified.short_name or '',
                                'hwModel': '',
                                'lastSeen': unified.last_seen or '',
                                'backend': b.backend_type.value,
                                'device_id': b.device_id,
                            }
                        elif existing['longName'] in (node_id, '', None) and unified.display_name:
                            existing['longName'] = unified.display_name
                except Exception as e:
                    logger.debug(f"Error fetching nodes from {b.backend_type.value}: {e}")

            # "Last heard" means any packet, not only the last announcement: a
            # node that reports telemetry every few minutes but announces itself
            # every few hours is online, not quiet.
            for node_id, heard in _recently_heard().items():
                node = nodes_by_id.get(node_id)
                if node is not None and heard > (node.get('lastSeen') or ''):
                    node['lastSeen'] = heard

            # A repeater at work is seen passing packets on far more often
            # than its own announcements are heard, and some are never heard
            # here at all.  Being named on a path is being seen (path_solver
            # says how sure a sighting has to be), so it is not left out of
            # the lists while routes are being drawn through it.
            if backend_filter in (None, '', 'meshcore'):
                try:
                    relayed = path_solver.relayed()
                except Exception as e:
                    logger.debug(f"Relay sightings unavailable: {e}")
                    relayed = {}
                for key, when in relayed.items():
                    node = nodes_by_id.get(f'mc:{key}')
                    if node is not None and when > (node.get('lastSeen') or ''):
                        node['lastSeen'] = when

            # A MeshCore channel message names its sender but carries no key.
            # Where one node alone goes by that name, hearing the message is
            # hearing the node: most people's radios announce themselves
            # rarely, and would show as offline while they chat.  Where
            # several nodes share the name nothing says which one spoke.
            if backend_filter in (None, '', 'meshcore'):
                said = _last_said()
                bearers = {}
                for node in nodes_by_id.values() if said else ():
                    if node.get('backend') == 'meshcore' and node.get('longName'):
                        bearers.setdefault(str(node['longName']).lower(), []).append(node)
                for group in bearers.values():
                    if len(group) != 1:
                        continue
                    when = said.get(group[0]['longName'])
                    if when and when > (group[0].get('lastSeen') or ''):
                        group[0]['lastSeen'] = when

            local_ids = set(_local_ids())
            valid_nodes = []
            for node in nodes_by_id.values():
                nid = node['id']
                if nid in local_ids:
                    continue        # that's us, not a peer
                if nid in PLACEHOLDER_NODE_IDS:
                    continue
                if nid.startswith('mc:') and nid[3:].isdigit():
                    continue        # packet-hash artefacts
                valid_nodes.append(node)

            body = dumps({'nodes': valid_nodes, 'hide_after_days': hide_nodes_after_days})
            cache.set(cache_key, body)
            return json_response(body)
        except Exception as e:
            return server_error('Reading nodes', e, nodes=[])

    # ── Nodes gone quiet ──────────────────────────────────────

    def _said_hours() -> dict:
        """``{node id: hour}`` for the MeshCore nodes last heard through a
        channel message under a name one node alone goes by: the Nodes page
        counts that as hearing the node, and so does this."""
        try:
            said = _last_said()
            if not said:
                return {}
            bearers = {}
            for node in db.fetch_nodes_live(backend='meshcore'):
                name = str(node.get('name') or '')
                if name:
                    bearers.setdefault(name.lower(), []).append(node)
        except Exception as e:
            logger.debug(f"Could not read who spoke on channels: {e}")
            return {}
        hours = {}
        for group in bearers.values():
            if len(group) != 1:
                continue
            when = said.get(group[0]['name'])
            hour = hour_of(when) if when else None
            if hour is not None:
                hours[f"mc:{str(group[0]['full_key'])[:12].lower()}"] = hour
        return hours

    @app.route('/api/quiet')
    def api_quiet():
        """The nodes that have gone quiet: silent for longer than is normal
        for them (see meshconsole.quiet), the ones the station heard most
        first; and the ones heard again in the last two days after such a
        silence.  A repeater that is passing packets on has been heard; one
        whose own packets still arrive while far fewer come through it than
        did is listed apart (``passing_less``)."""
        backend_filter = backend_arg()
        cache_key = f"quiet:{backend_filter or ''}"
        cached = cache.get(cache_key, ttl=120)
        if cached:
            return json_response(cached)
        survey = getattr(orchestrator, 'quiet_nodes', None)
        if survey is None:
            return json_response(dumps({'supported': False, 'quiet': [], 'back': []}))
        try:
            found = survey(also=_said_hours())
            wanted = [backend_filter] if backend_filter else list(found['judged'])
            listed = {key: [e for e in found.get(key) or [] if e['network'] in wanted] for key in ('quiet', 'back', 'passing_less')}
            ids = [e['id'] for key in listed for e in listed[key]]
            names = orchestrator.resolve_node_names_bulk(ids) if ids else {}
            for key in listed:
                for e in listed[key]:
                    name = names.get(e['id'])
                    e['name'] = name if name and name != e['id'] else ''
            body = dumps({
                'supported': True,
                'reading': bool(found.get('reading')),
                'days': found['days'],
                'judged': sum(found['judged'].get(net, 0) for net in wanted),
                'quiet': listed['quiet'],
                'back': listed['back'],
                'passing_less': listed['passing_less'],
                'together': [t for t in found['together'] if t['network'] in wanted],
            })
        except Exception as e:
            return server_error('Reading which nodes have gone quiet', e, quiet=[], back=[])
        if not found.get('reading'):
            cache.set(cache_key, body)
        return json_response(body)

    def _local_ids():
        ids = []
        getter = getattr(orchestrator, 'get_local_node_ids', None)
        if getter:
            try:
                ids = list(getter())
            except Exception:
                ids = []
        local = getattr(orchestrator, 'local_node_id', None)
        if local and local not in ids:
            ids.append(local)
        return ids

    # ── Per-node detail ───────────────────────────────────────

    def _node_neighbors(node_id):
        """Topology neighbours of a MeshCore node, strongest link first."""
        if not node_id.startswith('mc:'):
            return []
        key = node_id[3:].lower()
        cache_key = f"neigh:{key}"
        cached = cache.get(cache_key, ttl=120)
        if cached is not None:
            return json.loads(cached)
        neighbors = []
        try:
            graph = orchestrator.get_mesh_graph_data(focus_node=key, max_hops=1)
            names = {n['id']: n.get('name') or n['id'] for n in graph.get('nodes', [])}
            me = next((nid for nid in names if str(nid).lower().startswith(key)), None)
            if me is not None:
                for link in graph.get('links', []):
                    src, dst = link.get('source'), link.get('target')
                    other = dst if src == me else src if dst == me else None
                    if other is None:
                        continue
                    other_s = str(other)
                    is_key = len(other_s) >= 12 and all(c in '0123456789abcdef' for c in other_s[:12].lower())
                    neighbors.append({
                        'id': f"mc:{other_s[:12].lower()}" if is_key else None,
                        'name': names.get(other, other_s),
                        'count': link.get('count', 0),
                    })
                neighbors.sort(key=lambda n: n['count'], reverse=True)
                neighbors = neighbors[:20]
        except Exception as e:
            logger.debug(f"Neighbour lookup failed for {node_id}: {e}")
        cache.set(cache_key, json.dumps(neighbors))
        return neighbors

    @app.route('/api/node/<path:node_id>/telemetry')
    def api_node_telemetry(node_id):
        if len(node_id) > MAX_ID_LENGTH:
            raise BadRequest('Node id is too long')
        hours = int_arg('hours', 24, 1, 720)
        cache_key = f"tele:{node_id}:{hours}"
        cached = cache.get(cache_key, ttl=30)
        if cached:
            return json_response(cached)
        try:
            points = db.fetch_node_telemetry(node_id, hours=hours, max_points=500)
        except Exception as e:
            return server_error('Reading telemetry', e, points=[])
        body = dumps({'node_id': node_id, 'hours': hours, 'points': points})
        cache.set(cache_key, body)
        return json_response(body)

    @app.route('/api/node/<path:node_id>')
    def api_node(node_id):
        if len(node_id) > MAX_ID_LENGTH:
            raise BadRequest('Node id is too long')
        authed = is_authenticated()
        try:
            summary = db.fetch_node_summary(node_id)
            info = summary.get('last_nodeinfo') or {}

            live = None
            for b in getattr(orchestrator, 'backends', []):
                try:
                    if b.is_connected:
                        live = b.get_nodes().get(node_id)
                except Exception:
                    live = None
                if live is not None:
                    break

            # A MeshCore channel message names its sender in its text only.  A
            # sender that has not been heard announcing itself is known by that
            # name alone: no key, so no node id.
            name_only = not node_id.startswith(('!', 'mc:'))
            heard = _heard_from(node_id) if name_only else []

            if summary.get('last_seen') is None and live is None and not heard:
                return jsonify({'success': False, 'error': 'Unknown node'}), 404

            # resolve_node_name falls back to the bare id (or the key prefix for
            # MeshCore) when it knows nothing: that is not a name.
            placeholders = {node_id, node_id[3:] if node_id.startswith('mc:') else node_id}
            resolved = orchestrator.resolve_node_name(node_id)
            name = next((c for c in (resolved, info.get('name'),
                                     live.display_name if live else '')
                         if c and c not in placeholders), node_id)
            short_name = (orchestrator.node_short_name_map.get(node_id, '')
                          or info.get('short_name') or (live.short_name if live else '') or '')

            position = summary.get('last_position')
            if position is None and live is not None and live.latitude and live.longitude:
                position = {'lat': live.latitude, 'lon': live.longitude, 'alt': None,
                            'ts': live.last_seen or None}

            # Latest reading of each metric over the last day
            telemetry = None
            fields = ('battery', 'voltage', 'channel_util', 'air_util_tx', 'snr', 'rssi')
            points = db.fetch_node_telemetry(node_id, hours=24, max_points=500)
            if points:
                latest = dict.fromkeys(fields)
                for point in reversed(points):
                    for field in fields:
                        if latest[field] is None and point.get(field) is not None:
                            latest[field] = point[field]
                    if all(v is not None for v in latest.values()):
                        break
                if any(v is not None for v in latest.values()):
                    telemetry = {**latest, 'ts': points[-1].get('ts')}

            recent = db.fetch_packets_filtered(node_filter=node_id, limit=20, include_dm=authed)
            if not authed:
                recent = [p for p in recent if not is_dm(p)]

            first_seen = summary.get('first_seen')
            last_seen = summary.get('last_seen') or (live.last_seen if live else None)
            # A repeater is often seen passing others' packets on long after its
            # own last announcement -- being named on a path is being seen.  That
            # sighting is kept apart from last_seen (which stays what was heard
            # from the node itself), so the panel can say "probably still up --
            # seen relaying" rather than call a working repeater offline.
            last_relayed = None
            if node_id.startswith('mc:'):
                try:
                    last_relayed = path_solver.relayed_at(node_id[3:])
                except Exception as e:
                    logger.debug(f"Relay sighting for {node_id} unavailable: {e}")
            packets_24h = summary.get('packets_24h', 0)
            port_counts = dict(summary.get('port_counts', {}))
            if heard:
                # What was read off the air counts as much as what was stored.
                times = [p.get('timestamp') or '' for p in heard]
                day_ago = (datetime.now() - timedelta(hours=24)).isoformat()
                in_day = sum(1 for t in times if t >= day_ago)
                if in_day:
                    port_counts['GRP_TXT'] = port_counts.get('GRP_TXT', 0) + in_day
                    packets_24h += in_day
                first_seen = min(t for t in (first_seen, min(times)) if t)
                last_seen = max(t for t in (last_seen, max(times)) if t)
                recent = sorted(recent + heard[:20], key=lambda p: p.get('timestamp') or '',
                                reverse=True)[:20]
            _name_packets(recent)
            _enrich_packets(recent)

            # What was said on channels under this node's name.  A MeshCore
            # channel message names its sender in its text only, so these are
            # found by the name, not by the key.
            said = []
            said_last = None
            said_24h = 0
            if node_id.startswith('mc:') and name not in placeholders:
                said = [p for p in db.fetch_packets_filtered(node_filter=name, limit=20, backend='meshcore')
                        if p.get('from_id') == name and str(p.get('to_id') or '').startswith('channel:')]
                listened = _heard_from(name)
                said = sorted(said + listened[:20], key=lambda p: p.get('timestamp') or '',
                              reverse=True)[:20]
                _name_packets(said)
                _enrich_packets(said)
                # When this name last spoke and how much in a day.  The panel
                # counts them as the node being heard where no other node goes
                # by the name: last_seen and packets_24h stay what the node's
                # own key was heard sending.
                day_ago = (datetime.now() - timedelta(hours=24)).isoformat()
                said_last = max([t for t in (_last_said().get(name), said[0].get('timestamp') if said else None) if t],
                                default=None)
                said_24h = (db.count_channel_messages(name, day_ago)
                            + sum(1 for p in listened if (p.get('timestamp') or '') >= day_ago))

            body = dumps({
                'id': node_id,
                'name': name,
                'short_name': short_name,
                'backend': info.get('backend') or ('meshcore' if name_only else backend_of(node_id)),
                'hw_model': info.get('hw_model') or '',
                'role': info.get('role') or '',
                'first_seen': first_seen,
                'last_seen': last_seen,
                'last_relayed': last_relayed,
                'position': position,
                'telemetry': telemetry,
                'packets_24h': packets_24h,
                'port_counts': port_counts,
                'neighbors': _node_neighbors(node_id),
                'recent_packets': recent,
                'channel_messages': said,
                'said_last': said_last,
                'said_24h': said_24h,
                'name_only': name_only,
            })
            return json_response(body)
        except Exception as e:
            return server_error('Reading node', e)

    @app.route('/api/packet/<int:packet_id>')
    def api_packet(packet_id):
        """One stored packet, as the packet list gives it."""
        try:
            packet = db.fetch_packet(packet_id)
            if not packet or (not is_authenticated() and is_dm(packet)):
                return jsonify({'success': False, 'error': 'Unknown packet'}), 404
            _name_packets([packet])
            _enrich_packets([packet])
            return json_response(dumps({'packet': packet}))
        except Exception as e:
            return server_error('Reading packet', e)

    @app.route('/api/path')
    def api_path():
        """The repeaters a MeshCore path went through, in the order travelled.

        Query: ``path`` (hex, as a packet carries it) and ``size`` (bytes per
        hop, 1 to 3).  A hop is named only when the packet names it outright
        or what has been seen on fully named paths makes one repeater all but
        certain; the rest come back as ``how: unknown``.  ``station`` is where
        this station is, when its radio says."""
        path_hex = str_arg('path', MAX_PATH_BYTES * 2)
        size = int_arg('size', 1, 1, 3)
        if not split_path(path_hex, size):
            raise BadRequest("'path' is not a packet path")
        try:
            station = _station_point()
            hops = path_solver.solve(path_hex, size)
            return jsonify({'hops': hops, 'station': station,
                            'named': sum(1 for h in hops if h['how'] != 'unknown')})
        except Exception as e:
            return server_error('Reading path', e, hops=[])

    @app.route('/api/backbone')
    def api_backbone():
        """The busiest trunks between repeaters and what each has carried.

        Query: ``hours`` (1, 6 or 24) and ``limit`` (most trunks to return).
        A trunk is two repeaters seen handing packets to each other, or a
        repeater and this station; only trunks whose ends have both given a
        position are returned, since the rest cannot be drawn.  ``a`` to ``b``
        is the way most of a trunk's traffic went."""
        hours = int_arg('hours', 24, 1, 24)
        hours = 1 if hours < 4 else 6 if hours < 16 else 24
        limit = int_arg('limit', 40, 5, 100)
        key = f'backbone:{hours}:{limit}'
        cached = cache.get(key, ttl=20)
        if cached:
            return json_response(cached)
        try:
            snap = backbone.snapshot(hours, points=12 if hours == 1 else 24)
            station = _station_point()
            nodes, trunks = {}, []
            unplaced = at_station = 0

            def place(node_key):
                node = path_solver.node(node_key)
                if not node or not node['pos']:
                    return None
                node_id = f'mc:{node_key}'
                if node_id not in nodes:
                    relay = snap['relays'].get(node_key) or {}
                    nodes[node_id] = {'id': node_id, 'name': node['name'] or node_key,
                                      'lat': node['pos'][0], 'lon': node['pos'][1],
                                      'packets': relay.get('packets', 0), 'last': relay.get('last')}
                return node['pos']

            busy = [t for t in snap['trunks'] if t['packets'] >= 2]
            for t in busy:
                to_station = t['b'] == STATION
                if to_station and not station:
                    at_station += 1
                    continue
                if len(trunks) >= limit:
                    break
                a_pos = (path_solver.node(t['a']) or {}).get('pos')
                b_pos = (station['lat'], station['lon']) if to_station else (path_solver.node(t['b']) or {}).get('pos')
                if not a_pos or not b_pos:
                    unplaced += 1
                    continue
                place(t['a'])
                if not to_station:
                    place(t['b'])
                trunks.append({'a': f"mc:{t['a']}", 'b': 'station' if to_station else f"mc:{t['b']}",
                               'ab': t['ab'], 'ba': t['ba'], 'packets': t['packets'], 'last': t['last'],
                               'series': t['series'], 'km': round(_km(a_pos, b_pos), 1)})
            body = dumps({
                'hours': hours, 'point_seconds': snap['point_seconds'], 'ready': bool(backbone.ready),
                'station': station, 'packets': snap['packets'], 'series': snap['series'],
                'active': len(busy), 'unplaced': unplaced, 'at_station': at_station,
                'nodes': list(nodes.values()), 'trunks': trunks,
            })
            cache.set(key, body)
            return json_response(body)
        except Exception as e:
            return server_error('Reading the backbone', e, nodes=[], trunks=[])

    # ── Sending ───────────────────────────────────────────────

    def _send_direct(destination, data):
        """Send a DM and record it in the thread history once it is away."""
        device_id = body_str(data, 'device_id', required=False)
        message = body_message(data, backend_of(destination))
        try:
            backend = orchestrator.send_message(destination, message, device_id=device_id)
        except Exception as e:
            return transmit_error('Sending the message', e)

        local_id = getattr(backend, 'local_node_id', None)
        if not local_id and device_id:
            for b in orchestrator.backends:
                if b.device_id == device_id and b.local_node_id:
                    local_id = b.local_node_id
                    break
        try:
            db.log_message(
                timestamp=datetime.now().isoformat(),
                from_id=local_id or orchestrator.local_node_id or 'self',
                to_id=destination,
                port_name='TEXT_MESSAGE',
                message=message,
                backend=backend_of(destination),
                device_id=device_id or getattr(backend, 'device_id', '') or '',
            )
        except Exception as e:
            logger.error(f"Sent message could not be recorded: {e}")
        return jsonify({'success': True, 'message': 'Message sent successfully'})

    @app.route('/send-message', methods=['POST'])
    @transmits
    def send_message_api():
        data = json_body()
        destination = body_str(data, 'destination')
        return _send_direct(destination, data)

    @app.route('/conversations/<path:node_id>/send', methods=['POST'])
    @transmits
    def send_thread_reply(node_id):
        if len(node_id) > MAX_ID_LENGTH:
            raise BadRequest('Node id is too long')
        return _send_direct(node_id, json_body())

    @app.route('/send-channel', methods=['POST'])
    @transmits
    def send_channel_message_api():
        data = json_body()
        channel_idx = body_int(data, 'channel', 0, 255)
        device_id = body_str(data, 'device_id', required=False)
        backend_name = 'meshcore'
        if device_id:
            for b in orchestrator.backends:
                if b.device_id == device_id:
                    backend_name = b.backend_type.value
                    break
        message = body_message(data, backend_name)
        hint_name = body_str(data, 'channel_name', required=False, max_len=64)
        try:
            backend = orchestrator.send_channel_message(channel_idx, message, device_id=device_id)
        except Exception as e:
            return transmit_error('Sending the channel message', e)

        # Record it in the channel's history once it is away, like a DM, so the
        # thread shows what was sent (radios do not echo their own messages).
        try:
            if backend is None and device_id:
                backend = next((b for b in orchestrator.backends if b.device_id == device_id), None)
            sent_backend = backend_name
            channel_name = None
            if backend is not None:
                btype = getattr(backend, 'backend_type', None)
                sent_backend = getattr(btype, 'value', None) or backend_name
                try:
                    for ch in backend.get_channels():
                        if ch.get('index') == channel_idx and ch.get('name'):
                            channel_name = str(ch['name'])
                            break
                except Exception:
                    channel_name = None
            channel_name = channel_name or hint_name
            if channel_name:
                db.log_message(
                    timestamp=datetime.now().isoformat(),
                    from_id=(getattr(backend, 'local_node_id', None)
                             or getattr(orchestrator, 'local_node_id', None) or 'self'),
                    to_id=f'channel:{channel_name}',
                    port_name='TEXT_MESSAGE' if sent_backend == 'meshcore' else 'TEXT_MESSAGE_APP',
                    message=message,
                    backend=sent_backend,
                    device_id=device_id or getattr(backend, 'device_id', '') or '',
                )
                cache.drop_prefix('ch-msgs:')
        except Exception as e:
            logger.error(f"Sent channel message could not be recorded: {e}")
        cache.drop_prefix('channels-list')   # show the new activity promptly
        return jsonify({'success': True, 'message': 'Channel message sent'})

    @app.route('/set-channel', methods=['POST'])
    @transmits
    def set_channel_api():
        data = json_body()
        channel_idx = body_int(data, 'channel', 0, 255)
        channel_name = body_str(data, 'name', max_len=64)
        device_id = body_str(data, 'device_id', required=False)
        try:
            orchestrator.set_channel(channel_idx, channel_name, device_id=device_id)
        except Exception as e:
            return transmit_error('Changing the channel', e)
        cache.drop_prefix('channels-list')
        return jsonify({'success': True})

    @app.route('/meshcore/flood-advert', methods=['POST'])
    @transmits
    def flood_advert():
        data = request.get_json(silent=True)
        data = data if isinstance(data, dict) else {}
        device_id = body_str(data, 'device_id', required=False)
        try:
            result = orchestrator.send_flood_advertisement(device_id=device_id)
        except Exception as e:
            return transmit_error('Sending the advertisement', e)
        if isinstance(result, dict) and not result.get('success', True):
            return jsonify(result), 503
        return jsonify(result)

    # ── Regions ───────────────────────────────────────────────

    REGION_HEARD_HOURS = 24 * 7
    REGION_MESSAGES = 200

    def _scoped_message(row):
        """The channel message a packet sent to a region carried, where this
        station can read it: ``(channel, text, sender)``, else ``None``."""
        raw = row['raw']
        to_id = str(row.get('to_id') or '')
        if row.get('port_name') == 'TEXT_MESSAGE' and to_id.startswith('channel:'):
            text = row.get('text') or str(raw.get('text') or '')
            return (to_id[len('channel:'):], text, row.get('from_id') or '') if text else None
        if row.get('port_name') == 'GRP_TXT':
            dec = decode_group(raw.get('pkt_payload'), channel_book, text_only=True)
            if dec and dec.get('text'):
                return dec['channel_name'], dec['text'], group_sender(dec['text']) or 'channel'
        return None

    def _region_activity():
        """What was heard in the last week of the packets sent to one region,
        each counted once: how many in all; for each region (``''`` for those
        this station cannot name) how many, when last, on which channels and
        how many it could not read; and the newest channel messages among them."""
        key = f"regions-heard:{region_generation()}:{getattr(db, 'scoped_generation', 0)}"
        heard = cache.get(key, ttl=60)
        if heard is not None:
            return heard
        learn_channel_names()
        since = (datetime.now() - timedelta(hours=REGION_HEARD_HOURS)).isoformat()
        seen, areas, messages, total = set(), {}, [], 0
        read = getattr(db, 'iter_scoped_packets', None)
        for row in (read(since) if read else ()):
            scope = scope_of(row['raw'])
            if scope is None:
                continue
            body = scope['payload']
            body = body.lower() if isinstance(body, str) else bytes(body or b'').hex()
            if (scope['code'], body) in seen:
                continue                              # heard again: one packet, not two
            seen.add((scope['code'], body))
            total += 1
            name = region_book.name_for(scope)
            stamp = row['timestamp'] or ''
            area = areas.setdefault(name, {'heard': 0, 'last_heard': '', 'unread': 0, 'channels': {}})
            area['heard'] += 1
            area['last_heard'] = max(area['last_heard'], stamp)
            said = _scoped_message(row)
            if said is None:
                area['unread'] += 1
                continue
            channel, text, sender = said
            on = area['channels'].setdefault(channel, {'name': channel, 'count': 0, 'last_heard': ''})
            on['count'] += 1
            on['last_heard'] = max(on['last_heard'], stamp)
            messages.append({'timestamp': stamp, 'region': name, 'channel': channel, 'from_id': sender,
                             'message': text, 'packet_id': row['id'], 'hops': _hop_count(row['raw'], 'meshcore'),
                             'backend': 'meshcore'})
        for area in areas.values():
            area['channels'] = sorted(area['channels'].values(), key=lambda c: (-c['count'], c['name'].lower()))
        messages.sort(key=lambda m: (m['timestamp'], m['packet_id']))
        heard = {'hours': REGION_HEARD_HOURS, 'scoped': total, 'unnamed': areas.get('', {}).get('heard', 0),
                 'areas': areas, 'messages': messages[-REGION_MESSAGES:][::-1]}
        cache.set(key, heard)
        return heard

    @app.route('/api/regions')
    def api_regions():
        """The regions this station knows, busiest first, with the channels
        heard in each; the newest channel messages sent to a region; and the
        repeaters that said which regions they pass on."""
        try:
            carriers = db.load_region_carriers()
            ids = sorted({f"mc:{c['key'][:12]}" for c in carriers})
            names = orchestrator.resolve_node_names_bulk(ids) if ids else {}
            radios = {d['device_id']: d.get('device_name') or d['device_id']
                      for d in orchestrator.get_meshcore_devices()}
            heard = _region_activity()
            areas = heard['areas']
            passed_by = {}
            for c in carriers:
                for name in c['regions']:
                    passed_by.setdefault(name, set()).add(c['key'])
            listed = set(region_book.names()) | set(region_book.private()) | set(passed_by)

            def told(name):
                area = areas.get(name) or {}
                return {'heard': area.get('heard', 0), 'last_heard': area.get('last_heard') or None,
                        'unread': area.get('unread', 0), 'channels': area.get('channels', [])}

            # The busiest first.
            regions = sorted(({'name': name, 'repeaters': len(passed_by.get(name, ())),
                               'private': name.startswith('$'), **told(name)} for name in listed),
                             key=lambda r: (-r['heard'], -r['repeaters'], r['name']))
            repeaters = []
            for c in carriers:
                node_id = f"mc:{c['key'][:12]}"
                name = names.get(node_id)
                repeaters.append({
                    'id': node_id, 'name': name if name and name != node_id else '',
                    'regions': c['regions'], 'unscoped': c['unscoped'],
                    'answered': bool(c['answered_at']) and c['answered_at'] == c['asked_at'],
                    'note': c['note'], 'snr': c['snr'], 'snr_there': c['snr_there'],
                    'asked_at': c['asked_at'], 'answered_at': c['answered_at'],
                    'device_id': c['device_id'], 'device_name': radios.get(c['device_id'], ''),
                })
            # The latest round first, and within it the repeater heard best.
            repeaters.sort(key=lambda r: r['snr'] if isinstance(r['snr'], (int, float)) else -999.0, reverse=True)
            repeaters.sort(key=lambda r: r['asked_at'] or '', reverse=True)
            asks = [{'device_id': device_id, 'device_name': radios.get(device_id, ''), **ask}
                    for device_id, ask in sorted(db.load_region_asks().items())]
            body = {'regions': regions, 'unnamed': told(''), 'messages': heard['messages'],
                    'repeaters': repeaters, 'asks': asks,
                    'heard': {k: heard[k] for k in ('hours', 'scoped', 'unnamed')},
                    'job': orchestrator.region_job()}
            return json_response(dumps(body))
        except Exception as e:
            return server_error('Reading regions', e, regions=[], repeaters=[], asks=[])

    @app.route('/meshcore/discover-regions', methods=['POST'])
    @transmits
    def discover_regions_api():
        data = request.get_json(silent=True)
        data = data if isinstance(data, dict) else {}
        device_id = body_str(data, 'device_id', required=False)
        try:
            result = orchestrator.start_region_discovery(device_id=device_id or None)
        except Exception as e:
            return transmit_error('Asking nearby repeaters', e)
        if not result.get('success'):
            return jsonify(result), 409 if result.get('busy') else 503
        return jsonify(result)

    @app.route('/traceroute', methods=['POST'])
    @transmits
    def traceroute_api():
        data = json_body()
        destination = body_str(data, 'destination')
        hop_limit = body_int(data, 'hopLimit', 1, 10, default=7)
        device_id = body_str(data, 'device_id', required=False)
        try:
            run = getattr(orchestrator, 'run_traceroute', None)
            if run:
                results = run(destination, hop_limit=hop_limit, device_id=device_id)
            else:   # minimal orchestrators
                orchestrator.clear_traceroute_results()
                orchestrator.send_traceroute(destination, hop_limit)
                deadline = time.time() + (10 if destination.startswith('mc:') else 30)
                while not orchestrator.traceroute_completed and time.time() < deadline:
                    time.sleep(0.1)
                results = orchestrator.get_traceroute_results() or {
                    'success': False, 'timeout': True,
                    'error': 'Traceroute timed out — node may be unreachable or out of range'}
        except Exception as e:
            return transmit_error('Traceroute', e)
        if isinstance(results, dict) and results.get('timeout'):
            return json_response(dumps(results), status=504)
        return json_response(dumps(results))

    @app.route('/traceroute-results')
    @require_auth
    def get_traceroute_results():
        try:
            results = orchestrator.get_traceroute_results()
        except Exception as e:
            return server_error('Reading traceroute results', e)
        if results:
            return json_response(dumps(results))
        return jsonify({'success': False, 'error': 'No traceroute results available'})

    # ── Channels ──────────────────────────────────────────────

    @app.route('/channels')
    def get_channels():
        """Channels known to the radios, with their latest activity."""
        channels_key = f'channels-list:{messages_generation()}'
        cached = cache.get(channels_key, ttl=10)
        if cached:
            return json_response(cached)
        try:
            live_channels = []
            for b in orchestrator.backends:
                if b.is_connected and hasattr(b, 'get_channels'):
                    btype = 'meshcore' if b.backend_type == BackendType.MESHCORE else 'meshtastic'
                    label = getattr(b, 'label', '')
                    dev_name = ((label.strip() if isinstance(label, str) else '')
                                or getattr(b, '_device_name', '') or b.device_id)
                    for ch in b.get_channels():
                        ch = dict(ch)
                        ch['device_id'] = b.device_id
                        ch['device_name'] = dev_name
                        ch['backend'] = btype
                        live_channels.append(ch)

            db_channels = db.fetch_channel_conversations()
            activity = {f"{c['channel_name']}:{c.get('backend', '')}": c for c in db_channels}

            # Same channel on several radios of one backend is one entry;
            # the same name on different backends stays separate.
            merged = {}
            for lc in live_channels:
                name, btype = lc['name'], lc.get('backend', '')
                key = f"{name}:{btype}"
                device = {'id': lc.get('device_id', ''),
                          'name': lc.get('device_name', lc.get('device_id', '')),
                          'backend': btype}
                if key not in merged:
                    act = activity.get(key, {})
                    merged[key] = {
                        'name': name,
                        'index': lc['index'],
                        'device_id': lc.get('device_id', ''),
                        'devices': [device],
                        'backend': btype,
                        'hash': lc.get('hash', ''),
                        'message_count': act.get('message_count', 0),
                        'last_timestamp': act.get('last_timestamp', ''),
                        'last_message': act.get('last_message', ''),
                        'last_sender_id': act.get('last_sender_id', ''),
                    }
                else:
                    merged[key]['devices'].append(device)

            # History for channels whose radio is not connected right now
            for dbc in db_channels:
                key = f"{dbc['channel_name']}:{dbc.get('backend', '')}"
                if key not in merged:
                    merged[key] = {
                        'name': dbc['channel_name'],
                        'index': -1,
                        'device_id': '',
                        'devices': [],
                        'backend': dbc.get('backend', ''),
                        'message_count': dbc.get('message_count', 0),
                        'last_timestamp': dbc.get('last_timestamp', ''),
                        'last_message': dbc.get('last_message', ''),
                        'last_sender_id': dbc.get('last_sender_id', ''),
                    }

            channel_list = sorted(merged.values(), key=lambda c: c.get('last_timestamp') or '', reverse=True)
            node_ids = {c['last_sender_id'] for c in channel_list
                        if (c.get('last_sender_id') or '').startswith(('mc:', '!'))}
            name_map = orchestrator.resolve_node_names_bulk(list(node_ids)) if node_ids else {}
            for c in channel_list:
                sid = c.get('last_sender_id', '')
                c['last_sender_name'] = name_map.get(sid, sid)

            body = dumps({'channels': channel_list})
            cache.set(channels_key, body)
            return json_response(body)
        except Exception as e:
            return server_error('Reading channels', e, channels=[])

    @app.route('/overheard-channels')
    def overheard_channels():
        """Group channels the radios hear that none of them is on.

        Recognised channels (name known -- built in, configured, or mentioned in
        channel chat -- and a message read on it within the window) come with
        their recent decoded messages; the rest are listed as
        anonymous activity by channel hash.  Only channels active within the
        window are listed, so a channel that has fallen silent drops off.
        A channel one of the radios is on is left out: its messages are stored
        as that channel's own.  Decryption is read-only and uses name-derived
        keys only.
        """
        hours = int_arg('hours', OVERHEARD_WINDOW_HOURS, 1, 720)
        limit = int_arg('limit', 5000, 100, 5000)
        key = f'overheard-ch:{messages_generation()}:{hours}:{limit}'
        cached = cache.get(key, ttl=20)
        if cached:
            return json_response(cached)
        try:
            own = own_channel_keys()
            is_own = {}
            cutoff = (datetime.now() - timedelta(hours=hours)).isoformat()
            packets = db.fetch_packets_filtered(
                port_filter='GRP_TXT,GRP_DATA', backend='meshcore', limit=limit)
            # Oldest first: a message heard again keeps the time it was first heard.
            packets.sort(key=lambda p: p.get('timestamp') or '')
            learn_channel_names()
            # A message read on one channel may name another, which the same
            # packets can then be read against: go round again when it does.
            fresh = 0
            for _ in range(3):
                recognised, unknown, learnt = {}, {}, 0
                seen = set()
                for pk in packets:
                    if (pk.get('timestamp') or '') < cutoff:
                        continue
                    raw = pk.get('raw_packet')
                    if not isinstance(raw, dict):
                        continue
                    hx = group_channel_hash(raw.get('pkt_payload'))
                    if not hx:
                        continue
                    ts = pk.get('timestamp') or ''
                    is_chat = pk.get('port_name') == 'GRP_TXT'
                    dec = decode_group(raw.get('pkt_payload'), channel_book, text_only=is_chat)
                    if dec:
                        name = dec['channel_name']
                        if name not in is_own:
                            # The key the packet was read with, not the name's:
                            # the public channel is keyed by a fixed value, so a
                            # radio on it is matched by that key, not by hashing
                            # "Public" (which would miss and list it twice).
                            is_own[name] = dec['key'] in own
                        if is_own[name]:
                            # One of our own channels, heard by a radio that is
                            # not on it: the radio that is has stored it already.
                            if is_chat and dec['text'] and learn_names:
                                learnt += channel_book.learn(dec['text'])
                            continue
                        agg = recognised.setdefault(name, {
                            'name': name, 'hash': dec['channel_hash'],
                            'messages': 0, 'data': 0, 'last': '', 'recent': [], 'devices': []})
                        device = pk.get('device_id') or ''
                        if device and device not in agg['devices']:
                            agg['devices'].append(device)
                        if same_packet(raw.get('pkt_payload'), seen):
                            continue                  # heard again: one message, not two
                        if is_chat and dec['text']:
                            agg['messages'] += 1
                            if learn_names:
                                learnt += channel_book.learn(dec['text'])
                            agg['recent'].append({'time': ts, 'text': dec['text'],
                                                  'sender': group_sender(dec['text'])})
                        else:
                            agg['data'] += 1
                        if ts > agg['last']:
                            agg['last'] = ts
                    else:
                        agg = unknown.setdefault(hx, {'hash': hx, 'packets': 0, 'last': ''})
                        agg['packets'] += 1
                        if ts > agg['last']:
                            agg['last'] = ts
                fresh += learnt
                if not learnt:
                    break
            remember_channel_names(fresh)
            # A channel is listed by name once a message has been read on it.
            # Data packets alone are too thin to name a channel on, so those
            # stay as activity under the channel's hash.
            for name in [n for n, c in recognised.items() if not c['messages']]:
                c = recognised.pop(name)
                agg = unknown.setdefault(c['hash'], {'hash': c['hash'], 'packets': 0, 'last': ''})
                agg['packets'] += c['data']
                agg['last'] = max(agg['last'], c['last'])
            for c in recognised.values():
                c['recent'] = c['recent'][-20:][::-1]                        # the latest, newest first
            rec_list = sorted(recognised.values(), key=lambda c: c['last'], reverse=True)
            unk_list = sorted(unknown.values(), key=lambda c: c['packets'], reverse=True)
            body = dumps({'recognised': rec_list, 'unknown': unk_list, 'hours': hours})
            cache.set(key, body)
            return json_response(body)
        except Exception as e:
            return server_error('Reading overheard channels', e, recognised=[], unknown=[])

    def _heard_from(sender, hours=OVERHEARD_WINDOW_HOURS):
        """Packets of the channel messages one named sender was heard sending
        on channels none of the radios is on: newest first, each message once.

        A channel message names its sender inside its text only, so they are
        found by reading every group message of the window; that one reading
        is kept for half a minute and answers for every sender.  Messages on
        the radios' own channels are left out: those are stored under the
        sender's name."""
        key = f'heard-from:{hours}'
        by_sender = cache.get(key, ttl=30)
        if by_sender is None:
            learn_channel_names()
            own = own_channel_keys()
            cutoff = (datetime.now() - timedelta(hours=hours)).isoformat()
            by_sender, seen = {}, set()
            heard = db.fetch_packets_filtered(port_filter='GRP_TXT', backend='meshcore', limit=5000)
            # Oldest first: a message heard again keeps the time it was first heard.
            for pk in sorted(heard, key=lambda p: p.get('timestamp') or ''):
                if (pk.get('timestamp') or '') < cutoff:
                    continue
                raw = pk.get('raw_packet')
                if not isinstance(raw, dict):
                    continue
                payload = raw.get('pkt_payload')
                dec = decode_group(payload, channel_book, text_only=True)
                who = group_sender(dec.get('text') or '') if dec else ''
                if not who or dec['key'] in own or same_packet(payload, seen):
                    continue
                by_sender.setdefault(who, []).append(pk)
            for packets in by_sender.values():
                packets.reverse()
            cache.set(key, by_sender)
        return [dict(p) for p in by_sender.get(sender, ())]

    def _overheard_channel_messages(channel_name, hours, limit, search):
        """Chat on a recognised channel that none of the radios is on.

        This traffic is never stored as channel messages; it lives as raw group
        packets and is decoded here on demand, read-only, with the name-derived
        key.  Each message comes back shaped like a stored one, sender included,
        so a reader is shown the two kinds of channel in the same way.  Returns
        oldest-first, or empty when the name is not one we recognise."""
        learn_channel_names()
        if channel_name not in channel_book:
            return []
        target = channel_hash_for(channel_name)
        cutoff = (datetime.now() - timedelta(hours=hours)).isoformat()
        needle = (search or '').lower()
        out = []
        seen = set()
        heard = db.fetch_packets_filtered(port_filter='GRP_TXT', backend='meshcore', limit=5000)
        # Oldest first: a message heard again keeps the time it was first heard.
        for pk in sorted(heard, key=lambda p: p.get('timestamp') or ''):
            ts = pk.get('timestamp') or ''
            if ts < cutoff:
                continue
            raw = pk.get('raw_packet')
            if not isinstance(raw, dict):
                continue
            payload = raw.get('pkt_payload')
            if group_channel_hash(payload) != target:
                continue
            dec = decode_group(payload, channel_book, text_only=True)
            if not dec or dec.get('channel_name') != channel_name or not dec.get('text'):
                continue
            text = dec['text']
            if needle and needle not in text.lower():
                continue
            if same_packet(payload, seen):
                continue                              # heard again: one message, not two
            out.append({
                'timestamp': ts,
                'from_id': group_sender(text) or 'channel',
                'to_id': f'channel:{channel_name}',
                'message': text,
                'backend': 'meshcore',
                'device_id': pk.get('device_id') or '',
                'packet_id': pk.get('id'),
                'hops': _hop_count(raw, 'meshcore'),
            })
            _mark_region(out[-1], raw)
        return out[-limit:]

    def _attach_packets(channel_name, messages):
        """Give each stored channel message the packet it came in: its id, and
        how many hops it took.  A message this station sent has neither."""
        if not messages:
            return
        index = db.fetch_channel_packet_index(channel_name, messages[0]['timestamp'])
        for m in messages:
            packet_id, stored = index.get((m['timestamp'], m['from_id']), (None, None))
            m['packet_id'] = packet_id
            raw = decode_raw_packet(stored) if packet_id else None
            m['hops'] = _hop_count(raw, m.get('backend')) if packet_id else None
            if m.get('backend') == 'meshcore':
                _mark_region(m, raw)

    @app.route('/channel-messages/<path:channel_name>')
    def get_channel_messages(channel_name):
        if len(channel_name) > 128:
            raise BadRequest('Channel name is too long')
        limit = int_arg('limit', 1000, 1, 1000)
        hours = int_arg('hours', 48, 1, 720)
        search = str_arg('search', 128) or None
        backend = backend_arg()

        cache_key = (f"ch-msgs:{messages_generation()}:{group_generation()}:{region_generation()}:"
                     f"{channel_name}:{limit}:{hours}:{search or ''}:{backend or ''}")
        cached = cache.get(cache_key, ttl=15)
        if cached:
            return json_response(cached)
        try:
            messages = db.fetch_channel_messages(
                channel_name, limit=limit, hours=hours, search=search, backend=backend)
            # A recognised channel this station is not a member of has no stored
            # channel messages; read its overheard chat on demand instead.
            if messages:
                _attach_packets(channel_name, messages)
            elif backend in (None, '', 'meshcore'):
                messages = _overheard_channel_messages(channel_name, hours, limit, search)
            # MeshCore channel senders are already names; only resolve real ids
            node_ids = {m['from_id'] for m in messages
                        if (m.get('from_id') or '').startswith(('mc:', '!', 'channel'))}
            name_map = orchestrator.resolve_node_names_bulk(list(node_ids)) if node_ids else {}
            local_ids = set(_local_ids())
            for m in messages:
                m['from_name'] = name_map.get(m['from_id'], m['from_id'])
                m['is_self'] = m['from_id'] in local_ids or m['from_id'] == 'self'
            body = dumps({'channel_name': channel_name, 'messages': messages})
            cache.set(cache_key, body)
            return json_response(body)
        except Exception as e:
            return server_error('Reading channel messages', e, messages=[])

    @app.route('/channel-people/<path:channel_name>')
    def channel_people(channel_name):
        """Who has spoken on a channel in the last few days, most recent first."""
        if len(channel_name) > 128:
            raise BadRequest('Channel name is too long')
        days = int_arg('days', 7, 1, 30)
        backend = backend_arg()
        cache_key = f"ch-people:{channel_name}:{days}:{backend or ''}"
        cached = cache.get(cache_key, ttl=60)
        if cached:
            return json_response(cached)
        try:
            people = db.fetch_channel_people(channel_name, days=days, backend=backend)
            if not people and backend in (None, '', 'meshcore'):
                # A channel none of the radios is on: its chat is read off the air.
                spoke = {}
                for m in _overheard_channel_messages(channel_name, days * 24, 5000, None):
                    who = spoke.setdefault(m['from_id'], {'from_id': m['from_id'], 'messages': 0, 'last': ''})
                    who['messages'] += 1
                    who['last'] = max(who['last'], m['timestamp'])
                people = sorted(spoke.values(), key=lambda w: w['last'], reverse=True)
            # A message that names nobody is nobody's.
            people = [w for w in people if w['from_id'] not in ('channel', 'Unknown')]
            ids = [w['from_id'] for w in people if w['from_id'].startswith(('mc:', '!'))]
            names = orchestrator.resolve_node_names_bulk(ids) if ids else {}
            local_ids = set(_local_ids())
            body = dumps({'channel_name': channel_name, 'days': days, 'people': [{
                'id': w['from_id'],
                'name': names.get(w['from_id'], w['from_id']),
                'messages': w['messages'],
                'last': w['last'],
                'is_self': w['from_id'] in local_ids or w['from_id'] == 'self',
            } for w in people]})
            cache.set(cache_key, body)
            return json_response(body)
        except Exception as e:
            return server_error('Reading who is on the channel', e, people=[])

    # ── Direct messages ───────────────────────────────────────

    @app.route('/conversations')
    @require_auth
    def get_conversations():
        try:
            conversations = db.fetch_conversations(_local_ids())
            name_map = orchestrator.resolve_node_names_bulk([c['node_id'] for c in conversations])
            for conv in conversations:
                conv['node_name'] = name_map.get(conv['node_id'], conv['node_id'])
            return json_response(dumps({'conversations': conversations}))
        except Exception as e:
            return server_error('Reading conversations', e, conversations=[])

    @app.route('/conversations/<path:node_id>')
    @require_auth
    def get_thread(node_id):
        if len(node_id) > MAX_ID_LENGTH:
            raise BadRequest('Node id is too long')
        limit = int_arg('limit', 50, 1, 500)
        try:
            messages = db.fetch_thread(node_id, _local_ids(), limit)
            ids = {node_id}
            for msg in messages:
                ids.add(msg['from_id'])
                ids.add(msg['to_id'])
            name_map = orchestrator.resolve_node_names_bulk(ids)
            for msg in messages:
                msg['from_name'] = name_map.get(msg['from_id'], msg['from_id'])
                msg['to_name'] = name_map.get(msg['to_id'], msg['to_id'])
            return json_response(dumps({'messages': messages, 'node_id': node_id,
                                        'node_name': name_map.get(node_id, node_id)}))
        except Exception as e:
            return server_error('Reading conversation', e, messages=[])

    # ── Status ────────────────────────────────────────────────

    @app.route('/status')
    def get_status():
        try:
            now = datetime.now()
            started = orchestrator.server_start_time
            connected_at = orchestrator.connection_start_time
            connected = orchestrator.is_connected
            response = {
                'connected': connected,
                'version': __version__,
                'utc_offset_minutes': local_offset_minutes(),
                'server_start': started.isoformat() if started else None,
                'connection_start': connected_at.isoformat() if connected_at else None,
                'server_uptime_seconds': int((now - started).total_seconds()) if started else 0,
                'connection_uptime_seconds': int((now - connected_at).total_seconds()) if connected_at else 0,
                'local_node_id': orchestrator.local_node_id,
            }
            if hasattr(orchestrator, 'get_backend_status'):
                response['backends'] = orchestrator.get_backend_status()
                response['backend_mode'] = getattr(orchestrator, 'backend_mode', 'meshtastic')
            else:
                response['backends'] = {'meshtastic': {'connected': connected,
                                                       'local_node_id': orchestrator.local_node_id}}
                response['backend_mode'] = 'meshtastic'
            if hasattr(orchestrator, 'get_backend_status_list'):
                response['backends_list'] = orchestrator.get_backend_status_list()
            return json_response(dumps(response))
        except Exception as e:
            return server_error('Reading status', e, connected=False)

    @app.route('/meshcore/devices')
    def meshcore_devices():
        try:
            return json_response(dumps({'devices': orchestrator.get_meshcore_devices()}))
        except Exception as e:
            return server_error('Reading devices', e, devices=[])

    @app.route('/stats/devices')
    def get_device_stats():
        cached = cache.get('stats-devices', ttl=10)
        if cached:
            return json_response(cached)
        try:
            body = dumps({'devices': orchestrator.get_device_telemetry()})
            cache.set('stats-devices', body)
            return json_response(body)
        except Exception as e:
            return server_error('Reading device statistics', e, devices=[])

    # ── Alerts ────────────────────────────────────────────────

    @app.route('/api/alerts')
    @require_auth
    def api_alerts():
        get_config = getattr(orchestrator, 'get_alert_config', None)
        get_events = getattr(orchestrator, 'get_alert_events', None)
        rules = dict(get_config()) if get_config else {}
        enabled = bool(rules.pop('enabled', False))
        webhook_configured = bool(rules.pop('webhook_configured', False))
        events = get_events() if get_events else []
        return json_response(dumps({
            'enabled': enabled,
            'webhook_configured': webhook_configured,
            'rules': rules,
            'events': events,
        }))

    # ── Map and topology ──────────────────────────────────────

    @app.route('/network-map-data')
    def network_map_data():
        """All nodes with their last known coordinates."""
        cached = cache.get('network-map-data', ttl=30)
        if cached:
            return json_response(cached)
        try:
            nodes_with_coords = []
            seen_ids = set()

            # Live contacts first: freshest names and positions
            for b in getattr(orchestrator, 'backends', []):
                if not b.is_connected:
                    continue
                try:
                    for node_id, un in b.get_nodes().items():
                        if node_id in seen_ids:
                            continue
                        if un.latitude and un.longitude:
                            seen_ids.add(node_id)
                            nodes_with_coords.append({
                                'id': node_id,
                                'name': un.display_name or node_id,
                                'lat': un.latitude,
                                'lon': un.longitude,
                                'backend': b.backend_type.value,
                                'last_seen': un.last_seen or '',
                                'is_local': node_id == b.local_node_id,
                            })
                except Exception:
                    pass

            # Then the newest position / announcement per node from history
            local_ids = set(_local_ids())
            pending = []
            for row in db.fetch_latest_per_node(('POSITION_APP', 'NODEINFO', 'NODEINFO_APP')):
                from_id = row[0]
                if from_id in seen_ids:
                    continue
                try:
                    raw = decode_raw_packet(row[1])
                    pkt_backend = (row[3] if len(row) > 3 else None) or 'meshtastic'
                    if pkt_backend == 'meshcore':
                        lat = raw.get('adv_lat') or raw.get('latitude')
                        lon = raw.get('adv_lon') or raw.get('longitude')
                        name = raw.get('adv_name', '') or from_id
                    else:
                        decoded = raw.get('decoded') or {}
                        pos = decoded.get('position') or {}
                        lat, lon = pos.get('latitude'), pos.get('longitude')
                        name = (decoded.get('user') or {}).get('longName', '') or from_id
                    if lat and lon and abs(float(lat)) > 0.01:
                        seen_ids.add(from_id)
                        pending.append({
                            'id': from_id, 'db_name': name,
                            'lat': float(lat), 'lon': float(lon),
                            'backend': pkt_backend, 'last_seen': row[2] or '',
                            'is_local': from_id in local_ids,
                        })
                except (ValueError, TypeError, AttributeError):
                    continue

            if pending:
                live_names = orchestrator.resolve_node_names_bulk([n['id'] for n in pending], db_fallback=False)
                for n in pending:
                    live_name = live_names.get(n['id'], n['id'])
                    nodes_with_coords.append({
                        'id': n['id'],
                        'name': live_name if live_name != n['id'] else n['db_name'],
                        'lat': n['lat'], 'lon': n['lon'],
                        'backend': n['backend'],
                        'last_seen': n['last_seen'],
                        'is_local': n['is_local'],
                    })

            # Our own radios, even without a position
            for b in getattr(orchestrator, 'backends', []):
                if b.local_node_id and b.local_node_id not in seen_ids:
                    seen_ids.add(b.local_node_id)
                    nodes_with_coords.append({
                        'id': b.local_node_id,
                        'name': getattr(b, '_device_name', '') or b.local_node_id,
                        'lat': station_at[0] if station_at else None,
                        'lon': station_at[1] if station_at else None,
                        'backend': b.backend_type.value,
                        'last_seen': '',
                        'is_local': True,
                    })

            body = dumps({'nodes': nodes_with_coords})
            cache.set('network-map-data', body)
            return json_response(body)
        except Exception as e:
            return server_error('Reading the map', e, nodes=[])

    @app.route('/mesh-graph')
    def get_mesh_graph():
        max_nodes = int_arg('max_nodes', 80, 0, 500)
        min_count = int_arg('min_count', 2, 0, 1000)
        max_hops = int_arg('max_hops', 2, 1, 6)
        device_ids = str_arg('device_ids', 512)
        device_id_list = sorted({d.strip() for d in device_ids.split(',') if d.strip()})[:16] or None
        focus_node = str_arg('focus_node') or None

        cache_key = f"graph:{max_nodes}:{min_count}:{','.join(device_id_list or [])}:{focus_node}:{max_hops}"
        generation = orchestrator.route_analyzer._graph_generation
        cached = cache.get(cache_key, ttl=30, generation=generation)
        if cached:
            return json_response(cached)
        try:
            graph = orchestrator.get_mesh_graph_data(
                max_nodes=max_nodes, min_count=min_count, device_ids=device_id_list,
                focus_node=focus_node, max_hops=max_hops)
            body = dumps(graph)
            cache.set(cache_key, body, generation=generation)
            return json_response(body)
        except Exception as e:
            return server_error('Building the mesh graph', e, nodes=[], links=[])

    # ── Statistics ────────────────────────────────────────────

    @app.route('/stats')
    def get_stats():
        backend_filter = backend_arg()
        cache_key = f"stats:{backend_filter or ''}"
        cached = cache.get(cache_key, ttl=15)
        if cached:
            return json_response(cached)
        try:
            packet_count, node_count, port_usage = db.fetch_packet_stats(backend=backend_filter)
            hours, hourly_packets, hourly_messages = db.fetch_hourly_stats(backend=backend_filter)

            today = datetime.now().date().isoformat()
            messages_today = 0
            with orchestrator.latest_packets_lock:
                snapshot = list(orchestrator.latest_packets)
            for packet in snapshot:
                try:
                    if (packet['port_name'] in ('TEXT_MESSAGE_APP', 'TEXT_MESSAGE')
                            and str(packet['timestamp'])[:10] == today
                            and (not backend_filter or packet.get('backend') == backend_filter)):
                        messages_today += 1
                except Exception:
                    pass

            network_health = db.fetch_network_health(backend=backend_filter)
            if network_health.get('busiest_node'):
                network_health['busiest_node_name'] = orchestrator.resolve_node_name(
                    network_health['busiest_node'])

            body = dumps({
                'totalPackets': packet_count,
                'totalNodes': node_count,
                'messagesToday': messages_today,
                'portUsage': {port: count for port, count in port_usage},
                'hourlyData': {'hours': hours, 'packets': hourly_packets, 'messages': hourly_messages},
                'networkHealth': network_health,
            })
            cache.set(cache_key, body)
            return json_response(body)
        except Exception as e:
            return server_error('Reading statistics', e)

    # ── Export ────────────────────────────────────────────────

    _export_lock = threading.Lock()

    @app.route('/export')
    @require_auth
    def export_data_api():
        export_format = request.args.get('format', 'json')
        if export_format not in ('json', 'csv'):
            raise BadRequest("'format' must be json or csv")
        hours = int_arg('hours', 48, 1, 720)

        # Exports are heavy; one at a time is plenty.
        if not _export_lock.acquire(blocking=False):
            resp = jsonify({'success': False, 'error': 'Another export is in progress'})
            resp.status_code = 429
            resp.headers['Retry-After'] = '15'
            return resp
        # Page lazily through the window rather than fetchall it into memory: a
        # month of a busy mesh (raw blobs included) could otherwise OOM a Pi.
        rows = db.iter_packets(hours=hours)

        columns = ('timestamp', 'from_id', 'to_id', 'port_name', 'payload', 'backend', 'device_id', 'raw_packet')
        serializer = orchestrator._json_serializer

        def record(row):
            return {
                'timestamp': row[0],
                'from_id': row[1],
                'to_id': row[2],
                'port_name': row[3],
                'payload': row[4],
                'backend': (row[6] if len(row) > 6 else None) or 'meshtastic',
                'device_id': (row[7] if len(row) > 7 else '') or '',
                'raw_packet': decode_raw_packet(row[5]),
            }

        released = threading.Event()

        def release():
            if not released.is_set():
                released.set()
                _export_lock.release()

        def generate_json():
            try:
                yield '['
                first = True
                for row in rows:
                    try:
                        chunk = json.dumps(record(row), default=serializer)
                    except Exception:
                        continue
                    yield chunk if first else ',\n' + chunk
                    first = False
                yield ']\n'
            finally:
                release()

        def generate_csv():
            try:
                buf = io.StringIO()
                writer = csv.writer(buf)
                writer.writerow(columns)
                for i, row in enumerate(rows):
                    try:
                        rec = record(row)
                        rec['raw_packet'] = json.dumps(rec['raw_packet'], default=serializer)
                        writer.writerow([_csv_safe(rec[c]) for c in columns])
                    except Exception:
                        continue
                    if i % 200 == 199:
                        yield buf.getvalue()
                        buf.seek(0)
                        buf.truncate(0)
                yield buf.getvalue()
            finally:
                release()

        stamp = datetime.now().strftime('%Y%m%d-%H%M')
        if export_format == 'json':
            response = Response(generate_json(), mimetype='application/json')
        else:
            response = Response(generate_csv(), mimetype='text/csv')
        response.headers['Content-Disposition'] = f'attachment; filename=meshconsole-{stamp}.{export_format}'
        response.headers['Cache-Control'] = 'no-store'
        response.call_on_close(release)
        return response

    # ── Server-Sent Events ────────────────────────────────────

    sse_per_ip = max(1, cfg_int('Web', 'sse_max_per_ip', 8))
    _sse_lock = threading.Lock()
    _sse_by_ip: dict = {}

    @app.route('/stream')
    def sse_stream():
        """Live packet notifications.

        A connection lasts 60 seconds (the browser reconnects by itself) so
        a parked client can never hold a server thread for long.
        """
        ip = client_ip()
        # A loopback peer is a local user or a reverse proxy in front of
        # everyone: a per-address cap would throttle all clients at once.
        counted = not _is_loopback(ip)

        def busy(message):
            resp = jsonify({'success': False, 'error': message})
            resp.status_code = 503
            resp.headers['Retry-After'] = '15'
            return resp

        if counted:
            with _sse_lock:
                if _sse_by_ip.get(ip, 0) >= sse_per_ip:
                    return busy('Too many live connections from this address')
                _sse_by_ip[ip] = _sse_by_ip.get(ip, 0) + 1

        q = orchestrator.subscribe_sse()
        done = threading.Event()

        def finish():
            if done.is_set():
                return
            done.set()
            if q is not None:
                orchestrator.unsubscribe_sse(q)
            if counted:
                with _sse_lock:
                    remaining = _sse_by_ip.get(ip, 1) - 1
                    if remaining > 0:
                        _sse_by_ip[ip] = remaining
                    else:
                        _sse_by_ip.pop(ip, None)

        if q is None:
            finish()
            return busy('Too many live connections')

        hide_dm = not is_authenticated()

        def generate():
            start = time.time()
            try:
                # Something straight away, so the browser sees the stream open.
                yield ": connected\n\n"
                while time.time() - start < 60:
                    try:
                        msg = q.get(timeout=10)
                    except Exception:
                        yield ": heartbeat\n\n"
                        continue
                    if isinstance(msg, dict) and 'dm' in msg:
                        if msg['dm'] and hide_dm:
                            continue
                        msg = {k: v for k, v in msg.items() if k != 'dm'}
                    yield f"data: {json.dumps(msg, default=str)}\n\n"
            except GeneratorExit:
                pass
            finally:
                finish()

        response = Response(generate(), mimetype='text/event-stream',
                            headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})
        response.call_on_close(finish)
        return response

    # ── Mesh Cinema ───────────────────────────────────────────

    def _parse_ts(name, default):
        raw = (request.args.get(name) or '').strip()
        if not raw:
            return default
        try:
            value = datetime.fromisoformat(raw.replace('Z', '+00:00'))
        except ValueError:
            raise BadRequest(f"'{name}' must be an ISO-8601 timestamp")
        if value.tzinfo is not None:
            # Stored timestamps are server-local and naive
            value = value.astimezone().replace(tzinfo=None)
        return value

    @app.route('/cinema/window')
    def cinema_window():
        """Time-windowed packets and node positions for Mesh Cinema replay.

        Query: start, end (ISO-8601; default the last hour), max_packets
        (default 5000), backend.
        """
        now = datetime.now().replace(second=0, microsecond=0) + timedelta(minutes=1)
        start = _parse_ts('start', now - timedelta(hours=1))
        end = _parse_ts('end', now)
        if end < start:
            raise BadRequest("'end' is before 'start'")
        if end - start > timedelta(days=31):
            raise BadRequest('The window may span at most 31 days')
        max_packets = int_arg('max_packets', 5000, 1, 20000)
        backend_param = backend_arg()
        authed = is_authenticated()

        start_s, end_s = start.isoformat(), end.isoformat()
        cache_key = f"cinema:{start_s}:{end_s}:{max_packets}:{backend_param or '-'}:{int(authed)}"
        cached = cache.get(cache_key, ttl=15)
        if cached:
            return json_response(cached)
        try:
            params = [start_s, end_s]
            backend_clause = ''
            if backend_param:
                backend_clause = ' AND backend = ?'
                params.append(backend_param)
            sql = (f"SELECT timestamp, from_id, to_id, port_name, backend, raw_packet, rowid "
                   f"FROM packets WHERE timestamp >= ? AND timestamp <= ?{backend_clause} "
                   f"ORDER BY timestamp ASC LIMIT ?")
            reader = getattr(db, '_reader', None)
            if reader:
                with reader() as cur:
                    cur.execute(sql, (*params, max_packets + 1))
                    rows = cur.fetchall()
            else:
                with db.lock:
                    db.cursor.execute(sql, (*params, max_packets + 1))
                    rows = db.cursor.fetchall()

            truncated = len(rows) > max_packets
            rows = rows[:max_packets]

            nodes_out = []
            for n in db.fetch_nodes_live():
                if n['has_gps'] and usable(n['lat'], n['lon']):
                    nodes_out.append({
                        'full_key': n['full_key'],
                        'name': n['name'] or n['full_key'][:12],
                        'lat': n['lat'], 'lon': n['lon'],
                        'backend': n['backend'],
                        'hash_byte': n['hash_byte'],
                    })

            # A hop is placed only where the links seen on other paths say
            # which repeater it was, and a position only where radio could
            # have carried the packet there (see meshconsole.placement).  The
            # same goes for a MeshCore sender: from_lat and from_lon are the
            # whole answer, and a client must not look the position up itself.
            station = _station_point()
            station_xy = (station['lat'], station['lon']) if station else None
            own_hashes = None

            packets = []
            for ts, from_id, to_id, port_name, backend, raw, rowid in rows:
                addressing = {'port_name': port_name, 'to_id': to_id}
                if not authed and is_dm(addressing):
                    continue
                rp = None
                hops = []
                from_coord = None
                if backend == 'meshcore':
                    rp = decode_raw_packet(raw)
                    if not isinstance(rp, dict):
                        rp = {}
                    path_hex = rp.get('path', '')
                    hash_size = path_hash_size(rp)
                    if not isinstance(path_hex, str) or len(path_hex) < 2 * hash_size:
                        path_hex = ''
                    sender_key = ''
                    if isinstance(from_id, str) and from_id.startswith('mc:') and len(from_id) >= 15:
                        sender_key = from_id[3:15].lower()
                    placed, from_coord = place(path_solver, path_hex, hash_size, sender_key, station_xy,
                                               travelled=is_travelled(rp))
                    hops = [dict(hop, confidence=1.0 if hop['node_id'] else 0) for hop in placed]

                # Message text only for the ports the DM rule knows about, so a
                # signed-out client gets it for nothing but a message that rule
                # positively classes as public (broadcast or channel).
                text = None
                if port_name in _DM_TEXT_PORTS and (authed or not is_dm(addressing)):
                    if rp is None:
                        rp = decode_raw_packet(raw)
                    if isinstance(rp, dict):
                        decoded = rp.get('decoded') if isinstance(rp.get('decoded'), dict) else {}
                        candidate = rp.get('text') or decoded.get('text')
                        if isinstance(candidate, str) and candidate:
                            text = candidate[:240]

                packets.append({
                    'id': rowid,
                    'ts': ts,
                    'from_id': from_id,
                    'to_id': to_id,
                    'port_name': port_name,
                    'backend': backend,
                    'hops': hops,
                    'from_lat': from_coord[0] if from_coord else None,
                    'from_lon': from_coord[1] if from_coord else None,
                })
                if text:
                    packets[-1]['text'] = text
                if backend == 'meshcore' and port_name == 'GRP_TXT':
                    # A channel message as the radio overheard it: say who and
                    # what where the channel can be read, and otherwise that
                    # it is encrypted, not who it is "from" in the database.
                    if own_hashes is None:
                        learn_channel_names()
                        own_keys = own_channel_keys()
                        own_hashes = {derive_hash(k) for k in own_keys}
                    payload = rp.get('pkt_payload')
                    said = decode_group(payload, channel_book, text_only=True)
                    channel_hash = group_channel_hash(payload) or ''
                    if said and said.get('text'):
                        packets[-1].update(channel=said['channel_name'], said_by=group_sender(said['text']),
                                           text=said['text'][:240])
                    elif channel_hash and channel_hash in own_hashes:
                        # On a channel a radio here is on: the message the
                        # radio delivered is in the window too, with its text.
                        packets[-1]['own_copy'] = True
                    else:
                        packets[-1].update(encrypted=True, channel_id=channel_hash)

            body = dumps({
                'start': start_s,
                'end': end_s,
                'nodes': nodes_out,
                'packets': packets,
                'truncated': truncated,
            })
            cache.set(cache_key, body)
            return json_response(body)
        except Exception as e:
            return server_error('Loading the replay window', e, nodes=[], packets=[])

    return app
