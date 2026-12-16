"""
MeshConsole Database Handler
----------------------------
Thread-safe SQLite storage for packets, messages, route adjacency and the
materialised ``nodes_live`` table.

Concurrency model (v4.0.0):

* One **writer** connection (``self.conn`` / ``self.cursor``) guarded by
  ``self.lock``.  Every write goes through it, one commit per statement.
* A small pool of **read-only** connections for queries.  The database runs
  in WAL mode, so readers never wait for the writer and never hold
  ``self.lock`` — a slow web query can no longer stall packet ingest.
  ``:memory:`` databases cannot be shared between connections, so they fall
  back to the writer connection under the lock.
* Retention runs in a background thread and deletes in small batches so the
  writer lock is only ever held for a few milliseconds at a time.

Author: M9WAV
License: MIT
"""

import json
import logging
import os
import queue
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Optional
from urllib.parse import quote as _url_quote

from meshconsole.regions import scope_of

logger = logging.getLogger(__name__)


# zstd frame magic — first 4 bytes of every zstd-compressed blob.
# Used to distinguish compressed BLOB raw_packet rows from legacy JSON TEXT.
_ZSTD_MAGIC = b'\x28\xb5\x2f\xfd'

try:
    import zstandard as _zstd
    ZSTD_AVAILABLE = True
except ImportError:
    _zstd = None
    ZSTD_AVAILABLE = False
    logger.info("zstandard not installed — raw_packet storage stays uncompressed")

# zstandard (de)compressor objects are NOT thread-safe: sharing one between
# threads corrupts its internal context and segfaults the interpreter.  Each
# thread therefore gets its own lazily-created pair.
_zstd_local = threading.local()


def _compressor():
    c = getattr(_zstd_local, 'compressor', None)
    if c is None:
        c = _zstd_local.compressor = _zstd.ZstdCompressor(level=3)
    return c


def _decompressor():
    d = getattr(_zstd_local, 'decompressor', None)
    if d is None:
        d = _zstd_local.decompressor = _zstd.ZstdDecompressor()
    return d


# Hard ceiling for any caller-supplied row limit.
MAX_QUERY_LIMIT = 5000

_TEXT_PORTS = ('TEXT_MESSAGE', 'TEXT_MESSAGE_APP')
_NODEINFO_PORTS = ('NODEINFO', 'NODEINFO_APP')
_POSITION_PORTS = ('POSITION', 'POSITION_APP')
_TELEMETRY_PORTS = ('TELEMETRY', 'TELEMETRY_APP')
_BROADCAST_IDS = ('', '^all', 'broadcast', 'all')

# Ports whose newest row per sender is never pruned: the node list, the map
# and name lookups are all derived from them.
KEEP_LATEST_PORTS = _NODEINFO_PORTS + _POSITION_PORTS

# SQL form of ``is_dm_packet`` (kept in sync with it).
_DM_SQL = (
    "(port_name IN ('TEXT_MESSAGE','TEXT_MESSAGE_APP') "
    "AND to_id IS NOT NULL "
    "AND to_id NOT IN ('', '^all', 'broadcast', 'all') "
    "AND to_id NOT LIKE 'channel:%')"
)


def is_dm_packet(packet, local_ids=()) -> bool:
    """True when ``packet`` (a packet dict) is a direct text message.

    A direct message is a text packet addressed to a specific node rather
    than to a broadcast address or a channel.  This is the single predicate
    used for hiding private messages from unauthenticated views; the same
    rule applies to both backends.

    ``local_ids`` is accepted for call-site symmetry but deliberately does
    not narrow the result: a directed message overheard between two other
    nodes is just as private as one addressed to us.
    """
    if not isinstance(packet, dict):
        return False
    if packet.get('port_name') not in _TEXT_PORTS:
        return False
    to_id = packet.get('to_id')
    if not to_id or not isinstance(to_id, str):
        return False
    if to_id in _BROADCAST_IDS or to_id.startswith('channel:'):
        return False
    return True


def clamp_limit(limit, default=1000, maximum=MAX_QUERY_LIMIT) -> int:
    """Coerce a caller-supplied row limit into ``1..maximum``."""
    try:
        limit = int(limit)
    except (TypeError, ValueError):
        return default
    if limit < 1:
        return default if limit < 0 else 1
    return min(limit, maximum)


def _cutoff_iso(hours: float) -> str:
    """ISO timestamp ``hours`` ago, in the same local-time ISO format packets
    are stored with, so it compares correctly against the timestamp column
    (SQLite's ``datetime('now')`` is UTC and space-separated — neither matches).
    """
    return (datetime.now() - timedelta(hours=hours)).isoformat()


def encode_raw_packet(raw_packet) -> 'str | bytes':
    """Serialise a raw_packet dict for DB storage.

    Returns zstd-compressed BLOB when zstandard is available, else JSON TEXT
    so old deployments without the dependency keep working. Compressed blobs
    start with the zstd magic ``28 b5 2f fd`` so readers can detect them.
    """
    payload = json.dumps(raw_packet, default=str)
    if ZSTD_AVAILABLE:
        return _compressor().compress(payload.encode('utf-8'))
    return payload


def decode_raw_packet(stored) -> dict:
    """Reverse ``encode_raw_packet`` — works on TEXT, BLOB, or pre-decoded dict.

    Detects compressed blobs by the zstd magic bytes so legacy JSON-TEXT rows
    still decode without a migration step.  Safe to call from any thread.
    """
    if stored is None or stored == '':
        return {}
    if isinstance(stored, dict):
        return stored
    if isinstance(stored, (bytes, bytearray, memoryview)):
        b = bytes(stored)
        if b[:4] == _ZSTD_MAGIC:
            if not ZSTD_AVAILABLE:
                logger.warning("zstd-compressed packet found but zstandard is not installed")
                return {}
            try:
                b = _decompressor().decompress(b)
            except Exception as e:
                logger.debug("Corrupt zstd frame in raw_packet: %s", e)
                return {}
        try:
            result = json.loads(b.decode('utf-8'))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return {}
        return result if isinstance(result, dict) else {}
    if isinstance(stored, str):
        try:
            result = json.loads(stored)
        except json.JSONDecodeError:
            return {}
        return result if isinstance(result, dict) else {}
    return {}


def _num(value):
    """Return ``value`` as a float/int, or None when it is not numeric."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value
    return None


def _row_to_packet(row) -> dict:
    """Build the web-facing packet dict from a ``packets`` row
    ``(timestamp, from_id, to_id, port_name, payload, raw_packet, backend, device_id)``,
    optionally followed by the row id.
    """
    raw_packet = decode_raw_packet(row[5])
    pkt_backend = (row[6] if len(row) > 6 else None) or 'meshtastic'
    port = row[3]

    if pkt_backend == 'meshcore':
        from_name = raw_packet.get('adv_name', '') or raw_packet.get('name', '') or row[1]
        to_name = row[2]
        pkt_snr = raw_packet.get('snr') if raw_packet.get('snr') is not None else 'N/A'
        pkt_rssi = raw_packet.get('rssi') if raw_packet.get('rssi') is not None else 'N/A'
        pkt_hop_limit = raw_packet.get('path_len', 'N/A')
    else:
        from_name = raw_packet.get('fromId', row[1])
        to_name = raw_packet.get('toId', row[2])
        pkt_snr = raw_packet.get('rxSnr', 'N/A')
        pkt_rssi = raw_packet.get('rxRssi', 'N/A')
        pkt_hop_limit = raw_packet.get('hopLimit', 'N/A')

    packet = {
        'timestamp': row[0],
        'from_id': row[1],
        'to_id': row[2],
        'port_name': port,
        'payload': row[4],
        'raw_packet': raw_packet,
        'from_name': from_name,
        'to_name': to_name,
        'rssi': pkt_rssi,
        'snr': pkt_snr,
        'hop_limit': pkt_hop_limit,
        'backend': pkt_backend,
        'device_id': (row[7] if len(row) > 7 else '') or '',
    }
    if len(row) > 8 and row[8] is not None:
        packet['id'] = row[8]      # packets.rowid: stable id for this packet
    decoded = raw_packet.get('decoded') or {}
    if not isinstance(decoded, dict):
        decoded = {}

    if port == 'TEXT_MESSAGE_APP':
        packet['message'] = decoded.get('text', '')
    elif port == 'TEXT_MESSAGE':
        # MeshCore text messages store text directly in raw_packet
        packet['message'] = raw_packet.get('text', '') or decoded.get('text', '')
    elif port in _POSITION_PORTS:
        pos = decoded.get('position') or {}
        packet['latitude'] = pos.get('latitude', pos.get('latitudeI', 0) / 1e7 if 'latitudeI' in pos else None)
        packet['longitude'] = pos.get('longitude', pos.get('longitudeI', 0) / 1e7 if 'longitudeI' in pos else None)
        packet['altitude'] = pos.get('altitude', 0)
    elif port in _NODEINFO_PORTS and pkt_backend == 'meshcore':
        lat = raw_packet.get('adv_lat') or raw_packet.get('latitude')
        lon = raw_packet.get('adv_lon') or raw_packet.get('longitude')
        if lat and lon:
            packet['latitude'] = lat
            packet['longitude'] = lon
    elif port in _TELEMETRY_PORTS:
        if pkt_backend == 'meshcore':
            voltage_mv = raw_packet.get('voltage_mv', 0)
            packet['voltage'] = voltage_mv / 1000.0 if voltage_mv else None
        else:
            metrics = (decoded.get('telemetry') or {}).get('deviceMetrics') or {}
            packet['battery_level'] = metrics.get('batteryLevel')
            packet['voltage'] = metrics.get('voltage')
            packet['channel_util'] = metrics.get('channelUtilization')
            uptime = metrics.get('uptimeSeconds', 0) or 0
            packet['uptime_hours'] = uptime // 3600
            packet['uptime_minutes'] = (uptime % 3600) // 60
    return packet


_PACKET_COLS = 'timestamp, from_id, to_id, port_name, payload, raw_packet, backend, device_id'


# Sender IDs that stand for "no particular node": a channel, a broadcast, or
# overheard MeshCore traffic that does not name its sender ("mc:mesh").
PLACEHOLDER_NODE_IDS = frozenset({'mc:mesh', 'mc:unknown', 'channel', 'broadcast', 'self'})


class DatabaseHandler:
    """Handles database operations in a thread-safe manner."""

    # Maximum pooled read-only connections kept open.
    READ_POOL_SIZE = 8
    # Below this many packets, optional indexes are simply built at startup.
    _SMALL_DB_ROWS = 20000
    # Indexes that are valuable but too expensive to build synchronously on a
    # large existing database.  Built at startup on small DBs, otherwise by
    # the background maintenance thread.
    _LAZY_INDEXES = (
        ('idx_packets_from_ts', 'CREATE INDEX IF NOT EXISTS idx_packets_from_ts ON packets(from_id, timestamp DESC)'),
        ('idx_packets_to_ts', 'CREATE INDEX IF NOT EXISTS idx_packets_to_ts ON packets(to_id, timestamp DESC)'),
        ('idx_messages_to_ts', 'CREATE INDEX IF NOT EXISTS idx_messages_to_ts ON messages(to_id, timestamp DESC)'),
        # "Newest packets of this type": without it SQLite collects every row of
        # the type and sorts them, which takes seconds once a type holds a few
        # hundred thousand packets.
        ('idx_packets_port_ts', 'CREATE INDEX IF NOT EXISTS idx_packets_port_ts ON packets(port_name, timestamp DESC)'),
    )

    def __init__(self, db_file='meshtastic_messages.db'):
        self.db_file = db_file
        self.lock = threading.Lock()
        self._closed = False
        self._is_memory = (db_file == ':memory:' or str(db_file).startswith('file::memory:'))
        # Bumped whenever a message is stored; lets the web layer drop cached
        # chat answers the moment there is something new to show.
        self.messages_generation = 0
        self.group_generation = 0        # goes up with every group chat packet stored
        self.scoped_generation = 0       # ...and with every packet sent to one region

        # Read-connection pool
        self._read_pool: 'queue.LifoQueue[sqlite3.Connection]' = queue.LifoQueue()
        self._read_conns: list[sqlite3.Connection] = []
        self._read_pool_lock = threading.Lock()

        # Small TTL cache for whole-table aggregates
        self._agg_cache: dict = {}
        self._agg_cache_lock = threading.Lock()

        # Background maintenance / retention
        self._prune_thread = None
        self._prune_stop = threading.Event()
        self._maint_thread = None
        self._retention_settings: Optional[dict] = None
        self._last_prune_result: Optional[dict] = None

        self._setup_database()
        self._migrate_backend_column()
        self._migrate_device_id_column()
        self._setup_nodes_live()
        self._init_lazy_indexes()

    # ── Setup & migrations ────────────────────────────────────────

    def _setup_database(self):
        """Set up SQLite database for message and packet logging."""
        try:
            is_new = self._is_memory or not os.path.exists(self.db_file) \
                or os.path.getsize(self.db_file) == 0
            self.conn = sqlite3.connect(self.db_file, check_same_thread=False, timeout=30)
            if is_new:
                # auto_vacuum can only be chosen before the first table exists.
                # Existing databases keep whatever they have until compact().
                self.conn.execute('PRAGMA auto_vacuum=INCREMENTAL')
            self.conn.execute('PRAGMA journal_mode=WAL')
            self.conn.execute('PRAGMA synchronous=NORMAL')
            self.cursor = self.conn.cursor()

            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS messages (
                    timestamp TEXT,
                    from_id TEXT,
                    to_id TEXT,
                    port_name TEXT,
                    message TEXT
                )
            ''')

            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS packets (
                    timestamp TEXT,
                    from_id TEXT,
                    to_id TEXT,
                    port_name TEXT,
                    payload TEXT,
                    raw_packet TEXT
                )
            ''')

            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_packets_from_id ON packets(from_id)')
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_packets_to_id ON packets(to_id)')
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_packets_port_name ON packets(port_name)')
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_packets_timestamp ON packets(timestamp DESC)')

            # Route adjacency learning table (v3.3.0)
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS route_adjacency (
                    node_hash TEXT NOT NULL,
                    neighbor_hash TEXT NOT NULL,
                    node_candidate TEXT NOT NULL,
                    count INTEGER DEFAULT 1,
                    last_seen TEXT,
                    PRIMARY KEY (node_hash, neighbor_hash, node_candidate)
                )
            ''')
            self.cursor.execute(
                'CREATE INDEX IF NOT EXISTS idx_route_adj_lookup '
                'ON route_adjacency(node_hash, neighbor_hash)'
            )

            # Channel names learned from channel chat (see ChannelBook.learn).
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS channel_names (
                    name TEXT PRIMARY KEY,
                    first_seen TEXT,
                    last_seen TEXT
                )
            ''')

            # One repeater seen handing a packet to the next, counted from
            # paths that name their hops in full (see path_solver).  ``down``
            # is '@station' for a repeater this station hears directly.
            # ``path_links`` held the same without the direction (4.9, 4.10);
            # everything in it is read again from stored traffic.
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS path_steps (
                    up TEXT NOT NULL,
                    down TEXT NOT NULL,
                    count INTEGER DEFAULT 1,
                    last_seen TEXT,
                    PRIMARY KEY (up, down)
                )
            ''')
            self.cursor.execute('DROP TABLE IF EXISTS path_links')

            # When each repeater was last seen passing a packet on: named on
            # a path by two or three bytes that no other known node shares
            # (see path_solver).  ``before`` is the newest sighting on an
            # earlier day than ``last_seen``; ``wide`` the newest by three
            # bytes.  A repeater at work is seen this way far more often than
            # its own announcements are heard.
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS relay_seen (
                    key TEXT PRIMARY KEY,
                    last_seen TEXT,
                    before TEXT,
                    wide TEXT
                )
            ''')

            # The hours each node was heard in (see meshconsole.quiet): a
            # packet of its own, or a packet it passed on.  ``how`` says
            # which.  Rows whose id starts with '@' are the station's own:
            # the hours it was listening to a network, and how much stored
            # traffic has been read into the table.
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS node_hours (
                    node_id TEXT NOT NULL,
                    hour INTEGER NOT NULL,
                    how INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (node_id, hour)
                ) WITHOUT ROWID
            ''')

            # What nearby repeaters answered when asked which regions they
            # pass on (see meshconsole.regions), one row for each repeater and
            # station radio that asked; and when each radio last asked.
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS region_carriers (
                    repeater TEXT NOT NULL,
                    device_id TEXT NOT NULL,
                    regions TEXT,
                    unscoped INTEGER DEFAULT 0,
                    snr REAL,
                    snr_there REAL,
                    note TEXT,
                    asked_at TEXT,
                    answered_at TEXT,
                    PRIMARY KEY (repeater, device_id)
                )
            ''')
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS region_asks (
                    device_id TEXT PRIMARY KEY,
                    asked_at TEXT,
                    found INTEGER DEFAULT 0,
                    note TEXT
                )
            ''')

            # Which stored packets were sent to one region: the packet's row
            # and when it was heard, noted as each arrives so they can be read
            # back without going through everything else.  Row 0 says that the
            # packets stored before this table existed have been gone through.
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS scoped_packets (
                    packet_id INTEGER PRIMARY KEY,
                    timestamp TEXT NOT NULL
                )
            ''')
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_scoped_packets_time ON scoped_packets(timestamp)')

            # Message indexes for conversation queries (v3.8.0)
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_messages_conv ON messages(from_id, to_id, timestamp DESC)')
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(timestamp DESC)')

            self.conn.commit()
            logger.info("Database initialized.")
        except sqlite3.Error as e:
            logger.error(f"Database error: {e}")
            raise RuntimeError("Failed to initialize the database.") from e

    def _table_columns(self, table: str) -> list[str]:
        self.cursor.execute(f"PRAGMA table_info({table})")
        return [row[1] for row in self.cursor.fetchall()]

    def _migrate_backend_column(self):
        """Add backend column to tables if missing (v3.0 migration).

        A failed migration is fatal: carrying on would make every later
        INSERT fail and silently drop all traffic.
        """
        try:
            if 'backend' not in self._table_columns('packets'):
                logger.info("Migrating database: adding backend column to packets table")
                self.cursor.execute("ALTER TABLE packets ADD COLUMN backend TEXT DEFAULT 'meshtastic'")
                self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_packets_backend ON packets(backend)')
                self.conn.commit()

            if 'backend' not in self._table_columns('messages'):
                logger.info("Migrating database: adding backend column to messages table")
                self.cursor.execute("ALTER TABLE messages ADD COLUMN backend TEXT DEFAULT 'meshtastic'")
                self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_messages_backend ON messages(backend)')
                self.conn.commit()

            # Composite indexes for common query patterns (v3.9.0 perf)
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_packets_port_from_ts ON packets(port_name, from_id, timestamp DESC)')
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_packets_backend_ts ON packets(backend, timestamp DESC)')
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_messages_to_id ON messages(to_id)')
            self.conn.commit()
        except sqlite3.Error as e:
            logger.error(f"Database migration error: {e}")
            raise RuntimeError(f"Database migration failed (backend column): {e}") from e

    def _migrate_device_id_column(self):
        """Add device_id column to tables if missing (v3.2.0 migration)."""
        try:
            if 'device_id' not in self._table_columns('packets'):
                logger.info("Migrating database: adding device_id column to packets table")
                self.cursor.execute("ALTER TABLE packets ADD COLUMN device_id TEXT DEFAULT ''")
                self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_packets_device_id ON packets(device_id)')
                self.conn.commit()

            if 'device_id' not in self._table_columns('messages'):
                logger.info("Migrating database: adding device_id column to messages table")
                self.cursor.execute("ALTER TABLE messages ADD COLUMN device_id TEXT DEFAULT ''")
                self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_messages_device_id ON messages(device_id)')
                self.conn.commit()
        except sqlite3.Error as e:
            logger.error(f"Database device_id migration error: {e}")
            raise RuntimeError(f"Database migration failed (device_id column): {e}") from e

    def _setup_nodes_live(self):
        """Materialised per-node summary table (v3.15.0).

        Holds one row per (full_key, backend) pair, updated incrementally by
        the orchestrator on every NODEINFO arrival, so node lookups are
        O(nodes) instead of O(packets).
        """
        try:
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS nodes_live (
                    full_key TEXT NOT NULL,
                    backend TEXT NOT NULL,
                    name TEXT,
                    hash_byte TEXT,
                    lat REAL,
                    lon REAL,
                    has_gps INTEGER DEFAULT 0,
                    nodeinfo_count INTEGER DEFAULT 0,
                    min_path_len INTEGER,
                    last_seen TEXT,
                    PRIMARY KEY (full_key, backend)
                )
            ''')
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_nodes_live_hash ON nodes_live(hash_byte, backend)')
            self.cursor.execute('CREATE INDEX IF NOT EXISTS idx_nodes_live_last_seen ON nodes_live(last_seen DESC)')
            self.conn.commit()
        except sqlite3.Error as e:
            logger.error(f"nodes_live setup error: {e}")
            raise RuntimeError(f"Failed to create nodes_live table: {e}") from e

    # ── Lazy indexes / maintenance ────────────────────────────────

    def _missing_lazy_indexes(self) -> list[tuple[str, str]]:
        with self.lock:
            self.cursor.execute("SELECT name FROM sqlite_master WHERE type='index'")
            existing = {r[0] for r in self.cursor.fetchall()}
        return [(n, sql) for n, sql in self._LAZY_INDEXES if n not in existing]

    def _init_lazy_indexes(self):
        """Build the optional indexes now if the DB is small; otherwise hand
        them to a one-shot background thread so startup stays instant."""
        try:
            missing = self._missing_lazy_indexes()
            if not missing:
                return
            with self.lock:
                self.cursor.execute('SELECT MAX(rowid) FROM packets')
                approx_rows = self.cursor.fetchone()[0] or 0
            if approx_rows <= self._SMALL_DB_ROWS:
                self.ensure_lazy_indexes()
                return
        except sqlite3.Error as e:
            logger.warning(f"Lazy index check failed: {e}")
            return

        def _later():
            # Let the service come up and start ingesting first.
            if self._prune_stop.wait(45):
                return
            self.ensure_lazy_indexes()

        self._maint_thread = threading.Thread(target=_later, daemon=True, name='db-maintenance')
        self._maint_thread.start()

    def ensure_lazy_indexes(self) -> list[str]:
        """Create any optional index that does not exist yet.

        Each index is built in its own short critical section.  On a large
        database a single build can hold the writer lock for several seconds
        (once, ever); reads on the pooled connections are unaffected.
        Returns the names of the indexes created.
        """
        created = []
        try:
            missing = self._missing_lazy_indexes()
        except sqlite3.Error as e:
            logger.warning(f"Lazy index check failed: {e}")
            return created
        for name, sql in missing:
            if self._closed or self._prune_stop.is_set():
                break
            t0 = time.time()
            with self.lock:
                if self._closed:
                    break
                self._building_index = True
                try:
                    self.cursor.execute(sql)
                    self.conn.commit()
                    created.append(name)
                except sqlite3.Error as e:
                    if self._prune_stop.is_set():
                        # Interrupted by shutdown: the build rolls back and is
                        # simply retried on the next start.
                        logger.info(f"Index build {name} interrupted by shutdown")
                        break
                    logger.warning(f"Could not create index {name}: {e}")
                    continue
                finally:
                    self._building_index = False
            elapsed = time.time() - t0
            if elapsed > 1:
                logger.info(f"Built index {name} in {elapsed:.1f}s")
        return created

    # ── Read connections ──────────────────────────────────────────

    def _open_read_conn(self) -> sqlite3.Connection:
        uri = 'file:' + _url_quote(os.path.abspath(self.db_file)) + '?mode=ro'
        conn = sqlite3.connect(uri, uri=True, check_same_thread=False, timeout=30)
        conn.execute('PRAGMA query_only=1')
        return conn

    def _acquire_read_conn(self) -> sqlite3.Connection:
        try:
            return self._read_pool.get_nowait()
        except queue.Empty:
            pass
        with self._read_pool_lock:
            if self._closed:
                raise sqlite3.ProgrammingError("database is closed")
            if len(self._read_conns) < self.READ_POOL_SIZE:
                conn = self._open_read_conn()
                self._read_conns.append(conn)
                return conn
        # Pool exhausted: wait for a connection to be returned.
        try:
            return self._read_pool.get(timeout=30)
        except queue.Empty:
            raise sqlite3.OperationalError("timed out waiting for a read connection")

    @contextmanager
    def _reader(self):
        """Yield a cursor for read-only queries.

        File databases get a pooled read-only connection (no lock, WAL
        snapshot isolation).  In-memory databases share the writer connection
        under ``self.lock``.  Do not nest ``_reader()`` blocks.
        """
        if self._is_memory:
            with self.lock:
                yield self.cursor
            return
        conn = self._acquire_read_conn()
        cur = conn.cursor()
        try:
            yield cur
        finally:
            try:
                cur.close()
            except sqlite3.Error:
                pass
            if self._closed:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            else:
                self._read_pool.put(conn)

    def _cached(self, key, ttl: float, compute):
        """Tiny TTL cache for expensive whole-table aggregates.

        Results are only cached when computing them was slow (>50 ms), so
        small databases always see exact, current numbers.
        """
        now = time.time()
        with self._agg_cache_lock:
            hit = self._agg_cache.get(key)
            if hit and now - hit[0] < ttl:
                return hit[1]
        t0 = time.perf_counter()
        value = compute()
        if time.perf_counter() - t0 < 0.05:
            # Cheap on this database — always serve fresh numbers.
            return value
        with self._agg_cache_lock:
            self._agg_cache[key] = (now, value)
            if len(self._agg_cache) > 64:
                for k in sorted(self._agg_cache, key=lambda k: self._agg_cache[k][0])[:16]:
                    self._agg_cache.pop(k, None)
        return value

    # ── nodes_live ────────────────────────────────────────────────

    def upsert_node(self, full_key: str, backend: str, name: str = '',
                    lat: float | None = None, lon: float | None = None,
                    timestamp: str | None = None, path_len: int | None = None):
        """Record/update a NODEINFO observation in nodes_live.

        Increments ``nodeinfo_count`` on each call. ``min_path_len`` only
        decreases — the closest the node has ever been heard from. ``has_gps``
        flips to 1 the first time we see plausible non-zero coords; it doesn't
        revert on a later 0,0 broadcast (which we treat as missing GPS, not
        deliberate teleportation to the Atlantic).
        """
        if not full_key:
            return
        full_key = full_key.lower()
        hash_byte = full_key[:2]
        ts = timestamp or datetime.now().isoformat()
        try:
            has_gps = int(
                lat is not None and lon is not None
                and abs(float(lat)) > 0.01 and abs(float(lon)) > 0.01
            )
        except (TypeError, ValueError):
            has_gps = 0
        with self.lock:
            try:
                self.cursor.execute(
                    'SELECT name, lat, lon, has_gps, nodeinfo_count, min_path_len FROM nodes_live WHERE full_key=? AND backend=?',
                    (full_key, backend),
                )
                row = self.cursor.fetchone()
                if row:
                    new_name = name or row[0] or ''
                    new_lat = lat if has_gps else row[1]
                    new_lon = lon if has_gps else row[2]
                    new_has_gps = max(int(row[3] or 0), has_gps)
                    new_count = (row[4] or 0) + 1
                    new_min_path = (
                        path_len if row[5] is None
                        else min(row[5], path_len) if path_len is not None
                        else row[5]
                    )
                    self.cursor.execute(
                        'UPDATE nodes_live SET name=?, lat=?, lon=?, has_gps=?, '
                        'nodeinfo_count=?, min_path_len=?, last_seen=? '
                        'WHERE full_key=? AND backend=?',
                        (new_name, new_lat, new_lon, new_has_gps,
                         new_count, new_min_path, ts, full_key, backend),
                    )
                else:
                    self.cursor.execute(
                        'INSERT INTO nodes_live (full_key, backend, name, hash_byte, lat, lon, '
                        'has_gps, nodeinfo_count, min_path_len, last_seen) '
                        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                        (full_key, backend, name, hash_byte,
                         lat if has_gps else None, lon if has_gps else None,
                         has_gps, 1, path_len, ts),
                    )
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"upsert_node error: {e}")

    def fetch_nodes_live(self, backend: str | None = None) -> list[dict]:
        """Return all rows from nodes_live, optionally filtered by backend."""
        sql = ('SELECT full_key, backend, name, hash_byte, lat, lon, has_gps, '
               'nodeinfo_count, min_path_len, last_seen FROM nodes_live')
        try:
            with self._reader() as cur:
                if backend:
                    cur.execute(sql + ' WHERE backend=?', (backend,))
                else:
                    cur.execute(sql)
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"fetch_nodes_live error: {e}")
            return []
        return [
            {
                'full_key': r[0], 'backend': r[1], 'name': r[2] or '',
                'hash_byte': r[3] or '', 'lat': r[4], 'lon': r[5],
                'has_gps': bool(r[6]), 'nodeinfo_count': r[7] or 0,
                'min_path_len': r[8], 'last_seen': r[9] or '',
            }
            for r in rows
        ]

    def backfill_nodes_live(self) -> int:
        """One-shot backfill from existing packets — runs once at startup if
        the table is empty so existing deployments don't have to wait for
        new NODEINFO arrivals to populate it.

        Returns the number of distinct nodes seeded.
        """
        try:
            with self._reader() as cur:
                cur.execute('SELECT 1 FROM nodes_live LIMIT 1')
                if cur.fetchone():
                    return 0
                cur.execute(
                    "SELECT raw_packet, MAX(timestamp), backend, COUNT(*) "
                    "FROM packets WHERE port_name IN ('NODEINFO','NODEINFO_APP') "
                    "GROUP BY from_id, backend"
                )
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"backfill_nodes_live: query failed: {e}")
            return 0

        seeded = 0
        for raw, latest_ts, backend, count in rows:
            try:
                rp = decode_raw_packet(raw)
                full_key = (rp.get('public_key') or rp.get('adv_key') or '').lower()
                if not full_key:
                    continue
                lat = rp.get('adv_lat') or rp.get('latitude')
                lon = rp.get('adv_lon') or rp.get('longitude')
                self.upsert_node(
                    full_key=full_key,
                    backend=backend or 'meshcore',
                    name=rp.get('adv_name') or rp.get('name') or '',
                    lat=lat, lon=lon,
                    timestamp=latest_ts,
                    path_len=rp.get('path_len'),
                )
                # backfill records each row as if it were a single observation;
                # bump count to reflect aggregate
                if count and count > 1:
                    with self.lock:
                        try:
                            self.cursor.execute(
                                'UPDATE nodes_live SET nodeinfo_count=? '
                                'WHERE full_key=? AND backend=?',
                                (count, full_key, backend or 'meshcore'),
                            )
                            self.conn.commit()
                        except sqlite3.Error:
                            pass
                seeded += 1
            except Exception:
                continue
        if seeded:
            logger.info(f"backfill_nodes_live: seeded {seeded} nodes from packets history")
        return seeded

    # ── Retention ─────────────────────────────────────────────────

    def _pragma_int(self, name: str) -> int:
        """Read an integer PRAGMA on the writer connection (caller holds lock)."""
        row = self.conn.execute(f'PRAGMA {name}').fetchone()
        return int(row[0]) if row and row[0] is not None else 0

    def db_used_bytes(self) -> int:
        """Bytes occupied by live data: (page_count - freelist_count) * page_size."""
        with self.lock:
            return (self._pragma_int('page_count') - self._pragma_int('freelist_count')) \
                * self._pragma_int('page_size')

    def _build_keep_set(self) -> set:
        """Newest (port_name, from_id, timestamp) per node for the ports the
        node list and map are derived from.  Covering-index scan."""
        placeholders = ','.join('?' * len(KEEP_LATEST_PORTS))
        with self._reader() as cur:
            cur.execute(
                f'SELECT port_name, from_id, MAX(timestamp) FROM packets '
                f'WHERE port_name IN ({placeholders}) GROUP BY port_name, from_id',
                KEEP_LATEST_PORTS,
            )
            return {(r[0], r[1], r[2]) for r in cur.fetchall()}

    def _prune_batch(self, resume_ts: str, cutoff: str, keep: set, batch_rows: int):
        """Delete one batch of packets older than ``cutoff``.

        ``resume_ts`` is the last timestamp already processed, so rows that
        were kept are never rescanned.  A batch always ends on a timestamp
        boundary (any further rows sharing the final timestamp are pulled
        in), which keeps the scan a plain index range walk with no sort.
        Returns ``(deleted, kept, next_resume_ts)``; ``next_resume_ts`` is
        None when nothing is left before the cutoff.
        """
        with self.lock:
            if self._closed:
                return 0, 0, None
            self.cursor.execute(
                'SELECT rowid, timestamp, port_name, from_id FROM packets '
                'WHERE timestamp > ? AND timestamp < ? ORDER BY timestamp LIMIT ?',
                (resume_ts, cutoff, batch_rows),
            )
            rows = self.cursor.fetchall()
            if not rows:
                return 0, 0, None
            more = len(rows) >= batch_rows
            last_ts = rows[-1][1]
            if more:
                seen = {r[0] for r in rows}
                self.cursor.execute(
                    'SELECT rowid, timestamp, port_name, from_id FROM packets WHERE timestamp = ?',
                    (last_ts,),
                )
                rows.extend(r for r in self.cursor.fetchall() if r[0] not in seen)
            doomed = [(r[0],) for r in rows if (r[2], r[3], r[1]) not in keep]
            if doomed:
                self.cursor.executemany('DELETE FROM packets WHERE rowid = ?', doomed)
                self.conn.commit()
        return len(doomed), len(rows) - len(doomed), (last_ts if more else None)

    def _prune_until(self, cutoff: str, keep: set, batch_rows: int, pause_s: float,
                     stop: threading.Event, stats: dict) -> None:
        resume = ''
        while resume is not None and not stop.is_set() and not self._closed:
            t0 = time.perf_counter()
            deleted, kept, resume = self._prune_batch(resume, cutoff, keep, batch_rows)
            lock_ms = (time.perf_counter() - t0) * 1000
            stats['deleted'] += deleted
            stats['batches'] += 1
            stats['max_lock_ms'] = max(stats['max_lock_ms'], lock_ms)
            stats['_kept_seen'] = stats.get('_kept_seen', 0) + kept
            if resume is not None and pause_s > 0 and stop.wait(pause_s):
                break

    def prune_packets(self, max_age_days: float, max_db_size_mb: float = 0, batch_rows: int = 500,
                      pause_s: float = 0.2, stop: 'threading.Event | None' = None,
                      min_keep_hours: float = 24) -> dict:
        """Delete old packets in small batches.

        * ``max_age_days`` > 0 removes packets older than that many days.
        * ``max_db_size_mb`` > 0 additionally removes the oldest packets, a
          day at a time, until live data fits in 90% of the cap — but never
          anything newer than ``min_keep_hours``.

        The newest NODEINFO / POSITION packet of every node is always kept
        (they back the node list, map and name lookups), as are the
        ``messages``, ``nodes_live`` and ``route_adjacency`` tables.

        The writer lock is released between batches (and ``pause_s`` slept)
        so ingest and web requests are never blocked for long.

        Returns ``{'deleted', 'kept', 'batches', 'elapsed', 'max_lock_ms'}``.
        """
        stop = stop or self._prune_stop
        batch_rows = max(1, min(int(batch_rows or 500), 10000))
        stats = {'deleted': 0, 'kept': 0, 'batches': 0, 'elapsed': 0.0, 'max_lock_ms': 0.0}
        t_start = time.time()
        now = datetime.now()
        try:
            do_age = bool(max_age_days and max_age_days > 0)
            do_size = bool(max_db_size_mb and max_db_size_mb > 0)
            if not (do_age or do_size):
                return stats
            keep = self._build_keep_set()
            stats['kept'] = len(keep)

            if do_age:
                # Clamp: timedelta(days>~739k) underflows past datetime.min and
                # raises, which would abort the whole cycle (message pruning too).
                cutoff = (now - timedelta(days=min(max_age_days, 36500))).isoformat()
                self._prune_until(cutoff, keep, batch_rows, pause_s, stop, stats)

            if do_size and not stop.is_set():
                cap = int(max_db_size_mb * 1024 * 1024)
                target = int(cap * 0.9)
                hard_limit = now - timedelta(hours=max(0.0, min_keep_hours))
                if self.db_used_bytes() > cap:
                    with self._reader() as cur:
                        cur.execute('SELECT MIN(timestamp) FROM packets')
                        oldest = cur.fetchone()[0]
                    try:
                        cursor_dt = datetime.fromisoformat(oldest) if oldest else None
                    except ValueError:
                        cursor_dt = None
                    while cursor_dt is not None and not stop.is_set() \
                            and self.db_used_bytes() > target:
                        if cursor_dt >= hard_limit:
                            break
                        cursor_dt = min(cursor_dt + timedelta(days=1), hard_limit)
                        self._prune_until(cursor_dt.isoformat(), keep, batch_rows, pause_s, stop, stats)

            if stats['deleted']:
                with self._agg_cache_lock:
                    self._agg_cache.clear()
                with self.lock:
                    self.cursor.execute('DELETE FROM scoped_packets WHERE packet_id > 0 AND NOT EXISTS '
                                        '(SELECT 1 FROM packets p WHERE p.rowid = scoped_packets.packet_id)')
                    self.conn.commit()
                self._post_prune_maintenance(stop)
        except sqlite3.Error as e:
            logger.error(f"prune_packets failed: {e}")
            stats['error'] = str(e)
        stats.pop('_kept_seen', None)
        stats['elapsed'] = time.time() - t_start
        stats['max_lock_ms'] = round(stats['max_lock_ms'], 1)
        return stats

    def prune_messages(self, max_age_days: float, batch_rows: int = 500, pause_s: float = 0.2,
                       stop: 'threading.Event | None' = None) -> int:
        """Delete messages (channel + DM history) older than ``max_age_days``.

        Opt-in only — message history is kept forever unless this is called.
        Returns the number of rows deleted.
        """
        if not max_age_days or max_age_days <= 0:
            return 0
        stop = stop or self._prune_stop
        batch_rows = max(1, min(int(batch_rows or 500), 10000))
        cutoff = (datetime.now() - timedelta(days=min(max_age_days, 36500))).isoformat()
        total = 0
        try:
            while not stop.is_set() and not self._closed:
                with self.lock:
                    if self._closed:
                        break
                    self.cursor.execute(
                        'DELETE FROM messages WHERE rowid IN '
                        '(SELECT rowid FROM messages WHERE timestamp < ? LIMIT ?)',
                        (cutoff, batch_rows),
                    )
                    n = self.cursor.rowcount
                    self.conn.commit()
                total += n
                if n < batch_rows:
                    break
                if pause_s > 0 and stop.wait(pause_s):
                    break
        except sqlite3.Error as e:
            logger.error(f"prune_messages failed: {e}")
        return total

    def _post_prune_maintenance(self, stop: 'threading.Event | None' = None) -> None:
        """Refresh planner statistics, hand freed pages back, checkpoint."""
        try:
            with self.lock:
                if self._closed:
                    return
                self.conn.execute('PRAGMA analysis_limit=400')
                self.conn.execute('PRAGMA optimize')
        except sqlite3.Error as e:
            logger.debug(f"PRAGMA optimize failed: {e}")
        self.reclaim_space(stop=stop)

    def reclaim_space(self, max_pages: int = 2000, stop: 'threading.Event | None' = None) -> int:
        """Return free pages to the filesystem, ``max_pages`` at a time.

        Only effective when the database was created with (or compacted to)
        ``auto_vacuum=INCREMENTAL``; otherwise freed pages simply stay on the
        freelist for reuse and the file stops growing.  Finishes with a
        PASSIVE WAL checkpoint (never blocks).  Returns pages released.
        """
        released = 0
        try:
            with self.lock:
                if self._closed:
                    return 0
                incremental = self._pragma_int('auto_vacuum') == 2
            while incremental and not self._closed and not (stop and stop.is_set()):
                with self.lock:
                    if self._closed:
                        break
                    free = self._pragma_int('freelist_count')
                    if free <= 0:
                        break
                    self.conn.execute(f'PRAGMA incremental_vacuum({int(max_pages)})').fetchall()
                    self.conn.commit()
                    released += free - self._pragma_int('freelist_count')
                time.sleep(0.01)
            with self.lock:
                if not self._closed:
                    self.conn.execute('PRAGMA wal_checkpoint(PASSIVE)').fetchall()
        except sqlite3.Error as e:
            logger.debug(f"reclaim_space: {e}")
        return released

    def compact(self) -> dict:
        """Rewrite the database file to its minimum size (``VACUUM``) and
        switch it to ``auto_vacuum=INCREMENTAL`` so later prunes shrink it
        automatically.

        This is an explicit, offline-style operation: it holds the writer
        lock for its whole duration and needs free disk space of roughly the
        size of the surviving data.  Returns ``{'before', 'after', 'elapsed'}``.
        """
        if self._is_memory:
            return {'before': 0, 'after': 0, 'elapsed': 0.0}
        t0 = time.time()
        before = os.path.getsize(self.db_file)
        # Pooled readers would block the VACUUM; drop them (they reopen lazily).
        self._close_read_pool()
        with self.lock:
            self.conn.commit()
            self.conn.execute('PRAGMA auto_vacuum=INCREMENTAL')
            self.conn.execute('VACUUM')
            self.conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall()
            self.conn.execute('PRAGMA optimize')
            # A rewrite may renumber the packets' rows: note afresh which of
            # them were sent to a region.
            self.conn.execute('DELETE FROM scoped_packets')
            self.conn.commit()
        self.backfill_scoped_packets()
        with self._agg_cache_lock:
            self._agg_cache.clear()
        after = os.path.getsize(self.db_file)
        return {'before': before, 'after': after, 'elapsed': time.time() - t0}

    def run_retention_once(self) -> dict:
        """Run one retention cycle with the active settings (see
        ``start_retention``).  Safe to call manually, e.g. from a CLI."""
        s = self._retention_settings
        if not s:
            return {'deleted': 0, 'kept': 0, 'batches': 0, 'elapsed': 0.0,
                    'max_lock_ms': 0.0, 'messages_deleted': 0}
        result = self.prune_packets(
            s['max_age_days'], max_db_size_mb=s['max_db_size_mb'],
            batch_rows=s['batch_rows'], pause_s=s['pause_s'],
            stop=self._prune_stop, min_keep_hours=s['min_keep_hours'],
        )
        result['messages_deleted'] = self.prune_messages(
            s['messages_max_age_days'], batch_rows=s['batch_rows'],
            pause_s=s['pause_s'], stop=self._prune_stop,
        )
        result['finished_at'] = datetime.now().isoformat()
        self._last_prune_result = result
        return result

    def start_retention(self, max_age_days: float = 0, messages_max_age_days: float = 0,
                        max_db_size_mb: float = 0, interval_seconds: int = 3600,
                        batch_rows: int = 500, pause_s: float = 0.2,
                        min_keep_hours: float = 24, initial_delay: float = 60) -> bool:
        """Start the background retention thread.

        Does nothing (returns False) when no limit is set or a thread is
        already running.  The first cycle starts ``initial_delay`` seconds
        after launch so service startup is never slowed.
        """
        if self._prune_thread is not None and self._prune_thread.is_alive():
            return False
        if not any(v and v > 0 for v in (max_age_days, messages_max_age_days, max_db_size_mb)):
            return False
        self._retention_settings = {
            'max_age_days': max_age_days or 0,
            'messages_max_age_days': messages_max_age_days or 0,
            'max_db_size_mb': max_db_size_mb or 0,
            'interval_seconds': max(1, int(interval_seconds or 3600)),
            'batch_rows': batch_rows,
            'pause_s': pause_s,
            'min_keep_hours': min_keep_hours,
        }
        interval = self._retention_settings['interval_seconds']

        def _loop():
            if self._prune_stop.wait(initial_delay):
                return
            while not self._prune_stop.is_set():
                try:
                    self.ensure_lazy_indexes()
                    result = self.run_retention_once()
                    if result.get('deleted') or result.get('messages_deleted'):
                        logger.info(
                            "Retention: removed %d packets (%d kept as latest node records) and "
                            "%d messages in %.1fs, %d batches, longest lock %.0f ms",
                            result['deleted'], result['kept'], result.get('messages_deleted', 0),
                            result['elapsed'], result['batches'], result['max_lock_ms'],
                        )
                except Exception as e:
                    logger.warning(f"Retention cycle failed: {e}")
                if self._prune_stop.wait(interval):
                    return

        self._prune_thread = threading.Thread(target=_loop, daemon=True, name='db-retention')
        self._prune_thread.start()
        logger.info(
            "Retention started (packets: %s days, messages: %s days, size cap: %s MB, every %ss)",
            max_age_days or 'unlimited', messages_max_age_days or 'unlimited',
            max_db_size_mb or 'none', interval,
        )
        return True

    # Backward-compatible names (pre-4.0 callers) ------------------

    def prune_old_packets(self, max_age_days: int) -> dict:
        """Compatibility wrapper around :meth:`prune_packets`.

        Unlike the pre-4.0 implementation this never deletes messages and
        always keeps each node's newest NODEINFO/POSITION packet.
        """
        if not max_age_days or max_age_days <= 0:
            return {'packets_deleted': 0, 'messages_deleted': 0, 'elapsed': 0.0}
        result = self.prune_packets(max_age_days, pause_s=0)
        out = {'packets_deleted': result['deleted'], 'messages_deleted': 0,
               'elapsed': result['elapsed']}
        if 'error' in result:
            out['error'] = result['error']
        return out

    def start_prune_thread(self, max_age_days: int, interval_seconds: int = 3600):
        """Compatibility wrapper around :meth:`start_retention`."""
        if not max_age_days or max_age_days <= 0:
            return
        self.start_retention(max_age_days=max_age_days, interval_seconds=interval_seconds)

    def stop_prune_thread(self, timeout: float = 10):
        """Signal the background maintenance threads to exit and wait for them."""
        self._prune_stop.set()
        # A background index build on a large database can hold the writer
        # lock for a long time; interrupt it so shutdown is never blocked.
        if getattr(self, '_building_index', False):
            try:
                self.conn.interrupt()
            except sqlite3.Error:
                pass
        me = threading.current_thread()
        for t in (self._prune_thread, self._maint_thread):
            if t is not None and t is not me and t.is_alive():
                t.join(timeout)

    # ── Writes ────────────────────────────────────────────────────

    def log_message(self, timestamp, from_id, to_id, port_name, message, backend='meshtastic', device_id=''):
        """Log the message to the SQLite database, skipping duplicates.

        Deduplicates messages with the same from_id, to_id, and message text
        within a 10-second window — handles the same broadcast being received
        by multiple radios on different frequencies.
        """
        if hasattr(backend, 'value'):
            backend = backend.value
        with self.lock:
            try:
                cutoff = (datetime.now() - timedelta(seconds=10)).isoformat()
                self.cursor.execute(
                    'SELECT 1 FROM messages WHERE from_id = ? AND to_id = ? AND message = ? AND timestamp >= ? LIMIT 1',
                    (from_id, to_id, message, cutoff)
                )
                if self.cursor.fetchone():
                    logger.debug("Duplicate message suppressed from %s", from_id)
                    return
                self.cursor.execute(
                    'INSERT INTO messages (timestamp, from_id, to_id, port_name, message, backend, device_id) '
                    'VALUES (?, ?, ?, ?, ?, ?, ?)',
                    (timestamp, from_id, to_id, port_name, message, backend, device_id or '')
                )
                self.conn.commit()
                self.messages_generation += 1
                logger.debug("Message logged to database.")
            except sqlite3.Error as e:
                logger.error(f"Failed to log message to database: {e}")

    def log_packet(self, packet_data):
        """Log the packet to the SQLite database.

        Args:
            packet_data: Either a dict (legacy) or a UnifiedPacket-like object with to_dict().

        Returns:
            The new row's id (stable packet id), or None if it was not stored.
        """
        try:
            if hasattr(packet_data, 'to_dict'):
                d = packet_data.to_dict()
            elif isinstance(packet_data, dict):
                d = packet_data
            else:
                d = dict(packet_data)

            backend = d.get('backend', 'meshtastic')
            if hasattr(backend, 'value'):
                backend = backend.value
            scoped = backend == 'meshcore' and scope_of(d.get('raw_packet')) is not None
            # Serialise + compress before taking the lock.
            row = (
                d['timestamp'],
                d['from_id'],
                d['to_id'],
                d['port_name'],
                d.get('payload', ''),
                encode_raw_packet(d.get('raw_packet', {})),
                backend,
                d.get('device_id', '') or '',
            )
        except (KeyError, TypeError, ValueError) as e:
            logger.error(f"Failed to log packet to database: malformed packet ({e})")
            return None
        with self.lock:
            try:
                self.cursor.execute(
                    f'INSERT INTO packets ({_PACKET_COLS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                    row,
                )
                rowid = self.cursor.lastrowid
                if scoped:
                    self.cursor.execute('INSERT OR IGNORE INTO scoped_packets (packet_id, timestamp) VALUES (?, ?)',
                                        (rowid, row[0]))
                    self.scoped_generation += 1
                self.conn.commit()
                if row[3] == 'GRP_TXT':
                    self.group_generation += 1
                logger.debug("Packet logged to database.")
                return rowid
            except sqlite3.Error as e:
                logger.error(f"Failed to log packet to database: {e}")
                return None

    # ── Packet queries ────────────────────────────────────────────

    def fetch_packets(self, hours=None, backend=None, limit=None):
        """Fetch raw packet rows, newest first, optionally filtered by time
        and backend.

        Rows are ``(timestamp, from_id, to_id, port_name, payload, raw_packet,
        backend, device_id)`` with ``raw_packet`` still encoded (use
        ``decode_raw_packet``).  ``limit`` (optional) caps the row count.
        """
        conditions = []
        params = []
        if hours:
            conditions.append('timestamp >= ?')
            params.append(_cutoff_iso(float(hours)))
        if backend:
            conditions.append('backend = ?')
            params.append(backend)
        where_clause = ' AND '.join(conditions) if conditions else '1=1'
        sql = f'SELECT {_PACKET_COLS} FROM packets WHERE {where_clause} ORDER BY timestamp DESC'
        if limit is not None:
            sql += ' LIMIT ?'
            params.append(max(1, int(limit)))
        with self._reader() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def iter_packets(self, hours=None, chunk: int = 2000):
        """Yield raw packet rows (shaped as :meth:`fetch_packets`), a chunk at a
        time via the read pool, so an export does not load a whole window (up to
        720 h, raw blobs included) into memory at once and risk an OOM.

        Newest first, like :meth:`fetch_packets`.  Keyset on ``(timestamp,
        rowid)`` so the timestamp index is used -- paging by rowid instead would
        make the first chunk walk the whole older part of the table to reach a
        recent window."""
        since = _cutoff_iso(float(hours)) if hours else ''
        chunk = max(1, min(int(chunk or 2000), 10000))
        cursor = None        # (timestamp, rowid) of the last row yielded
        base = f'SELECT {_PACKET_COLS}, rowid FROM packets WHERE timestamp >= ?'
        while True:
            if cursor is None:
                sql = base + ' ORDER BY timestamp DESC, rowid DESC LIMIT ?'
                params: list = [since, chunk]
            else:
                sql = base + ' AND (timestamp, rowid) < (?, ?) ORDER BY timestamp DESC, rowid DESC LIMIT ?'
                params = [since, cursor[0], cursor[1], chunk]
            try:
                with self._reader() as cur:
                    cur.execute(sql, params)
                    rows = cur.fetchall()
            except sqlite3.Error as e:
                logger.error(f"iter_packets failed: {e}")
                return
            if not rows:
                return
            for row in rows:
                cursor = (row[0], row[-1])      # (timestamp, rowid): the keyset cursor
                yield row[:-1]                  # the fetch_packets-shaped tuple
            if len(rows) < chunk:
                return

    # Port names only the MeshCore backend writes.  Meshtastic's are its
    # protobuf port names, nearly all ending in _APP, which MeshCore never
    # uses: a filter on one network can skip the other network's ports
    # without reading a row.
    _MESHCORE_ONLY_PORTS = frozenset({
        'NODEINFO', 'TEXT_MESSAGE', 'TELEMETRY', 'ROUTING', 'TRACEROUTE', 'POSITION',
        'ANON_REQ', 'GRP_DATA', 'GRP_TXT', 'CONTROL', 'ADVERT', 'ACK', 'PATH', 'RAW',
    })

    @classmethod
    def _ports_wanted(cls, port_filter, backend=None):
        """The port names a filter asks for, less those ``backend`` never writes.

        Returns None when there is no port filter, and an empty list when the
        filter can match nothing on that network.
        """
        if not port_filter:
            return None
        ports = list(dict.fromkeys(p.strip() for p in str(port_filter).split(',') if p.strip()))
        if not ports:
            return None
        if backend == 'meshcore':
            ports = [p for p in ports if not p.endswith('_APP')]
        elif backend == 'meshtastic':
            ports = [p for p in ports if p not in cls._MESHCORE_ONLY_PORTS]
        return ports

    @staticmethod
    def _packet_filter_conditions(ports, backend, device_id, include_dm, port_exclude=None):
        """WHERE fragments + parameters shared by the filtered fetch and count.

        ``ports`` is a list of port names (see ``_ports_wanted``) or None.
        """
        conditions = []
        params = []

        if port_exclude:
            excluded = [p.strip() for p in str(port_exclude).split(',') if p.strip()]
            if excluded:
                conditions.append(f"port_name NOT IN ({','.join('?' * len(excluded))})")
                params.extend(excluded)

        if ports is not None:
            if len(ports) == 1:
                conditions.append('port_name = ?')
                params.append(ports[0])
            else:
                placeholders = ','.join('?' * len(ports))
                conditions.append(f'port_name IN ({placeholders})')
                params.extend(ports)

        if backend and device_id:
            # Match by device_id OR by backend (for old packets without device_id)
            conditions.append("(device_id = ? OR (device_id = '' AND backend = ?))")
            params.extend([device_id, backend])
        elif backend:
            conditions.append('backend = ?')
            params.append(backend)
        elif device_id:
            conditions.append('device_id = ?')
            params.append(device_id)

        if not include_dm:
            conditions.append(f'NOT {_DM_SQL}')
        return conditions, params

    def count_packets_filtered(self, node_filter=None, port_filter=None, backend=None,
                               device_id=None, include_dm=True, cap=100000, port_exclude=None):
        """Number of packets matching the same filters as
        ``fetch_packets_filtered``, counted up to ``cap``.

        Returns ``(count, capped)``; ``capped`` is True when at least ``cap``
        rows match (the count stops there so a huge table is never scanned).
        """
        cap = max(1, int(cap))
        ports = self._ports_wanted(port_filter, backend)
        if ports == []:
            return 0, False
        conditions, params = self._packet_filter_conditions(ports, backend, device_id, include_dm, port_exclude)
        if node_filter:
            conditions.insert(0, '(from_id = ? OR to_id = ?)')
            params = [node_filter, node_filter, *params]
        where_clause = ' AND '.join(conditions) if conditions else '1=1'
        sql = f'SELECT COUNT(*) FROM (SELECT 1 FROM packets WHERE {where_clause} LIMIT ?)'
        try:
            with self._reader() as cur:
                cur.execute(sql, [*params, cap])
                n = cur.fetchone()[0]
        except sqlite3.Error as e:
            logger.error(f"count_packets_filtered failed: {e}")
            return 0, False
        return n, n >= cap

    def fetch_packets_filtered(self, node_filter=None, port_filter=None, limit=1000, backend=None,
                               device_id=None, include_dm=True, port_exclude=None):
        """Fetch packets from the database with optional filters.

        Args:
            node_filter: Only packets where from_id or to_id matches.
            port_filter: Only packets with this port_name (comma-separated for several).
            port_exclude: Leave out packets with these port names (comma-separated).
            limit: Maximum number of packets (clamped to 1..5000).
            backend: Only packets from this backend.
            device_id: Only packets from this device.
            include_dm: When False, direct text messages are excluded
                (see ``is_dm_packet``).

        Returns:
            List of packet dictionaries, newest first.
        """
        limit = clamp_limit(limit)
        ports = self._ports_wanted(port_filter, backend)
        if ports == []:
            return []
        conditions, params = self._packet_filter_conditions(ports, backend, device_id, include_dm, port_exclude)
        extra = (' AND ' + ' AND '.join(conditions)) if conditions else ''

        if node_filter:
            # Two index-ordered walks (from_id / to_id) instead of an OR that
            # reads every matching row before sorting.
            sql = (
                f'SELECT {_PACKET_COLS}, rid FROM ('
                f'  SELECT * FROM (SELECT rowid AS rid, {_PACKET_COLS} FROM packets '
                f'    WHERE from_id = ?{extra} ORDER BY timestamp DESC LIMIT ?)'
                f'  UNION '
                f'  SELECT * FROM (SELECT rowid AS rid, {_PACKET_COLS} FROM packets '
                f'    WHERE to_id = ?{extra} ORDER BY timestamp DESC LIMIT ?)'
                f') ORDER BY timestamp DESC LIMIT ?'
            )
            q_params = [node_filter, *params, limit, node_filter, *params, limit, limit]
        elif ports and len(ports) > 1:
            # One walk of (port_name, timestamp) per port, newest first, then
            # the newest of those.  "port_name IN (...)" cannot be read in
            # time order, so SQLite would fetch every packet of every listed
            # type and sort them: seconds on a large log.
            rest, rest_params = self._packet_filter_conditions(None, backend, device_id, include_dm, port_exclude)
            rest_sql = (' AND ' + ' AND '.join(rest)) if rest else ''
            walk = (f'SELECT * FROM (SELECT rowid AS rid, {_PACKET_COLS} FROM packets '
                    f'WHERE port_name = ?{rest_sql} ORDER BY timestamp DESC LIMIT ?)')
            sql = (f'SELECT {_PACKET_COLS}, rid FROM ({" UNION ALL ".join([walk] * len(ports))}) '
                   f'ORDER BY timestamp DESC LIMIT ?')
            q_params = [x for port in ports for x in (port, *rest_params, limit)] + [limit]
        else:
            where_clause = ' AND '.join(conditions) if conditions else '1=1'
            sql = (f'SELECT {_PACKET_COLS}, rowid FROM packets WHERE {where_clause} '
                   f'ORDER BY timestamp DESC LIMIT ?')
            q_params = [*params, limit]

        try:
            with self._reader() as cur:
                cur.execute(sql, q_params)
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"fetch_packets_filtered failed: {e}")
            return []

        # Decode outside any lock.
        packets = []
        for row in rows:
            try:
                packets.append(_row_to_packet(row))
            except Exception as e:
                logger.error(f"Error processing packet row: {e}")
        return packets

    def lookup_node_name(self, node_id):
        """Look up a node's long name from NODEINFO packets in the database.

        Args:
            node_id: The node ID to look up (e.g., '!da567ab8' or 'mc:a1b2c3d4e5f6')

        Returns:
            The node's long name if found, otherwise the original node_id.
        """
        if node_id in PLACEHOLDER_NODE_IDS:
            return node_id
        # One point lookup per port on (port_name, from_id, timestamp).  With
        # "port_name IN (...)" SQLite walks every packet the node ever sent
        # when none of them is a NODEINFO: over a second for a sender with
        # hundreds of thousands of packets.
        newest = ('SELECT * FROM (SELECT raw_packet, backend, timestamp FROM packets '
                  'WHERE port_name = ? AND from_id = ? ORDER BY timestamp DESC LIMIT 1)')
        try:
            with self._reader() as cur:
                cur.execute(
                    f'SELECT raw_packet, backend FROM ({newest} UNION ALL {newest}) '
                    f'ORDER BY timestamp DESC LIMIT 1',
                    ('NODEINFO_APP', node_id, 'NODEINFO', node_id)
                )
                row = cur.fetchone()
        except sqlite3.Error as e:
            logger.error(f"lookup_node_name failed: {e}")
            return node_id
        if row and row[0]:
            try:
                raw_packet = decode_raw_packet(row[0])
                pkt_backend = row[1] if len(row) > 1 else 'meshtastic'
                if pkt_backend == 'meshcore' or str(node_id).startswith('mc:'):
                    name = raw_packet.get('adv_name', '') or raw_packet.get('name', '')
                    if name:
                        return name
                else:
                    long_name = raw_packet.get('decoded', {}).get('user', {}).get('longName')
                    if long_name:
                        return long_name
            except Exception:
                pass
        return node_id

    def fetch_latest_per_node(self, ports, backend=None):
        """Newest packet per sending node among the given port names.

        Returns ``[(from_id, raw_packet, timestamp, backend), ...]`` with one
        row per ``from_id``, newest first; ``raw_packet`` is still encoded.

        Finds the newest timestamp per (port, node) from the covering index,
        then fetches exactly those rows by index lookup. The obvious
        self-join made SQLite visit every packet of these port types — about
        half the table on a busy mesh.
        """
        ports = list(ports)
        if not ports:
            return []
        placeholders = ','.join('?' * len(ports))
        # The backend is filtered on the fetched rows below, not here: adding
        # it to the inner query stops it being answered from the index alone.
        inner_filter = ''
        params = ports
        with self._reader() as cur:
            cur.execute(f'''
                SELECT p.from_id, p.raw_packet, p.timestamp, p.backend
                FROM (
                    SELECT port_name AS pn, from_id AS fid, MAX(timestamp) AS mts
                    FROM packets
                    WHERE port_name IN ({placeholders}){inner_filter}
                    GROUP BY port_name, from_id
                ) latest
                CROSS JOIN packets p INDEXED BY idx_packets_port_from_ts
                    ON p.port_name = latest.pn
                   AND p.from_id = latest.fid
                   AND p.timestamp = latest.mts
                ORDER BY p.timestamp DESC
            ''', params)
            rows = cur.fetchall()

        seen = set()
        newest = []
        for row in rows:
            if row[0] in seen or (backend and row[3] != backend):
                continue
            seen.add(row[0])
            newest.append(row)
        return newest

    # ── Statistics ────────────────────────────────────────────────

    def fetch_packet_stats(self, backend=None):
        """Fetch all-time packet statistics.

        Returns ``(packet_count, node_count, port_usage)``.  These are
        whole-table aggregates, so the result is cached for 30 seconds and
        computed on a read connection (ingest is never blocked).  The cache
        only engages when the query is slow, i.e. on large databases.

        Args:
            backend: If specified, only count packets from this backend.
        """
        def compute():
            with self._reader() as cur:
                if backend:
                    cur.execute('SELECT COUNT(*) FROM packets WHERE backend = ?', (backend,))
                    packet_count = cur.fetchone()[0]
                    cur.execute('SELECT COUNT(DISTINCT from_id) FROM packets WHERE backend = ?', (backend,))
                    node_count = cur.fetchone()[0]
                    cur.execute('SELECT port_name, COUNT(*) FROM packets WHERE backend = ? GROUP BY port_name', (backend,))
                    port_usage = cur.fetchall()
                else:
                    cur.execute('SELECT COUNT(*) FROM packets')
                    packet_count = cur.fetchone()[0]
                    cur.execute('SELECT COUNT(DISTINCT from_id) FROM packets')
                    node_count = cur.fetchone()[0]
                    cur.execute('SELECT port_name, COUNT(*) FROM packets GROUP BY port_name')
                    port_usage = cur.fetchall()
            return packet_count, node_count, port_usage

        if self._is_memory:
            return compute()
        packet_count, node_count, port_usage = self._cached(('packet_stats', backend), 30, compute)
        return packet_count, node_count, list(port_usage)

    def fetch_hourly_stats(self, backend=None):
        """Fetch hourly packet and message counts for the last 24 hours.

        Args:
            backend: If specified, only count packets from this backend.
        """
        now = datetime.now()
        hourly_data = {}
        for i in range(24):
            hour_key = (now - timedelta(hours=i)).strftime('%Y-%m-%d %H')
            hourly_data[hour_key] = {'packets': 0, 'messages': 0}

        where = 'WHERE timestamp >= ?'
        params = [_cutoff_iso(24)]
        if backend:
            where += ' AND backend = ?'
            params.append(backend)
        with self._reader() as cur:
            cur.execute(f'''
                SELECT strftime('%Y-%m-%d %H', timestamp) as hour,
                       COUNT(*) as packet_count,
                       SUM(CASE WHEN port_name IN ('TEXT_MESSAGE_APP', 'TEXT_MESSAGE') THEN 1 ELSE 0 END) as message_count
                FROM packets
                {where}
                GROUP BY hour
                ORDER BY hour DESC
            ''', params)
            rows = cur.fetchall()

        for row in rows:
            if row[0] in hourly_data:
                hourly_data[row[0]] = {'packets': row[1], 'messages': row[2]}

        hours = []
        packets = []
        messages = []
        for i in range(23, -1, -1):
            hour_dt = now - timedelta(hours=i)
            hour_key = hour_dt.strftime('%Y-%m-%d %H')
            hours.append(hour_dt.strftime('%H:00'))
            packets.append(hourly_data.get(hour_key, {}).get('packets', 0))
            messages.append(hourly_data.get(hour_key, {}).get('messages', 0))
        return hours, packets, messages

    def db_info(self) -> dict:
        """Cheap database summary for health/status pages.

        ``packets`` and ``messages`` are exact ``COUNT(*)`` values, cached for
        60 seconds on databases large enough for the count to be slow
        (computed on a read connection); everything else is read
        live from page counters and index endpoints.
        """
        info = {
            'path': self.db_file,
            'size_bytes': 0, 'used_bytes': 0,
            'packets': 0, 'messages': 0,
            'oldest_packet': None, 'newest_packet': None,
            'auto_vacuum': 'none',
            'retention': dict(self._retention_settings) if self._retention_settings else None,
            'last_prune': dict(self._last_prune_result) if self._last_prune_result else None,
        }
        try:
            with self.lock:
                page_size = self._pragma_int('page_size')
                page_count = self._pragma_int('page_count')
                free = self._pragma_int('freelist_count')
                av = self._pragma_int('auto_vacuum')
            info['used_bytes'] = (page_count - free) * page_size
            info['auto_vacuum'] = {0: 'none', 1: 'full', 2: 'incremental'}.get(av, 'none')
            if self._is_memory:
                info['size_bytes'] = page_count * page_size
            else:
                size = 0
                for suffix in ('', '-wal'):
                    try:
                        size += os.path.getsize(self.db_file + suffix)
                    except OSError:
                        pass
                info['size_bytes'] = size

            def counts():
                with self._reader() as cur:
                    cur.execute('SELECT COUNT(*) FROM packets')
                    p = cur.fetchone()[0]
                    cur.execute('SELECT COUNT(*) FROM messages')
                    m = cur.fetchone()[0]
                return p, m

            info['packets'], info['messages'] = (
                counts() if self._is_memory else self._cached('db_counts', 60, counts))
            # One at a time: SQLite answers a lone MIN or MAX from the end of
            # the index, but scans the whole index when asked for both at once.
            with self._reader() as cur:
                cur.execute('SELECT MIN(timestamp) FROM packets')
                oldest = cur.fetchone()[0]
                cur.execute('SELECT MAX(timestamp) FROM packets')
                newest = cur.fetchone()[0]
            info['oldest_packet'], info['newest_packet'] = oldest, newest
        except sqlite3.Error as e:
            logger.error(f"db_info failed: {e}")
        return info

    # ── Per-node queries (v4.0.0) ─────────────────────────────────

    def fetch_node_telemetry(self, node_id: str, hours: float = 24, max_points: int = 500) -> list[dict]:
        """Time series of telemetry and signal readings for one node.

        Returns points oldest-first, evenly downsampled to ``max_points``,
        each ``{ts, battery, voltage, channel_util, air_util_tx, temperature,
        humidity, pressure, snr, rssi}`` (None where not reported).

        Meshtastic nodes report through TELEMETRY_APP packets (device and
        environment metrics; SNR/RSSI are how well *we* heard that packet).
        MeshCore has no periodic telemetry broadcast, so every packet heard
        from the node contributes a signal point, plus voltage when a
        TELEMETRY response carries it.
        """
        if not node_id:
            return []
        try:
            hours = max(0.1, min(float(hours), 24 * 366))
        except (TypeError, ValueError):
            hours = 24
        max_points = clamp_limit(max_points, default=500, maximum=5000)
        try:
            with self._reader() as cur:
                cur.execute(
                    'SELECT timestamp, port_name, raw_packet, backend FROM packets '
                    'WHERE from_id = ? AND timestamp >= ? ORDER BY timestamp DESC LIMIT 20000',
                    (node_id, _cutoff_iso(hours)),
                )
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"fetch_node_telemetry failed: {e}")
            return []
        if not rows:
            return []

        has_mt_telemetry = any(r[1] == 'TELEMETRY_APP' for r in rows)
        points = []
        for ts, port, raw, backend in reversed(rows):
            is_meshcore = (backend == 'meshcore')
            # Meshtastic: telemetry packets only (when the node sends any);
            # otherwise fall back to signal readings from everything heard.
            if not is_meshcore and has_mt_telemetry and port != 'TELEMETRY_APP':
                continue
            rp = decode_raw_packet(raw)
            if not rp:
                continue
            point = {
                'ts': ts, 'battery': None, 'voltage': None, 'channel_util': None,
                'air_util_tx': None, 'temperature': None, 'humidity': None,
                'pressure': None, 'snr': None, 'rssi': None,
            }
            if is_meshcore:
                point['snr'] = _num(rp.get('snr', rp.get('SNR')))
                point['rssi'] = _num(rp.get('rssi', rp.get('RSSI')))
                mv = _num(rp.get('voltage_mv'))
                if mv:
                    point['voltage'] = round(mv / 1000.0, 3)
                point['battery'] = _num(rp.get('battery_level', rp.get('battery')))
                point['temperature'] = _num(rp.get('temperature'))
            else:
                point['snr'] = _num(rp.get('rxSnr'))
                point['rssi'] = _num(rp.get('rxRssi'))
                decoded = rp.get('decoded') if isinstance(rp.get('decoded'), dict) else {}
                tel = decoded.get('telemetry') if isinstance(decoded.get('telemetry'), dict) else {}
                dm = tel.get('deviceMetrics') if isinstance(tel.get('deviceMetrics'), dict) else {}
                em = tel.get('environmentMetrics') if isinstance(tel.get('environmentMetrics'), dict) else {}
                point['battery'] = _num(dm.get('batteryLevel'))
                point['voltage'] = _num(dm.get('voltage'))
                point['channel_util'] = _num(dm.get('channelUtilization'))
                point['air_util_tx'] = _num(dm.get('airUtilTx'))
                point['temperature'] = _num(em.get('temperature'))
                point['humidity'] = _num(em.get('relativeHumidity'))
                point['pressure'] = _num(em.get('barometricPressure'))
            if all(v is None for k, v in point.items() if k != 'ts'):
                continue
            points.append(point)

        n = len(points)
        if n > max_points:
            if max_points == 1:
                return [points[-1]]
            step = (n - 1) / (max_points - 1)
            points = [points[round(i * step)] for i in range(max_points)]
        return points

    def fetch_node_summary(self, node_id: str) -> dict:
        """Summary of everything stored about one node.

        Returns ``{first_seen, last_seen, packets_24h, port_counts,
        last_position, last_nodeinfo}``.  ``port_counts`` covers the last 24
        hours.  ``last_position`` is ``{lat, lon, alt, ts}`` or None.
        ``last_nodeinfo`` is the newest node announcement, normalised to
        ``{name, short_name, hw_model, role, public_key, backend, ts}`` plus
        the backend-specific fields under ``raw``, or None.
        """
        summary = {
            'first_seen': None, 'last_seen': None, 'packets_24h': 0,
            'port_counts': {}, 'last_position': None, 'last_nodeinfo': None,
        }
        if not node_id:
            return summary
        try:
            with self._reader() as cur:
                # Two single-aggregate queries: each is one index seek, whereas
                # MIN and MAX together read every packet the node ever sent.
                cur.execute('SELECT MAX(timestamp) FROM packets WHERE from_id = ?', (node_id,))
                summary['last_seen'] = cur.fetchone()[0]
                if summary['last_seen'] is None:
                    return summary
                cur.execute('SELECT MIN(timestamp) FROM packets WHERE from_id = ?', (node_id,))
                summary['first_seen'] = cur.fetchone()[0]
                cur.execute(
                    'SELECT port_name, COUNT(*) FROM packets '
                    'WHERE from_id = ? AND timestamp >= ? GROUP BY port_name',
                    (node_id, _cutoff_iso(24)),
                )
                summary['port_counts'] = {r[0]: r[1] for r in cur.fetchall()}
                summary['packets_24h'] = sum(summary['port_counts'].values())

                def latest(ports):
                    # One seek per port on (port_name, from_id, timestamp); an
                    # IN (...) here made SQLite walk the log backwards looking
                    # for a match, which never ends early for a node that has
                    # no such packet.
                    newest = None
                    for port in ports:
                        cur.execute(
                            "SELECT timestamp, raw_packet, backend FROM packets "
                            "INDEXED BY idx_packets_port_from_ts "
                            "WHERE port_name = ? AND from_id = ? "
                            "ORDER BY timestamp DESC LIMIT 1",
                            (port, node_id),
                        )
                        row = cur.fetchone()
                        if row and (newest is None or (row[0] or '') > (newest[0] or '')):
                            newest = row
                    return newest

                info_row = latest(_NODEINFO_PORTS)
                pos_row = latest(_POSITION_PORTS)
        except sqlite3.Error as e:
            logger.error(f"fetch_node_summary failed: {e}")
            return summary

        if info_row:
            ts, raw, backend = info_row
            rp = decode_raw_packet(raw)
            if backend == 'meshcore':
                extra = {k: rp[k] for k in ('adv_type', 'adv_flags', 'adv_lat', 'adv_lon',
                                            'adv_timestamp', 'path_len') if k in rp}
                summary['last_nodeinfo'] = {
                    'name': rp.get('adv_name') or rp.get('name') or '',
                    'short_name': '', 'hw_model': '', 'role': '',
                    'public_key': rp.get('adv_key') or rp.get('public_key') or '',
                    'backend': 'meshcore', 'ts': ts, 'raw': extra,
                }
                lat, lon = _num(rp.get('adv_lat')), _num(rp.get('adv_lon'))
                if lat is not None and lon is not None and (abs(lat) > 0.01 or abs(lon) > 0.01):
                    summary['last_position'] = {'lat': lat, 'lon': lon, 'alt': None, 'ts': ts}
            else:
                user = (rp.get('decoded') or {}).get('user') or {}
                extra = {k: v for k, v in user.items() if k != 'raw'}
                summary['last_nodeinfo'] = {
                    'name': user.get('longName') or '',
                    'short_name': user.get('shortName') or '',
                    'hw_model': user.get('hwModel') or '',
                    'role': user.get('role') or '',
                    'public_key': user.get('publicKey') or '',
                    'backend': backend or 'meshtastic', 'ts': ts, 'raw': extra,
                }

        if pos_row:
            ts, raw, backend = pos_row
            rp = decode_raw_packet(raw)
            pos = (rp.get('decoded') or {}).get('position') or {}
            lat = _num(pos.get('latitude'))
            lon = _num(pos.get('longitude'))
            if lat is None and _num(pos.get('latitudeI')) is not None:
                lat = pos['latitudeI'] / 1e7
            if lon is None and _num(pos.get('longitudeI')) is not None:
                lon = pos['longitudeI'] / 1e7
            if lat is None:
                lat, lon = _num(rp.get('latitude')), _num(rp.get('longitude'))
            if lat is not None and lon is not None and (abs(lat) > 0.01 or abs(lon) > 0.01):
                current = summary['last_position']
                if current is None or (ts or '') >= (current.get('ts') or ''):
                    summary['last_position'] = {
                        'lat': lat, 'lon': lon, 'alt': _num(pos.get('altitude')), 'ts': ts,
                    }
        return summary

    # ── Route adjacency learning (v3.3.0) ─────────────────────────

    def batch_upsert_adjacency(self, rows: list[tuple[str, str, str, str]]) -> None:
        """Batch upsert adjacency observations.

        Args:
            rows: List of (node_hash, neighbor_hash, node_candidate, timestamp) tuples.
        """
        if not rows:
            return
        with self.lock:
            try:
                self.cursor.executemany(
                    '''INSERT INTO route_adjacency (node_hash, neighbor_hash, node_candidate, count, last_seen)
                       VALUES (?, ?, ?, 1, ?)
                       ON CONFLICT(node_hash, neighbor_hash, node_candidate)
                       DO UPDATE SET count = count + 1, last_seen = excluded.last_seen''',
                    rows,
                )
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"Failed to upsert route adjacency: {e}")

    def load_adjacency_since(self, since: str) -> list[tuple[str, str, int]]:
        """``(node hash, neighbour hash, times seen)`` for every pair of hop
        hashes seen next to each other since ``since``."""
        try:
            with self._reader() as cur:
                cur.execute(
                    'SELECT node_hash, neighbor_hash, SUM(count) FROM route_adjacency '
                    'WHERE last_seen >= ? GROUP BY node_hash, neighbor_hash', (since,))
                return cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"Failed to load recent route adjacency: {e}")
            return []

    def load_adjacency_all(self) -> list[tuple[str, str, str, int]]:
        """Load all adjacency records for building the in-memory cache.

        Returns:
            List of (node_hash, neighbor_hash, node_candidate, count) tuples.
        """
        try:
            with self._reader() as cur:
                cur.execute(
                    'SELECT node_hash, neighbor_hash, node_candidate, count '
                    'FROM route_adjacency'
                )
                return cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"Failed to load route adjacency: {e}")
            return []

    # ── Channel names learned from chat ──────────────────────

    def load_channel_names(self, limit: int = 400) -> list[str]:
        """The channel names learned from chat, the longest unmentioned first."""
        try:
            with self._reader() as cur:
                cur.execute('''
                    SELECT name FROM (
                        SELECT name, last_seen FROM channel_names
                        ORDER BY last_seen DESC, name LIMIT ?)
                    ORDER BY last_seen ASC, name
                ''', (max(0, int(limit)),))
                return [row[0] for row in cur.fetchall()]
        except sqlite3.Error as e:
            logger.error(f"Failed to load channel names: {e}")
            return []

    def remember_channel_names(self, names, keep: int = 400) -> None:
        """Store channel names mentioned in chat just now.  Only the ``keep``
        most recently mentioned stay."""
        names = [n for n in dict.fromkeys(names) if n]
        if not names:
            return
        now = datetime.now().isoformat()
        with self.lock:
            try:
                self.cursor.executemany(
                    '''INSERT INTO channel_names (name, first_seen, last_seen) VALUES (?, ?, ?)
                       ON CONFLICT(name) DO UPDATE SET last_seen = excluded.last_seen''',
                    [(n, now, now) for n in names],
                )
                self.cursor.execute(
                    '''DELETE FROM channel_names WHERE name NOT IN (
                           SELECT name FROM channel_names ORDER BY last_seen DESC, name LIMIT ?)''',
                    (max(1, int(keep)),),
                )
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"Failed to store channel names: {e}")

    # ── Steps between repeaters ──────────────────────────────

    def load_path_steps(self) -> list[tuple[str, str, int]]:
        """Every step seen as ``(up, down, count)``."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT up, down, count FROM path_steps')
                return cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"Failed to load path steps: {e}")
            return []

    def batch_upsert_path_steps(self, rows: list[tuple[str, str, int, str]]) -> None:
        """Add sightings of steps: rows of ``(up, down, times seen, timestamp)``."""
        if not rows:
            return
        with self.lock:
            try:
                self.cursor.executemany(
                    '''INSERT INTO path_steps (up, down, count, last_seen) VALUES (?, ?, ?, ?)
                       ON CONFLICT(up, down)
                       DO UPDATE SET count = count + excluded.count, last_seen = excluded.last_seen''',
                    rows,
                )
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"Failed to save path steps: {e}")

    # ── When a repeater was last seen relaying ───────────────

    def load_relay_seen(self) -> list[tuple[str, str, str, str]]:
        """``(key, last seen, before, wide)`` for every repeater seen passing
        a packet on."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT key, last_seen, before, wide FROM relay_seen')
                return cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"Failed to load relay sightings: {e}")
            return []

    def batch_upsert_relay_seen(self, rows: list[tuple[str, str, str, str]]) -> None:
        """Store sightings as they now stand: rows of ``(key, last seen,
        before, wide)``."""
        if not rows:
            return
        with self.lock:
            try:
                self.cursor.executemany(
                    'INSERT OR REPLACE INTO relay_seen (key, last_seen, before, wide) VALUES (?, ?, ?, ?)',
                    rows,
                )
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"Failed to save relay sightings: {e}")

    # ── the hours each node was heard in (meshconsole.quiet) ──────

    NODE_HOURS_READ = '@read'

    def add_node_hours(self, rows: list[tuple[str, int, int]]) -> None:
        """Note sightings: rows of ``(node id, hour, how heard)``.  A node
        heard in more than one way in an hour keeps every way."""
        if not rows:
            return
        with self.lock:
            try:
                self.cursor.executemany(
                    'INSERT INTO node_hours (node_id, hour, how) VALUES (?, ?, ?) '
                    'ON CONFLICT(node_id, hour) DO UPDATE SET how = how | excluded.how',
                    rows,
                )
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"Failed to save sightings: {e}")

    def load_node_hours(self, since: int = 0) -> list[tuple[str, int, int]]:
        """``(node id, hour, how heard)`` for every sighting in or after the
        hour ``since``, the station's own listening marks among them."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT node_id, hour, how FROM node_hours WHERE hour >= ? AND node_id != ?',
                            (int(since), self.NODE_HOURS_READ))
                return cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"Failed to load sightings: {e}")
            return []

    def last_node_hours(self, prefix: str, listening: str = '') -> tuple[dict[str, int], int | None]:
        """The newest hour each node whose id begins with ``prefix`` was
        heard or seen passing a packet on in, and the hour the record
        begins: the oldest sighting of any of them, or the oldest hour the
        station noted itself listening in (its mark is ``listening``) when
        that is older.  ``({}, None)`` when there is no record."""
        like = prefix.replace('%', '').replace('_', '') + '%'
        try:
            with self._reader() as cur:
                cur.execute('SELECT node_id, MAX(hour) FROM node_hours WHERE hour > 0 AND node_id LIKE ? GROUP BY node_id',
                            (like,))
                latest = {row[0]: int(row[1]) for row in cur.fetchall() if row[1] is not None}
                cur.execute('SELECT MIN(hour) FROM node_hours WHERE hour > 0 AND (node_id LIKE ? OR node_id = ?)',
                            (like, listening or like))
                first = cur.fetchone()[0]
        except sqlite3.Error as e:
            logger.error(f"Failed to read when nodes were last heard: {e}")
            return {}, None
        return latest, (int(first) if first is not None else None)

    def node_hours_read(self) -> float | None:
        """How many days of stored traffic have been read into the
        sightings; ``None`` when none has."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT how FROM node_hours WHERE node_id = ? AND hour = 0', (self.NODE_HOURS_READ,))
                row = cur.fetchone()
        except sqlite3.Error as e:
            logger.error(f"Failed to read the sightings mark: {e}")
            return None
        return float(row[0]) if row else None

    def mark_node_hours_read(self, days: float) -> None:
        with self.lock:
            try:
                self.cursor.execute('INSERT OR REPLACE INTO node_hours (node_id, hour, how) VALUES (?, 0, ?)',
                                    (self.NODE_HOURS_READ, int(days)))
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"Failed to save the sightings mark: {e}")

    def prune_node_hours(self, before: int) -> int:
        """Drop the sightings of hours before ``before``."""
        with self.lock:
            try:
                self.cursor.execute('DELETE FROM node_hours WHERE hour < ? AND node_id != ?',
                                    (int(before), self.NODE_HOURS_READ))
                self.conn.commit()
                return self.cursor.rowcount
            except sqlite3.Error as e:
                logger.error(f"Failed to drop old sightings: {e}")
                return 0

    def iter_packets_since(self, since: str, upto: int | None = None, chunk: int = 2000):
        """``(timestamp, backend, sender, raw packet)`` of the rows stored
        at or after ``since`` and no later than row ``upto``, oldest first.
        The raw packet is decoded for MeshCore rows only (``None`` for the
        rest, whose paths say nothing).  Read a chunk at a time so nothing
        else waits on it."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT MIN(rowid), MAX(rowid) FROM packets WHERE timestamp >= ?', (since,))
                low, top = cur.fetchone()
        except sqlite3.Error as e:
            logger.error(f"iter_packets_since failed: {e}")
            return
        if low is None:
            return
        low -= 1
        if upto is not None:
            top = min(top, int(upto))
        while low < top:
            high = min(top, low + chunk)
            try:
                with self._reader() as cur:
                    cur.execute('SELECT timestamp, backend, from_id, raw_packet FROM packets '
                                'WHERE rowid > ? AND rowid <= ? ORDER BY rowid', (low, high))
                    rows = cur.fetchall()
            except sqlite3.Error as e:
                logger.error(f"iter_packets_since failed: {e}")
                return
            for stamp, backend, sender, stored in rows:
                raw = None
                if backend == 'meshcore':
                    try:
                        raw = decode_raw_packet(stored)
                    except Exception:
                        raw = None
                    if not isinstance(raw, dict):
                        raw = None
                yield stamp, backend, sender, raw
            low = high

    def iter_recent_meshcore_raw(self, max_rows: int = 300000, chunk: int = 2000):
        """Raw packets of the newest ``max_rows`` rows that came from MeshCore,
        newest first.  Read a chunk at a time so nothing else waits on it."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT MAX(rowid) FROM packets')
                top = cur.fetchone()[0] or 0
        except sqlite3.Error as e:
            logger.error(f"iter_recent_meshcore_raw failed: {e}")
            return
        floor = max(0, top - max(0, int(max_rows)))
        while top > floor:
            low = max(floor, top - chunk)
            try:
                with self._reader() as cur:
                    cur.execute("SELECT raw_packet FROM packets WHERE rowid > ? AND rowid <= ? "
                                "AND backend = 'meshcore' ORDER BY rowid DESC", (low, top))
                    rows = cur.fetchall()
            except sqlite3.Error as e:
                logger.error(f"iter_recent_meshcore_raw failed: {e}")
                return
            for (stored,) in rows:
                try:
                    raw = decode_raw_packet(stored)
                except Exception:
                    continue
                if isinstance(raw, dict):
                    yield raw
            top = low

    def last_packet_rowid(self) -> int:
        """The row id of the newest stored packet, 0 when there are none."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT MAX(rowid) FROM packets')
                return cur.fetchone()[0] or 0
        except sqlite3.Error as e:
            logger.error(f"last_packet_rowid failed: {e}")
            return 0

    def iter_meshcore_raw_since(self, since: str, upto: int | None = None, chunk: int = 2000):
        """``(timestamp, raw packet)`` of the MeshCore rows stored at or after
        ``since`` and no later than row ``upto``, oldest first.  Read a chunk
        at a time so nothing else waits on it."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT MIN(rowid), MAX(rowid) FROM packets WHERE timestamp >= ?', (since,))
                low, top = cur.fetchone()
        except sqlite3.Error as e:
            logger.error(f"iter_meshcore_raw_since failed: {e}")
            return
        if low is None:
            return
        low -= 1
        if upto is not None:
            top = min(top, int(upto))
        while low < top:
            high = min(top, low + chunk)
            try:
                with self._reader() as cur:
                    cur.execute("SELECT timestamp, raw_packet FROM packets WHERE rowid > ? AND rowid <= ? "
                                "AND backend = 'meshcore' ORDER BY rowid", (low, high))
                    rows = cur.fetchall()
            except sqlite3.Error as e:
                logger.error(f"iter_meshcore_raw_since failed: {e}")
                return
            for stamp, stored in rows:
                try:
                    raw = decode_raw_packet(stored)
                except Exception:
                    continue
                if isinstance(raw, dict):
                    yield stamp, raw
            low = high

    # ── One packet, and the packets behind a channel's messages ──

    def fetch_packet(self, packet_id: int):
        """The packet with this id as the web-facing dict, or None."""
        try:
            with self._reader() as cur:
                cur.execute(f'SELECT {_PACKET_COLS}, rowid FROM packets WHERE rowid = ?', (int(packet_id),))
                row = cur.fetchone()
        except (sqlite3.Error, TypeError, ValueError, OverflowError) as e:
            # OverflowError: an id too large for SQLite's 64-bit integer -> no such packet.
            logger.error(f"fetch_packet failed: {e}")
            return None
        return _row_to_packet(row) if row else None

    def fetch_channel_packet_index(self, channel_name: str, since: str) -> dict:
        """``{(timestamp, from_id): (packet id, raw packet)}`` for the packets
        addressed to a channel since ``since``.  A stored channel message has
        the timestamp and sender of the packet it came in."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT rowid, timestamp, from_id, raw_packet FROM packets '
                            'WHERE to_id = ? AND timestamp >= ?', (f'channel:{channel_name}', since))
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"fetch_channel_packet_index failed: {e}")
            return {}
        return {(ts, from_id): (rowid, stored) for rowid, ts, from_id, stored in rows}

    def fetch_channel_people(self, channel_name: str, days: int = 7, backend: str | None = None) -> list[dict]:
        """Who has spoken on a channel lately: ``[{from_id, messages, last}]``,
        most recent first."""
        params: list = [f'channel:{channel_name}', (datetime.now() - timedelta(days=days)).isoformat()]
        clause = ''
        if backend:
            clause = ' AND backend = ?'
            params.append(backend)
        try:
            with self._reader() as cur:
                cur.execute(f'''
                    SELECT from_id, COUNT(*), MAX(timestamp) FROM messages
                    WHERE to_id = ? AND timestamp >= ?{clause}
                    GROUP BY from_id ORDER BY MAX(timestamp) DESC
                ''', params)
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"fetch_channel_people failed: {e}")
            return []
        return [{'from_id': r[0], 'messages': r[1], 'last': r[2]} for r in rows if r[0]]

    # ── Network health queries (v3.11.0) ─────────────────────

    def fetch_network_health(self, backend=None):
        """Return network health metrics for the last hour."""
        try:
            # One pass over the last hour's rows via the timestamp index.
            # The unary plus stops SQLite picking the from_id index for the
            # GROUP BY, which turned this into a scan of the whole table.
            where = 'WHERE timestamp >= ?'
            params = [_cutoff_iso(1)]
            if backend:
                where += ' AND backend = ?'
                params.append(backend)
            with self._reader() as cur:
                cur.execute(
                    f'SELECT from_id, COUNT(*) FROM packets {where} GROUP BY +from_id',
                    params,
                )
                per_node = cur.fetchall()
            packets_last_hour = sum(cnt for _, cnt in per_node)
            # Packets filed under a placeholder (overheard traffic whose
            # sender nobody can name) count as traffic, not as a node.
            per_node = [r for r in per_node if r[0] not in PLACEHOLDER_NODE_IDS]
            nodes_last_hour = len(per_node)
            busiest_node, busiest_count = max(
                per_node, key=lambda r: r[1], default=(None, 0))
            return {
                'nodes_last_hour': nodes_last_hour,
                'packets_last_hour': packets_last_hour,
                'packet_rate': round(packets_last_hour / 60, 1),
                'busiest_node': busiest_node,
                'busiest_count': busiest_count,
            }
        except sqlite3.Error as e:
            logger.error(f"Error fetching network health: {e}")
            return {}

    # ── Conversation queries (v3.8.0) ────────────────────────

    def fetch_conversations(self, local_node_ids: list[str] | None = None):
        """Return unique conversation threads with last message.

        A conversation is any exchange between a local node and another
        node.  Groups by the OTHER node, sorted by most recent message.
        """
        if not local_node_ids:
            return []
        local_node_ids = list(local_node_ids)
        try:
            placeholders = ','.join('?' * len(local_node_ids))
            with self._reader() as cur:
                cur.execute(f'''
                    SELECT
                        CASE WHEN from_id IN ({placeholders}) THEN to_id ELSE from_id END AS other_id,
                        message,
                        timestamp,
                        backend,
                        MAX(timestamp) AS last_ts
                    FROM messages
                    WHERE (from_id IN ({placeholders}) OR to_id IN ({placeholders}))
                      AND to_id NOT IN ('^all', 'broadcast', 'all')
                      AND to_id NOT LIKE 'channel:%'
                    GROUP BY other_id
                    ORDER BY last_ts DESC
                ''', local_node_ids * 3)
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"Error fetching conversations: {e}")
            return []
        conversations = []
        for row in rows:
            other_id = row[0]
            if other_id in local_node_ids:
                continue
            conversations.append({
                'node_id': other_id,
                'last_message': row[1] or '',
                'timestamp': row[2] or '',
                'backend': row[3] or '',
            })
        return conversations

    def fetch_thread(self, node_id: str, local_node_ids: list[str] | None = None, limit: int = 50):
        """Return messages between us and a specific node, chronological order."""
        if not local_node_ids:
            return []
        local_node_ids = list(local_node_ids)
        limit = clamp_limit(limit, default=50)
        try:
            placeholders = ','.join('?' * len(local_node_ids))
            with self._reader() as cur:
                cur.execute(f'''
                    SELECT timestamp, from_id, to_id, message, backend, device_id
                    FROM messages
                    WHERE ((from_id IN ({placeholders}) AND to_id = ?)
                        OR (from_id = ? AND to_id IN ({placeholders})))
                    ORDER BY timestamp DESC
                    LIMIT ?
                ''', [*local_node_ids, node_id, node_id, *local_node_ids, limit])
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"Error fetching thread: {e}")
            return []
        messages = [{
            'timestamp': row[0],
            'from_id': row[1],
            'to_id': row[2],
            'message': row[3],
            'backend': row[4] or '',
            'device_id': row[5] or '',
            'is_self': row[1] in local_node_ids,
        } for row in rows]
        return list(reversed(messages))

    def fetch_channel_conversations(self):
        """Return channel threads split by backend, with count (48h) and last sender."""
        try:
            cutoff = (datetime.now() - timedelta(hours=48)).isoformat()
            with self._reader() as cur:
                cur.execute('''
                    SELECT to_id, backend, COUNT(*) AS msg_count, MAX(timestamp) AS last_ts
                    FROM messages
                    WHERE to_id LIKE 'channel:%'
                      AND to_id != 'channel:'
                      AND to_id NOT GLOB 'channel:ch[0-9]'
                      AND timestamp >= ?
                    GROUP BY to_id, backend
                    ORDER BY last_ts DESC
                ''', (cutoff,))
                summary_rows = cur.fetchall()
                results = []
                for row in summary_rows:
                    to_id = row[0]
                    backend = row[1] or ''
                    cur.execute(
                        'SELECT message, from_id FROM messages WHERE to_id = ? AND backend = ? '
                        'ORDER BY timestamp DESC LIMIT 1',
                        (to_id, row[1])
                    )
                    last = cur.fetchone()
                    results.append({
                        'channel_name': to_id.replace('channel:', '', 1),
                        'channel_key': to_id,
                        'backend': backend,
                        'last_message': last[0] if last else '',
                        'last_timestamp': row[3] or '',
                        'last_sender_id': last[1] if last else '',
                        'message_count': row[2],
                    })
            return results
        except sqlite3.Error as e:
            logger.error(f"Error fetching channel conversations: {e}")
            return []

    def fetch_channel_messages(self, channel_name: str, limit: int = 1000, hours: int = 48,
                               search: str | None = None, backend: str | None = None):
        """Return messages for a specific channel, chronological order."""
        limit = clamp_limit(limit)
        try:
            hours = max(0.1, min(float(hours), 24 * 3660))
        except (TypeError, ValueError):
            hours = 48
        try:
            channel_key = f'channel:{channel_name}'
            cutoff = (datetime.now() - timedelta(hours=hours)).isoformat()
            params: list = [channel_key, cutoff]
            clause = ''
            if search:
                # Literal substring match: escape LIKE wildcards in user input.
                esc = str(search).replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')
                clause = " AND message LIKE ? ESCAPE '\\'"
                params.append(f'%{esc}%')
            if backend:
                clause += ' AND backend = ?'
                params.append(backend)
            params.append(limit)
            with self._reader() as cur:
                cur.execute(f'''
                    SELECT timestamp, from_id, to_id, message, backend, device_id
                    FROM messages
                    WHERE to_id = ? AND timestamp >= ?{clause}
                    ORDER BY timestamp DESC
                    LIMIT ?
                ''', params)
                rows = cur.fetchall()
            return list(reversed([{
                'timestamp': row[0],
                'from_id': row[1],
                'to_id': row[2],
                'message': row[3],
                'backend': row[4] or '',
                'device_id': row[5] or '',
            } for row in rows]))
        except sqlite3.Error as e:
            logger.error(f"Error fetching channel messages: {e}")
            return []

    def fetch_channel_mentions(self, days: int = 30, limit: int = 3000):
        """Recent channel messages that name a channel ('#something').

        Channel chat only -- never direct messages -- newest first."""
        try:
            cutoff = (datetime.now() - timedelta(days=days)).isoformat()
            with self._reader() as cur:
                cur.execute('''
                    SELECT message FROM messages
                    WHERE to_id LIKE 'channel:%' AND timestamp >= ? AND message LIKE '%#%'
                    ORDER BY timestamp DESC
                    LIMIT ?
                ''', (cutoff, clamp_limit(limit, 3000)))
                return [row[0] for row in cur.fetchall() if row[0]]
        except sqlite3.Error as e:
            logger.error(f"Error fetching channel mentions: {e}")
            return []

    def fetch_channel_speakers(self, since: str) -> list[tuple[str, str]]:
        """``(sender name, newest timestamp)`` for the MeshCore channel messages
        stored at or after ``since``.

        A MeshCore channel message names its sender in its text only, and a
        delivered one is stored under that name.  One sent from here is
        stored under the radio's ID and is left out."""
        try:
            with self._reader() as cur:
                cur.execute('''
                    SELECT from_id, MAX(timestamp) FROM packets
                    WHERE port_name = 'TEXT_MESSAGE' AND timestamp >= ?
                      AND backend = 'meshcore' AND to_id LIKE 'channel:%'
                    GROUP BY from_id
                ''', (since,))
                return [(name, when) for name, when in cur.fetchall()
                        if name and when and not name.startswith(('!', 'mc:'))]
        except sqlite3.Error as e:
            logger.error(f"Error fetching channel speakers: {e}")
            return []

    def count_channel_messages(self, name: str, since: str) -> int:
        """How many MeshCore channel messages were stored under ``name`` at or
        after ``since``."""
        try:
            with self._reader() as cur:
                cur.execute('''
                    SELECT COUNT(*) FROM packets
                    WHERE port_name = 'TEXT_MESSAGE' AND from_id = ? AND timestamp >= ?
                      AND backend = 'meshcore' AND to_id LIKE 'channel:%'
                ''', (name, since))
                return int(cur.fetchone()[0] or 0)
        except sqlite3.Error as e:
            logger.error(f"Error counting channel messages: {e}")
            return 0

    def fetch_group_packets(self, since: str) -> list[tuple[str, dict]]:
        """``(timestamp, raw packet)`` of the MeshCore group packets stored at or
        after ``since``, oldest first."""
        try:
            with self._reader() as cur:
                cur.execute('''
                    SELECT timestamp, raw_packet FROM packets
                    WHERE port_name = 'GRP_TXT' AND timestamp >= ? AND backend = 'meshcore'
                    ORDER BY timestamp
                ''', (since,))
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"Error fetching group packets: {e}")
            return []
        out = []
        for stamp, stored in rows:
            try:
                raw = decode_raw_packet(stored)
            except Exception:
                continue
            if isinstance(raw, dict):
                out.append((stamp, raw))
        return out

    # ── Regions nearby repeaters pass on ─────────────────────────

    def store_region_answers(self, device_id: str, entries, when: str, note: str = '',
                             keep_days: int = 30) -> None:
        """Record one asking round of a station radio: what each repeater that
        answered the call said.  A repeater that did not answer this time keeps
        the regions it gave before.  Repeaters not found for ``keep_days`` are
        forgotten."""
        device_id = str(device_id or '')
        entries = [e for e in (entries or ()) if isinstance(e, dict) and e.get('key')]
        cutoff = (datetime.fromisoformat(when) - timedelta(days=keep_days)).isoformat()
        with self.lock:
            try:
                for e in entries:
                    key = str(e['key']).lower()
                    if e.get('answered'):
                        self.cursor.execute(
                            '''INSERT INTO region_carriers
                                   (repeater, device_id, regions, unscoped, snr, snr_there, note, asked_at, answered_at)
                               VALUES (?, ?, ?, ?, ?, ?, '', ?, ?)
                               ON CONFLICT(repeater, device_id) DO UPDATE SET
                                   regions = excluded.regions, unscoped = excluded.unscoped, snr = excluded.snr,
                                   snr_there = excluded.snr_there, note = '', asked_at = excluded.asked_at,
                                   answered_at = excluded.answered_at''',
                            (key, device_id, json.dumps(list(e.get('regions') or ())), 1 if e.get('unscoped') else 0,
                             e.get('snr'), e.get('snr_there'), when, when))
                    else:
                        self.cursor.execute(
                            '''INSERT INTO region_carriers (repeater, device_id, snr, snr_there, note, asked_at)
                               VALUES (?, ?, ?, ?, ?, ?)
                               ON CONFLICT(repeater, device_id) DO UPDATE SET
                                   snr = excluded.snr, snr_there = excluded.snr_there, note = excluded.note,
                                   asked_at = excluded.asked_at''',
                            (key, device_id, e.get('snr'), e.get('snr_there'), str(e.get('note') or ''), when))
                self.cursor.execute(
                    '''INSERT INTO region_asks (device_id, asked_at, found, note) VALUES (?, ?, ?, ?)
                       ON CONFLICT(device_id) DO UPDATE SET asked_at = excluded.asked_at,
                           found = excluded.found, note = excluded.note''',
                    (device_id, when, len(entries), str(note or '')))
                self.cursor.execute('DELETE FROM region_carriers WHERE asked_at < ?', (cutoff,))
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"Failed to store region answers: {e}")

    def load_region_carriers(self) -> list[dict]:
        """Every repeater a station radio has asked, the most recently asked first."""
        try:
            with self._reader() as cur:
                cur.execute('''SELECT repeater, device_id, regions, unscoped, snr, snr_there, note, asked_at, answered_at
                               FROM region_carriers ORDER BY asked_at DESC, repeater''')
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"Failed to load region carriers: {e}")
            return []
        out = []
        for repeater, device_id, regions, unscoped, snr, snr_there, note, asked_at, answered_at in rows:
            try:
                names = json.loads(regions) if regions else []
            except ValueError:
                names = []
            out.append({'key': repeater, 'device_id': device_id,
                        'regions': [n for n in names if isinstance(n, str)] if isinstance(names, list) else [],
                        'unscoped': bool(unscoped), 'snr': snr, 'snr_there': snr_there, 'note': note or '',
                        'asked_at': asked_at, 'answered_at': answered_at})
        return out

    def load_region_asks(self) -> dict[str, dict]:
        """When each station radio last asked: ``{device_id: {'asked_at', 'found', 'note'}}``."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT device_id, asked_at, found, note FROM region_asks')
                return {d: {'asked_at': a, 'found': f or 0, 'note': n or ''} for d, a, f, n in cur.fetchall()}
        except sqlite3.Error as e:
            logger.error(f"Failed to load region asks: {e}")
            return {}

    def note_region_ask(self, device_id: str, when: str, note: str) -> None:
        """Record an asking round that could not be made, with the reason."""
        with self.lock:
            try:
                self.cursor.execute(
                    '''INSERT INTO region_asks (device_id, asked_at, found, note) VALUES (?, ?, 0, ?)
                       ON CONFLICT(device_id) DO UPDATE SET asked_at = excluded.asked_at,
                           found = 0, note = excluded.note''',
                    (str(device_id or ''), when, str(note or '')))
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"Failed to note a region ask: {e}")

    # ── Packets sent to one region ────────────────────────────────

    def iter_scoped_packets(self, since: str):
        """The stored packets that were sent to one region and heard at or
        after ``since``, oldest first: dicts with ``id``, ``timestamp``,
        ``from_id``, ``to_id``, ``port_name``, ``text``, ``device_id`` and the
        decoded ``raw`` packet."""
        try:
            with self._reader() as cur:
                cur.execute("SELECT p.rowid, p.timestamp, p.from_id, p.to_id, p.port_name, p.payload, p.device_id, "
                            "p.raw_packet FROM scoped_packets s JOIN packets p ON p.rowid = s.packet_id "
                            "WHERE s.timestamp >= ? AND s.packet_id > 0 AND p.timestamp = s.timestamp "
                            "ORDER BY p.rowid", (since,))
                rows = cur.fetchall()
        except sqlite3.Error as e:
            logger.error(f"iter_scoped_packets failed: {e}")
            return
        for rowid, stamp, from_id, to_id, port_name, text, device_id, stored in rows:
            try:
                raw = decode_raw_packet(stored)
            except Exception:
                continue
            if isinstance(raw, dict):
                yield {'id': rowid, 'timestamp': stamp, 'from_id': from_id, 'to_id': to_id, 'port_name': port_name,
                       'text': text or '', 'device_id': device_id or '', 'raw': raw}

    def backfill_scoped_packets(self, days: float = 7, stop: 'threading.Event | None' = None, chunk: int = 2000) -> int:
        """Once for a database: go through the MeshCore packets of the last
        ``days`` that were stored before packets sent to a region were noted
        as they arrive, and note those.  Returns how many it found; 0 at once
        when it has been done before."""
        try:
            with self._reader() as cur:
                cur.execute('SELECT 1 FROM scoped_packets WHERE packet_id = 0')
                if cur.fetchone():
                    return 0
                since = (datetime.now() - timedelta(days=days)).isoformat()
                cur.execute('SELECT MIN(rowid), MAX(rowid) FROM packets WHERE timestamp >= ?', (since,))
                low, top = cur.fetchone()
        except sqlite3.Error as e:
            logger.error(f"backfill_scoped_packets failed: {e}")
            return 0
        found = 0
        low = (low or 1) - 1
        top = top or 0
        while low < top:
            if stop is not None and stop.is_set():
                return found                              # not finished: looked at again next time
            high = min(top, low + chunk)
            try:
                with self._reader() as cur:
                    cur.execute("SELECT rowid, timestamp, raw_packet FROM packets WHERE rowid > ? AND rowid <= ? "
                                "AND backend = 'meshcore' ORDER BY rowid", (low, high))
                    rows = cur.fetchall()
            except sqlite3.Error as e:
                logger.error(f"backfill_scoped_packets failed: {e}")
                return found
            marks = []
            for rowid, stamp, stored in rows:
                try:
                    raw = decode_raw_packet(stored)
                except Exception:
                    continue
                if scope_of(raw) is not None:
                    marks.append((rowid, stamp))
            if marks:
                with self.lock:
                    self.cursor.executemany('INSERT OR IGNORE INTO scoped_packets (packet_id, timestamp) VALUES (?, ?)', marks)
                    self.conn.commit()
                found += len(marks)
            low = high
        with self.lock:
            try:
                self.cursor.execute('INSERT OR IGNORE INTO scoped_packets (packet_id, timestamp) VALUES (0, ?)',
                                    (datetime.now().isoformat(),))
                self.scoped_generation += 1
                self.conn.commit()
            except sqlite3.Error as e:
                logger.error(f"backfill_scoped_packets failed: {e}")
        return found

    # ── Shutdown ──────────────────────────────────────────────────

    def _close_read_pool(self):
        with self._read_pool_lock:
            conns, self._read_conns = self._read_conns, []
        # Close the idle connections.  One that is in use belongs to the
        # thread reading with it: closing it from here, in the middle of that
        # thread's query, can crash the interpreter.  _reader() closes it on
        # return when the handler is closed; after a compact it is dropped
        # from tracking here and garbage-collected once its query finishes.
        del conns
        while True:
            try:
                conn = self._read_pool.get_nowait()
            except queue.Empty:
                break
            try:
                conn.close()
            except sqlite3.Error:
                pass

    def close(self):
        """Stop background work and close every connection.  Idempotent."""
        if self._closed:
            return
        self.stop_prune_thread()
        with self.lock:
            self._closed = True
            try:
                try:
                    self.conn.execute('PRAGMA analysis_limit=400')
                    self.conn.execute('PRAGMA optimize')
                except sqlite3.Error:
                    pass
                self.conn.close()
            except sqlite3.Error as e:
                logger.error(f"Error closing database connection: {e}")
        self._close_read_pool()
