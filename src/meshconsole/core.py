#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MeshConsole Core / Orchestrator
--------------------------------
Central orchestrator: owns the radio backends, the database, the in-memory
packet feed, live-event fan-out, alerts and the supervisor that keeps every
radio connected.

The heavy lifting lives in focused modules; this file wires them together
and keeps the public surface the web layer, the CLI and older integrations
rely on:

    errors            MeshtasticToolError and friends
    logging_setup     configure_logging
    config            MeshConsoleConfig, config/data path resolution
    devices           device config -> backend instances, hot-plug scanner
    supervisor        BackendSupervisor (health checks, reconnect, back-off)
    packet_store      RecentPackets, DB row hydration, DM predicate
    sse               SSEBroker, live-map trail builder
    geo               GeoResolver
    route_analyzer    RouteAnalyzer
    route_decoder     RouteDecoder
    mesh_graph        build_mesh_graph
    alerts            AlertManager

Author: M9WAV
License: MIT
"""

import atexit
import base64
import json
import logging
import os
import queue
import signal
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

from meshconsole import memory
from meshconsole.alerts import AlertManager
from meshconsole.backend.base import MeshBackend, contacts_snapshot
from meshconsole.config import DEFAULT_CONFIG_FILE, NODE_LIST_DAYS, MeshConsoleConfig
from meshconsole.database import PLACEHOLDER_NODE_IDS, DatabaseHandler, decode_raw_packet
from meshconsole.devices import (
    HotplugScanner,
    backend_for_detected,
    build_backends,
    create_backend_from_config,
)
from meshconsole.errors import (
    MeshConsoleError,
    MeshtasticToolError,
    TracerouteBusyError,
    UnknownDeviceError,
)
from meshconsole.geo import GeoResolver
from meshconsole.logging_setup import configure_logging
from meshconsole.mesh_graph import build_device_edge_counts, build_mesh_graph
from meshconsole.models import BackendType, UnifiedPacket
from meshconsole.packet_store import RecentPackets, is_dm_packet
from meshconsole.backbone import BUCKET, KEEP, Backbone
from meshconsole.path_solver import STATION, PathSolver, is_travelled, path_hash_size
from meshconsole import contacts as contact_rules
from meshconsole.quiet import LISTENING, Sightings, days_kept, survey

# Stored traffic is gone through this far back for repeaters seen relaying,
# or as far as the station's period if that is longer.
RELAY_HISTORY_DAYS = 90
# Stored packets read for sightings between two pauses (see _backfill_sightings).
SIGHTINGS_BURST = 25
# A call for repeaters that nobody answered is made again this many minutes
# later, this many times, before the station goes back to its usual interval.
REGION_RETRY_MINUTES = 30
REGION_RETRIES = 3
from meshconsole.regions import RegionBook
from meshconsole.route_analyzer import RouteAnalyzer
from meshconsole.route_decoder import RouteDecoder
from meshconsole.sse import SSEBroker, build_trail
from meshconsole.supervisor import BackendSupervisor

# What to call a sender that stands for no particular node.
_PLACEHOLDER_NAMES = {'mc:mesh': 'Mesh Network'}

# Set up module-level logger
logger = logging.getLogger(__name__)

__all__ = [
    'MeshtasticTool',
    'MeshConsole',
    'MeshtasticToolError',
    'MeshConsoleError',
    'TracerouteBusyError',
    'UnknownDeviceError',
    'GeoResolver',
    'RouteAnalyzer',
    'configure_logging',
    'main',
    'DEFAULT_CONFIG_FILE',
]

_TEXT_PORTS = ('TEXT_MESSAGE', 'TEXT_MESSAGE_APP')
_NODEINFO_PORTS = ('NODEINFO', 'NODEINFO_APP')
_PACKET_QUEUE_MAX = 10000
_STOP = object()


def _package_version() -> str:
    try:
        from meshconsole import __version__
        return __version__
    except Exception:
        return 'unknown'


class MeshtasticTool:
    """The MeshConsole orchestrator.

    The class name is historical (v1/v2 were Meshtastic-only); ``MeshConsole``
    is an alias.  ``self.backends`` is a list of :class:`MeshBackend`
    instances of any type and number.

    Threading model
    ~~~~~~~~~~~~~~~
    * Each backend receives on its own thread (Meshtastic: the library's
      publishing thread; MeshCore: a private asyncio loop).  Those threads
      only *enqueue* packets.
    * One packet-worker thread drains the queue and does everything else
      (database, route learning, alerts, feed, live events), so packet
      handling is serialised and never stalls a radio's reader.
    * One supervisor thread health-checks the backends; reconnects run on
      short-lived threads of their own.
    * Web request threads read through the snapshot/lookup methods below.
    """

    def __init__(self, device_ip=None, serial_port=None, connection_type=None,
                 sender_filter=None, config_file=None,
                 web_enabled=False, verbose=False):
        # Before any worker thread exists: see meshconsole.memory.
        memory.limit_arenas()
        self.settings = MeshConsoleConfig(config_file)
        # The raw ConfigParser; the web layer reads [Security] etc. from it.
        self.config = self.settings.parser
        self.config_file = self.settings.config_file

        # Legacy single-device settings: explicit argument > environment > config
        self.connection_type = connection_type or self.settings.connection_type
        self.device_ip = device_ip or self.settings.device_ip
        self.serial_port = serial_port or self.settings.serial_port or None
        self.sender_filter = sender_filter or self.settings.sender_filter
        self.web_enabled = bool(
            web_enabled
            or os.getenv('MESHTASTIC_WEB_ENABLED', 'False').lower() == 'true'
        )
        self.verbose = verbose

        # Web server
        self.web_host = self.settings.web_host
        self.web_port = self.settings.web_port

        # Database
        self.max_packets_memory = max(1, self.settings.max_packets_memory)
        self.db_file = self.settings.database_file
        self.db_max_age_days = self.settings.db_max_age_days
        self.db_messages_max_age_days = self.settings.db_messages_max_age_days
        self.db_max_size_mb = self.settings.db_max_size_mb
        self.db_prune_interval = self.settings.db_prune_interval_seconds

        # Privacy
        self.hide_dm_from_feed = self.settings.hide_dm_from_feed

        # ── Shared state ─────────────────────────────────────────
        self._packets = RecentPackets()
        self.db_handler = DatabaseHandler(self.db_file)
        # One-shot backfill of nodes_live from existing packet history so
        # eligibility/Cinema work straight away on legacy DBs.
        try:
            self.db_handler.backfill_nodes_live()
        except Exception as e:
            logger.warning(f"nodes_live backfill skipped: {e}")
        self._start_retention()

        # The region names this station knows: those nearby repeaters gave
        # when asked, and the operator's (see meshconsole.regions).
        self.regions = RegionBook()
        self.region_generation = 0
        self._region_job: dict = {'running': False}
        self._region_lock = threading.Lock()
        self._region_ask_hours = self.settings.region_ask_hours
        self._region_next_check = 0.0
        self._region_tried: dict[str, float] = {}       # when each radio last asked on its own
        self._region_retries: dict[str, int] = {}       # rounds since, each asked early after an empty one
        self._load_regions()
        # Stale contacts taken out of the MeshCore radios' lists, when the
        # operator has asked for that (see meshconsole.contacts).
        self._contacts_mode = self.settings.contacts_clear
        self._contacts_next_check = 0.0
        self._contacts_cleared: dict[str, float] = {}   # when each radio's list was last gone through
        self._contacts_busy = threading.Lock()
        self.contact_reports: dict[str, dict] = {}      # what was found on each, the last time

        # Called with each packet as it arrives, after it is stored.
        self.packet_listeners: list = []
        self.route_analyzer = RouteAnalyzer(self.db_handler)
        # Names the repeaters on a path from links seen on fully named paths,
        # and knows which nodes are still about: heard or seen relaying
        # within the station's period ([Web] hide_nodes_after_days).
        self.path_solver = PathSolver(self.db_handler, keep_days=self.settings.hide_nodes_after_days)
        # Counts the packets each trunk between repeaters carries.
        self.backbone = Backbone(self.path_solver)
        # Notes the hours each node is heard in, which is what a node's
        # normal is read from when it goes quiet (see meshconsole.quiet).
        self.sightings = Sightings(self.db_handler)
        # Set when shutting down: whatever is reading stored history stops.
        self._closing = threading.Event()
        self._history = threading.Thread(target=self._read_history, args=(self.db_handler.last_packet_rowid(),),
                                         name='path-history', daemon=True)
        self._history.start()
        self._route_decoder = RouteDecoder(self, build_lookup=self._call_build_route_lookup,
                                           current=self.is_current_key)
        self._sse = SSEBroker(max_subscribers=self.settings.sse_max_clients)

        self._init_traceroute_state()
        self._is_traceroute_mode = False

        self.server_start_time = datetime.now()
        self.connection_start_time = None
        self._cleaned_up = False
        self._cleanup_lock = threading.Lock()

        # Alerts
        self.alerts = AlertManager(self.settings.alerts, resolve_name=self._resolve_node_name)

        # Packet pipeline: backends enqueue, one worker handles.
        self._packet_queue: queue.Queue = queue.Queue(maxsize=_PACKET_QUEUE_MAX)
        self._packets_dropped = 0
        self._last_drop_log = 0.0
        self._packet_worker = threading.Thread(
            target=self._packet_worker_loop, name="packet-worker", daemon=True)
        self._packet_worker.start()

        # ── Backends ─────────────────────────────────────────────
        self.backends: list[MeshBackend] = []
        self.backend_mode = self.settings.backend_mode
        if self.backend_mode == 'feeders':
            # No radio of its own: what it hears comes from feeders, and
            # those are MeshCore radios.
            self.backend_mode = 'meshcore'
        self._device_source = self.settings.device_config_source()
        self._auto_mode = self._device_source == 'auto'
        # (config dict, backend) for every explicitly configured device
        self._configured: list[tuple[dict, MeshBackend]] = []
        self._hotplug = HotplugScanner(interval=30.0)
        self._hotplug_busy = threading.Lock()
        self._auto_backends: list[MeshBackend] = []   # adopted by auto-detection

        self.supervisor = BackendSupervisor(
            lambda: self.backends,
            on_state_change=self._on_backend_state,
            on_tick=self._on_supervisor_tick,
        )
        self._background_started = False

        for cfg in self._get_device_configs():
            self._add_configured_backend(cfg)

        if self._auto_mode:
            logger.info("MeshConsole initialized (auto mode: USB radios are detected when plugged in).")
        else:
            logger.info(
                f"MeshConsole initialized (backend mode: {self.backend_mode}, "
                f"{len(self.backends)} backend(s)).")

    # ══════════════════════════════════════════════════════════════
    # Set-up helpers
    # ══════════════════════════════════════════════════════════════

    def _start_retention(self) -> None:
        """Start background pruning if any retention limit is configured."""
        if not (self.db_max_age_days > 0 or self.db_messages_max_age_days > 0
                or self.db_max_size_mb > 0):
            return
        db = self.db_handler
        try:
            if hasattr(db, 'start_retention'):
                db.start_retention(
                    self.db_max_age_days,
                    messages_max_age_days=self.db_messages_max_age_days,
                    max_db_size_mb=self.db_max_size_mb,
                    interval_seconds=self.db_prune_interval,
                )
            elif self.db_max_age_days > 0 and hasattr(db, 'start_prune_thread'):
                db.start_prune_thread(self.db_max_age_days, self.db_prune_interval)
            logger.info(
                f"Database retention enabled (packets: {self.db_max_age_days or 'unlimited'} days, "
                f"messages: {self.db_messages_max_age_days or 'unlimited'} days, "
                f"size cap: {self.db_max_size_mb or 'none'} MB)")
        except Exception as e:
            logger.error(f"Could not start database retention: {e}")

    def _get_device_configs(self) -> list[dict]:
        """Device definitions from the environment / config (see config.py).

        For the legacy ``[Device]`` section the constructor arguments
        (``--ip`` / ``--usb`` / ``--port``) override the configured values.
        """
        configs = self.settings.get_device_configs()
        if self._device_source == 'legacy':
            for cfg in configs:
                if cfg.get('type') == 'meshtastic':
                    cfg['connection_type'] = self.connection_type
                    cfg['ip'] = self.device_ip
                    cfg['serial_port'] = self.serial_port or ''
        # Radios on other computers, when the station takes them: these are
        # added to whatever radios it has of its own, however those are found.
        return configs + self.settings.get_feeder_configs()

    def _wire_backend(self, backend: MeshBackend) -> None:
        backend.on_packet_received(self._make_packet_handler(backend))
        backend.on_traceroute_result(
            lambda result, _b=backend: self._on_traceroute_result(_b, result))
        if hasattr(backend, 'is_traceroute_mode'):
            backend.is_traceroute_mode = self._is_traceroute_mode

    def _add_configured_backend(self, cfg: dict) -> MeshBackend | None:
        backends, problems = build_backends(
            [cfg], db_handler=self.db_handler,
            sender_filter=self.sender_filter, verbose=self.verbose)
        for problem in problems:
            logger.error(f"Skipping device — {problem}")
        if not backends:
            return None
        backend = backends[0]
        if backend.is_feeder and any(
                getattr(b, 'is_feeder', False) and b.same_key_as(backend) for b in self.backends):
            # A key names one radio: with two the same, the second could
            # never be told from the first.
            logger.error(f"Skipping device — {backend.device_id}: another feeder has the same key")
            return None
        self._wire_backend(backend)
        self.backends.append(backend)
        self._configured.append((cfg, backend))
        return backend

    def _ensure_backends(self) -> None:
        """Re-create configured backends that were removed from the list.

        Older WSGI wrappers "reset" a radio by assigning ``None`` to
        ``_meshcore_backend`` and calling ``_connect_interface()`` again.
        """
        for i, (cfg, backend) in enumerate(list(self._configured)):
            if backend in self.backends:
                continue
            try:
                fresh = create_backend_from_config(
                    cfg, db_handler=self.db_handler,
                    sender_filter=self.sender_filter, verbose=self.verbose)
            except Exception as e:
                logger.error(f"Could not re-create backend: {e}")
                continue
            self._wire_backend(fresh)
            self.backends.append(fresh)
            self._configured[i] = (cfg, fresh)

    # ══════════════════════════════════════════════════════════════
    # Backward-compatible attributes
    # ══════════════════════════════════════════════════════════════

    @property
    def latest_packets(self) -> list[dict]:
        """The live feed window (oldest first).  Read it under
        ``latest_packets_lock``; prefer :meth:`snapshot_packets`."""
        return self._store.items

    @latest_packets.setter
    def latest_packets(self, value):
        self._store.items = list(value)

    @property
    def latest_packets_lock(self) -> threading.Lock:
        return self._store.lock

    @property
    def _store(self) -> RecentPackets:
        store = self.__dict__.get('_packets')
        if store is None:
            store = self.__dict__['_packets'] = RecentPackets()
        return store

    @property
    def _backend(self):
        """Return the first Meshtastic backend, or None."""
        return next((b for b in self.backends if b.backend_type == BackendType.MESHTASTIC), None)

    @_backend.setter
    def _backend(self, value):
        """Replace or remove the Meshtastic backends (legacy compat)."""
        self.backends = [b for b in self.backends if b.backend_type != BackendType.MESHTASTIC]
        if value is not None:
            self.backends.insert(0, value)

    @property
    def _meshcore_backend(self):
        """Return the first MeshCore backend, or None."""
        return next((b for b in self.backends if b.backend_type == BackendType.MESHCORE), None)

    @_meshcore_backend.setter
    def _meshcore_backend(self, value):
        """Replace or remove the MeshCore backends (legacy compat)."""
        self.backends = [b for b in self.backends if b.backend_type != BackendType.MESHCORE]
        if value is not None:
            self.backends.append(value)

    @property
    def interface(self):
        mt = self._backend
        return mt.interface if mt else None

    @interface.setter
    def interface(self, value):
        mt = self._backend
        if mt:
            mt.interface = value

    @property
    def local_node_id(self):
        for b in self.backends:
            if b.local_node_id:
                return b.local_node_id
        return None

    @local_node_id.setter
    def local_node_id(self, value):
        mt = self._backend
        if mt:
            mt._local_node_id = value

    @property
    def node_name_map(self):
        """Merge node_name_map from all Meshtastic backends."""
        merged = {}
        for b in self.backends:
            if b.backend_type == BackendType.MESHTASTIC and hasattr(b, 'node_name_map'):
                merged.update(dict(b.node_name_map))
        return merged

    @property
    def node_short_name_map(self):
        """Merge node_short_name_map from all Meshtastic backends."""
        merged = {}
        for b in self.backends:
            if b.backend_type == BackendType.MESHTASTIC and hasattr(b, 'node_short_name_map'):
                merged.update(dict(b.node_short_name_map))
        return merged

    @property
    def is_connected(self):
        return any(b.is_connected for b in self.backends)

    def get_local_node_ids(self) -> list[str]:
        """Return all local node IDs across all backends."""
        return [b.local_node_id for b in self.backends if b.local_node_id]

    # ══════════════════════════════════════════════════════════════
    # Packet pipeline
    # ══════════════════════════════════════════════════════════════

    def _make_packet_handler(self, backend):
        """Create the callback a backend calls for every received packet.

        It only stamps the device and enqueues: the backend's reader thread
        (for MeshCore, its asyncio loop) is never blocked on the database.
        """
        def handler(packet: UnifiedPacket):
            packet.device_id = backend.device_id
            self._enqueue_packet(packet)
        return handler

    def _enqueue_packet(self, packet: UnifiedPacket) -> None:
        try:
            self._packet_queue.put_nowait(packet)
        except queue.Full:
            self._packets_dropped += 1
            now = time.monotonic()
            if now - self._last_drop_log > 30:
                self._last_drop_log = now
                logger.error(
                    f"Packet queue full; {self._packets_dropped} packet(s) dropped so far")

    def _packet_worker_loop(self) -> None:
        q = self._packet_queue
        while True:
            packet = q.get()
            try:
                if packet is _STOP:
                    return
                self._handle_backend_packet(packet)
            except Exception as e:
                logger.exception(f"Unhandled error processing packet: {e}")
            finally:
                q.task_done()

    def drain_packets(self, timeout: float = 5.0) -> bool:
        """Wait until every queued packet has been handled (tests, shutdown)."""
        deadline = time.monotonic() + timeout
        while self._packet_queue.unfinished_tasks:
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.005)
        return True

    @staticmethod
    def _packet_to_dict(packet: UnifiedPacket) -> dict:
        """Shallow dict of a UnifiedPacket (``asdict`` deep-copies raw_packet)."""
        d = dict(vars(packet))
        backend = d.get('backend')
        if isinstance(backend, BackendType) or hasattr(backend, 'value'):
            d['backend'] = backend.value
        return d

    def is_dm_packet(self, packet_dict: dict) -> bool:
        """True if the packet is a direct (non-channel) text message."""
        return is_dm_packet(packet_dict)

    def _handle_backend_packet(self, packet: UnifiedPacket):
        """Handle one packet from a backend: persist, learn, alert, publish.

        Each stage is isolated: a failure while learning a route must not
        keep the packet out of the live feed.
        """
        packet_dict = self._packet_to_dict(packet)
        backend_str = packet_dict.get('backend') or ''
        raw = packet.raw_packet if isinstance(packet.raw_packet, dict) else {}

        # 1. Persist
        try:
            rowid = self.db_handler.log_packet(packet_dict)
            if rowid:
                packet_dict['id'] = rowid      # stable id, same as the DB path
        except Exception as e:
            logger.error(f"Failed to store packet: {e}")

        # A packet of a node's own is that node heard.
        try:
            self.sightings.note_packet(packet_dict.get('from_id'), packet.timestamp or time.time())
        except Exception as e:
            logger.debug(f"Sighting not noted: {e}")

        if packet.port_name in _TEXT_PORTS and packet.message:
            try:
                self.db_handler.log_message(
                    timestamp=packet.timestamp,
                    from_id=packet.from_id,
                    to_id=packet.to_id,
                    port_name=packet.port_name,
                    message=packet.message,
                    backend=backend_str,
                    device_id=packet.device_id or '',
                )
            except Exception as e:
                logger.error(f"Failed to store message: {e}")

        # 2. Learn route adjacency from MeshCore packets with path data
        steps = []
        if backend_str == 'meshcore':
            path_hex = raw.get('path', '')
            if path_hex and len(path_hex) >= 4:
                hash_size = path_hash_size(raw)
                try:
                    self.route_analyzer.learn_route(self.decode_route(path_hex, hash_size))
                except Exception as e:
                    logger.debug(f"Route learning failed: {e}")
                try:
                    if is_travelled(raw):
                        self.path_solver.learn(path_hex, hash_size, when=packet.timestamp)
                except Exception as e:
                    logger.debug(f"Path step learning failed: {e}")
            if path_hex:
                try:
                    steps = self.backbone.record(raw)
                except Exception as e:
                    logger.debug(f"Backbone count failed: {e}")
                # A repeater that passed this packet on has been heard.
                try:
                    if is_travelled(raw):
                        self.sightings.note_relays(
                            self.path_solver.passed_on(path_hex, path_hash_size(raw)), packet.timestamp)
                except Exception as e:
                    logger.debug(f"Relay sightings not noted: {e}")

        # 3. Materialise NODEINFO observations into nodes_live
        if packet.port_name in _NODEINFO_PORTS:
            try:
                self._record_nodeinfo(packet, raw, backend_str)
            except Exception as e:
                logger.debug(f"nodes_live update failed: {e}")

        # 4. Anything else that reads packets as they arrive
        for listener in list(self.packet_listeners):
            try:
                listener(packet_dict)
            except Exception as e:
                logger.debug(f"Packet listener failed: {e}")

        # 5. Alerts
        self.alerts.on_packet(packet_dict)

        # 6. Live feed + real-time push (optionally hiding DMs)
        if self.hide_dm_from_feed and is_dm_packet(packet_dict):
            return
        self._store.append(
            packet_dict, self.max_packets_memory * max(1, len(self.backends)))

        if self._sse.subscriber_count:
            try:
                trail = build_trail(packet_dict, self.path_solver)
            except Exception:
                trail = []
            self._sse.publish({
                'event': 'packet',
                'id': packet_dict.get('id'),
                'port_name': packet_dict.get('port_name', ''),
                'backend': backend_str,
                'from_id': packet_dict.get('from_id', ''),
                'trail': trail,
                # The trunks this packet is newly counted on (see backbone).
                'steps': [[f'mc:{up}', 'station' if down == STATION else f'mc:{down}'] for up, down in steps],
                # Consumed by the web layer: DM events are withheld from
                # clients that are not signed in.
                'dm': is_dm_packet(packet_dict),
            })

    def _record_nodeinfo(self, packet: UnifiedPacket, raw: dict, backend_str: str) -> None:
        full_key = (raw.get('public_key') or raw.get('adv_key') or '').lower()
        if not full_key and backend_str == 'meshtastic':
            # Meshtastic NODEINFO uses node user.id like "!da65acdc"
            user = (raw.get('decoded') or {}).get('user') or {}
            if user.get('id'):
                full_key = user['id'].lstrip('!').lower()
        if not full_key:
            return
        self.db_handler.upsert_node(
            full_key=full_key,
            backend=backend_str,
            name=raw.get('adv_name') or raw.get('name') or packet.from_name or '',
            lat=raw.get('adv_lat') or raw.get('latitude'),
            lon=raw.get('adv_lon') or raw.get('longitude'),
            timestamp=packet.timestamp,
            path_len=raw.get('path_len'),
        )

    def snapshot_packets(self, offset: int = 0, limit: int | None = None,
                         newest_first: bool = True) -> tuple[list[dict], int]:
        """Return ``(packets, total)`` from the live feed as *copies*.

        Callers may add or overwrite top-level keys on the returned dicts
        (coordinates, decoded route, ...) without affecting the shared feed
        that other threads are serialising.
        """
        return self._store.snapshot(offset=offset, limit=limit, newest_first=newest_first)

    def _load_recent_packets_from_db(self):
        """Load recent packets from the database into the live feed."""
        try:
            skip = is_dm_packet if self.hide_dm_from_feed else None
            count = self._store.load_from_db(
                self.db_handler, self.max_packets_memory, self._resolve_node_name, skip=skip)
            logger.info(f"Loaded {count} packets from database for web interface")
        except Exception as e:
            logger.error(f"Failed to load packets from database: {e}")

    # ══════════════════════════════════════════════════════════════
    # Connection management
    # ══════════════════════════════════════════════════════════════

    def connect_all(self) -> int:
        """Try to connect every backend that is not connected yet.

        A radio that fails is logged and left to the supervisor, which
        retries it with debounce and back-off.  Returns the number of
        connected backends.
        """
        # Feeders first: one is ready the moment it is started, and a radio
        # that takes its time to answer must not keep a feeder's posts waiting.
        for b in sorted(self.backends, key=lambda b: not getattr(b, 'is_feeder', False)):
            if b.is_connected:
                continue
            try:
                b.connect()
            except BaseException as e:   # radio libraries may call sys.exit()
                if isinstance(e, KeyboardInterrupt):
                    raise
                logger.warning(
                    f"Could not connect {b.backend_type.value} device {b.device_id}: "
                    f"{e or e.__class__.__name__} (will keep retrying)")
                self.supervisor.mark_failed(b, str(e))
                continue
            self.supervisor.mark_connected(b)
            if not self.connection_start_time:
                self.connection_start_time = datetime.now()
            logger.info(f"Connected backend: {b.backend_type.value} ({b.device_id})")
        return sum(1 for b in self.backends if b.is_connected)

    def _connect_interface(self, require_connection: bool | None = None):
        """Connect all configured devices (and auto-detect in ``auto`` mode).

        One unreachable radio never aborts start-up.  ``require_connection``
        (default: true unless the web UI is enabled) raises
        ``MeshtasticToolError`` if nothing at all could be connected — the
        one-shot CLI commands need a radio, the web service does not.
        """
        if require_connection is None:
            require_connection = not self.web_enabled

        self._ensure_backends()
        self.connect_all()
        if self._auto_mode:
            self._hotplug_scan()

        connected = sum(1 for b in self.backends if b.is_connected)
        if connected == 0 and require_connection:
            if not self.backends:
                raise MeshtasticToolError(
                    "No mesh devices detected. Check USB connections."
                    if self._auto_mode else
                    "No usable mesh device is configured.")
            raise MeshtasticToolError("Connection to the mesh device(s) failed.")
        if self._auto_mode:
            self._update_auto_backend_mode()
        return connected

    def _update_auto_backend_mode(self) -> None:
        has_mt = any(b.backend_type == BackendType.MESHTASTIC for b in self.backends)
        has_mc = any(b.backend_type == BackendType.MESHCORE for b in self.backends)
        if has_mt and has_mc:
            self.backend_mode = 'dual'
        elif has_mt:
            self.backend_mode = 'meshtastic'
        elif has_mc:
            self.backend_mode = 'meshcore'

    def _hotplug_scan(self) -> int:
        """Probe serial ports we do not hold and adopt any radios found.

        Only ever called in ``auto`` mode — with explicitly configured
        devices MeshConsole never writes probe bytes to other serial ports.
        """
        if not self._auto_mode:
            return 0
        if not self._hotplug_busy.acquire(blocking=False):
            return 0
        added = 0
        try:
            self._forget_unplugged()
            for device in self._hotplug.scan(self.backends):
                try:
                    backend = backend_for_detected(
                        device, db_handler=self.db_handler, verbose=self.verbose)
                except Exception as e:
                    logger.error(f"Cannot use detected device on {device.port}: {e}")
                    continue
                self._wire_backend(backend)
                self.backends.append(backend)
                self._auto_backends.append(backend)
                added += 1
                try:
                    backend.connect()
                    self.supervisor.mark_connected(backend)
                    if not self.connection_start_time:
                        self.connection_start_time = datetime.now()
                    logger.info(
                        f"Auto-connected {device.backend_type.value} on {device.port} "
                        f"({backend.device_id})")
                except BaseException as e:
                    if isinstance(e, KeyboardInterrupt):
                        raise
                    logger.warning(f"Detected {device.backend_type.value} on {device.port} "
                                   f"but could not connect: {e} (will keep retrying)")
                    self.supervisor.mark_failed(backend, str(e))
            if added:
                self._update_auto_backend_mode()
        finally:
            self._hotplug_busy.release()
        return added

    def _forget_unplugged(self) -> None:
        """Drop auto-detected radios whose serial port has disappeared.

        Without this an unplugged radio would linger as a permanently
        "down" device, and come back under a second entry when re-plugged
        (USB serial names are not stable across re-plugs).
        """
        for backend in list(self._auto_backends):
            port = backend.port_path
            if backend.is_connected or not port or os.path.exists(port):
                continue
            logger.info(f"Radio on {port} was unplugged; removing {backend.device_id}")
            try:
                backend.disconnect()
            except Exception as e:
                logger.debug(f"Error closing unplugged device: {e}")
            self._auto_backends.remove(backend)
            if backend in self.backends:
                self.backends.remove(backend)

    def _on_supervisor_tick(self) -> None:
        self.alerts.tick()
        try:
            self._note_listening()
        except Exception as e:
            logger.debug(f"Listening not noted: {e}")
        try:
            self._ask_regions_when_due()
        except Exception as e:
            logger.debug(f"Region check skipped: {e}")
        try:
            self._clear_contacts_when_due()
        except Exception as e:
            logger.debug(f"Contact check skipped: {e}")
        if self._auto_mode and self._hotplug.due():
            # Probing can take many seconds per port; keep it off the
            # supervisor thread so health checks stay on schedule.
            threading.Thread(target=self._hotplug_scan, name="hotplug-scan", daemon=True).start()

    def _quiet_days(self) -> int:
        """How long a node may be silent before it has gone and is no longer
        called quiet: the station's period, or a month when it has none."""
        return self.settings.hide_nodes_after_days or NODE_LIST_DAYS

    def _note_listening(self) -> None:
        """Note that the station is up and listening to each network it has
        a radio connected for, and write the sightings a minute's worth at a
        time.  A node's silence is measured only while the station listened."""
        for network in {b.backend_type.value for b in self.backends if b.is_connected}:
            self.sightings.listening(network)
        self.sightings.flush(force=False)
        self.sightings.prune(self._quiet_days())

    def quiet_nodes(self, also=None) -> dict:
        """The nodes silent for longer than is normal for them, and the ones
        lately back (see :func:`meshconsole.quiet.survey`).  ``also``:
        ``{node id: hour}`` heard by something the sightings do not hold.
        ``reading`` is true until stored traffic has been read for them."""
        keep = self._quiet_days()
        read = self.sightings.read
        if read is None or read < days_kept(keep):
            # Nothing can be judged from half a history, so nothing is worked out.
            return {'days': keep, 'judged': {}, 'quiet': [], 'back': [], 'passing_less': [], 'together': [], 'reading': True}
        found = survey(self.sightings.rows(keep), keep_days=keep,
                       skip=self.get_local_node_ids(), also=also)
        found['reading'] = False
        return found

    def _on_backend_state(self, backend: MeshBackend, up: bool) -> None:
        if up and not self.connection_start_time:
            self.connection_start_time = datetime.now()
        try:
            name = self._radio_label(backend) or backend.describe()
        except Exception:
            name = ''
        self.alerts.on_backend_state(backend.device_id, up, name)

    def _sync_node_db(self):
        """Sync node database from all Meshtastic backends."""
        for b in self.backends:
            if b.backend_type == BackendType.MESHTASTIC and hasattr(b, '_sync_node_db'):
                b._sync_node_db()

    # ── Service entry points ──────────────────────────────────────

    def start_background(self, preload: bool = True) -> None:
        """Bring the service up without blocking or touching signal handlers.

        For WSGI servers (gunicorn etc.)::

            tool = MeshtasticTool(web_enabled=True)
            tool.start_background()
            application = create_app(tool)

        Preloads the live feed, then connects every radio and starts the
        supervisor on daemon threads, so the web app can answer immediately
        — including when no radio is attached.  Idempotent.
        """
        if self._background_started:
            return
        self._background_started = True
        memory.start()
        if preload:
            self._load_recent_packets_from_db()

        def _bring_up():
            try:
                self._connect_interface(require_connection=False)
            except Exception as e:
                logger.error(f"Device start-up failed: {e}")
            self.supervisor.start()

        threading.Thread(target=_bring_up, name="device-startup", daemon=True).start()
        atexit.register(self.cleanup)

    def start_listening(self):
        """Run the service in the foreground until SIGINT/SIGTERM.

        Starts the web server (when enabled) *before* connecting radios, so
        the UI is reachable even with no device attached, then supervises
        the backends on the calling thread.
        """
        stop_requested = []

        def stop_listening(signum, frame):
            # A handler runs in the middle of whatever the main thread was
            # doing (often writing a log line), and a service manager may
            # deliver the signal twice.  So it does no work of its own: the
            # first signal unwinds the main thread, like Ctrl+C, and any later
            # one is ignored while the shutdown below runs.
            if stop_requested:
                return
            stop_requested.append(signum)
            raise KeyboardInterrupt

        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT, stop_listening)
            signal.signal(signal.SIGTERM, stop_listening)

        memory.start()
        try:
            self._listen()
        except KeyboardInterrupt:
            if not stop_requested:              # a plain Ctrl+C with no handler installed
                stop_requested.append(signal.SIGINT)
        if stop_requested:
            if stop_requested[0] == signal.SIGINT:
                print("\nScript terminated by user.")
            logger.info("Script terminated.")
        self.cleanup()

    def _listen(self):
        """The body of start_listening: returns when the supervisor stops."""
        if self.web_enabled:
            web_thread = threading.Thread(target=self.start_web_server, name="web-server")
            web_thread.daemon = True
            web_thread.start()

        if not self.is_connected:
            self._connect_interface()

        logger.info("Started listening for messages. Press Ctrl+C to exit.")
        self._background_started = True
        self.supervisor.run()

    def start_web_server(self):
        """Serve the web UI (blocking)."""
        self._load_recent_packets_from_db()

        from meshconsole.web import create_app
        app = create_app(self)
        try:
            self.serve_app(app)
        except OSError as e:
            logger.error(f"Web server could not start on {self.web_host}:{self.web_port}: {e}")
        except Exception as e:
            logger.exception(f"Web server stopped: {e}")

    def serve_app(self, app) -> None:
        """Serve a WSGI app on ``[Web] host``/``port`` (blocking).

        Uses waitress when it is installed — a production-grade threaded
        server — and falls back to Flask's built-in threaded server.
        """
        host, port = self.web_host, self.web_port
        try:
            import waitress
        except ImportError:
            waitress = None

        if waitress is not None:
            threads = self.settings.web_threads
            # Every live-stream (SSE) client parks a worker thread; keep a
            # reserve so ordinary requests are always served.
            self._sse.max_subscribers = max(1, min(self._sse.max_subscribers, threads - 8))
            logger.info(
                f"Starting web server (waitress, {threads} threads) at http://{host}:{port}")
            waitress.serve(
                app, host=host, port=port,
                threads=threads,
                connection_limit=256,
                backlog=128,
                channel_timeout=120,
                cleanup_interval=30,
                max_request_body_size=1024 * 1024,
                ident='MeshConsole',
                _quiet=True,
            )
        else:
            logger.info(
                f"Starting web server (Flask built-in; install 'waitress' for production use) "
                f"at http://{host}:{port}")
            app.run(host=host, port=port, debug=False, use_reloader=False, threaded=True)

    # ══════════════════════════════════════════════════════════════
    # Node name resolution
    # ══════════════════════════════════════════════════════════════

    def _resolve_node_name(self, node_id):
        """Resolve a node ID to a name by checking all backends."""
        if not node_id:
            return node_id

        # Route MeshCore IDs to MeshCore backends first
        if node_id.startswith('mc:'):
            for b in self.backends:
                if b.backend_type == BackendType.MESHCORE:
                    name = b.resolve_node_name(node_id)
                    if name and name != node_id and name != node_id.removeprefix('mc:'):
                        return name

        for b in self.backends:
            try:
                name = b.resolve_node_name(node_id)
                if name and name != node_id:
                    return name
            except Exception:
                continue

        return node_id

    def resolve_node_name(self, node_id):
        """Public resolve used by web routes."""
        return self._resolve_node_name(node_id)

    def resolve_node_names_bulk(self, node_ids, db_fallback=True):
        """Resolve multiple node IDs at once, returning a {id: name} dict.

        Avoids repeated backend iteration by building a single lookup map.
        Pass ``db_fallback=False`` when the caller already holds the
        database name for each node: it skips one query per unknown ID and
        returns the ID itself for those.
        """
        result = {}
        unique_ids = set(node_ids)
        if not unique_ids:
            return result

        # Build combined name map from all backends once
        name_map = {}
        for b in self.backends:
            if b.backend_type == BackendType.MESHCORE:
                for prefix, contact in contacts_snapshot(b):
                    mc_id = f"mc:{prefix}"
                    name = contact.get('adv_name', '') or prefix
                    if name and name != mc_id:
                        name_map[mc_id] = name
            elif b.backend_type == BackendType.MESHTASTIC:
                for nid, name in dict(getattr(b, 'node_name_map', {})).items():
                    if name and name != nid:
                        name_map[nid] = name

        # Our own radios: they are not in their own contact lists, and packets
        # stored before a radio's name was known carry only its ID.
        for b in self.backends:
            local = b.local_node_id
            if local and local in unique_ids and local not in name_map:
                own = self._device_name(b)
                if own and own != local:
                    name_map[local] = own

        for nid in unique_ids:
            if nid in name_map:
                result[nid] = name_map[nid]
            elif nid in PLACEHOLDER_NODE_IDS:
                result[nid] = _PLACEHOLDER_NAMES.get(nid, nid)      # not a node: nothing to look up
            elif db_fallback:
                # Fallback to DB lookup only for IDs not in live caches
                result[nid] = self.db_handler.lookup_node_name(nid)
            else:
                result[nid] = nid

        return result

    @staticmethod
    def _json_serializer(obj):
        """``json.dumps`` default: bytes → base64, datetime → ISO, else str."""
        if isinstance(obj, bytes):
            return base64.b64encode(obj).decode('utf-8')
        if isinstance(obj, datetime):
            return obj.isoformat()
        if hasattr(obj, 'value') and isinstance(obj, BackendType):
            return obj.value
        if hasattr(obj, '__dict__'):
            return vars(obj)
        return str(obj)

    # ══════════════════════════════════════════════════════════════
    # Sending
    # ══════════════════════════════════════════════════════════════

    def _backend_by_device_id(self, device_id: str) -> MeshBackend:
        for b in self.backends:
            if b.device_id == device_id:
                return b
        raise UnknownDeviceError(f"No device with id {device_id!r}")

    def _pick_backend(self, destination_id: str = '', device_id: str | None = None,
                      capability: str | None = None) -> MeshBackend:
        """Choose the radio for an outgoing request.

        * ``device_id`` given: exactly that device, or ``UnknownDeviceError``.
        * otherwise by destination: ``mc:`` IDs go to a MeshCore radio,
          everything else to a Meshtastic radio — never across types.
        * with ``capability``, the first connected radio offering that method.

        Raises ``ConnectionError`` when the chosen radio is not connected.
        """
        if device_id:
            b = self._backend_by_device_id(device_id)
            if (capability and not hasattr(b, capability)) or (
                    not capability and not getattr(b, 'can_transmit', True)):
                raise MeshtasticToolError(
                    f"Device {device_id} does not support this operation")
            if not b.is_connected:
                raise ConnectionError(f"Device {device_id} is not connected")
            return b

        if capability:
            candidates = [b for b in self.backends if hasattr(b, capability)]
            kind = 'suitable'
        else:
            want = (BackendType.MESHCORE if str(destination_id).startswith('mc:')
                    else BackendType.MESHTASTIC)
            candidates = [b for b in self.backends
                          if b.backend_type == want and getattr(b, 'can_transmit', True)]
            kind = want.value
        for b in candidates:
            if b.is_connected:
                return b
        if candidates:
            raise ConnectionError(f"No {kind} device is connected right now")
        raise ConnectionError(f"No {kind} device is configured")

    def send_message(self, destination_id, message, device_id=None):
        """Send a direct message.  Raises if it could not be handed to a radio.

        Args:
            destination_id: The target node ID.
            message: The text message to send.
            device_id: If given, send from exactly this device
                (``UnknownDeviceError`` if there is no such device).
        """
        backend = self._pick_backend(destination_id, device_id)
        backend.send_message(destination_id, message)
        return backend

    def send_channel_message(self, channel_idx: int, message: str, device_id: str | None = None):
        """Send a channel message.  Raises if it could not be sent.

        Returns the backend that transmitted it (so the caller can record the
        message against the right radio and channel).
        """
        backend = self._pick_backend(device_id=device_id, capability='send_channel_message')
        backend.send_channel_message(channel_idx, message)
        return backend

    def get_channels(self, device_id: str | None = None) -> list[dict]:
        """Get channels from a specific device (or the first connected one)."""
        try:
            b = self._pick_backend(device_id=device_id, capability='get_channels')
        except (ConnectionError, MeshtasticToolError):
            return []
        return [{'index': ch['index'], 'name': ch['name'], 'device_id': b.device_id}
                for ch in b.get_channels()]

    def set_channel(self, channel_idx: int, channel_name: str, device_id: str | None = None) -> bool:
        """Set a channel name on a MeshCore device."""
        backend = self._pick_backend(device_id=device_id, capability='set_channel')
        return backend.set_channel(channel_idx, channel_name)

    # ── Flood advertisement ────────────────────────────────────

    def get_meshcore_devices(self) -> list[dict]:
        """Return a list of connected MeshCore backends (for UI device picker)."""
        devices = []
        for b in self.backends:
            if (b.backend_type == BackendType.MESHCORE and b.is_connected
                    and getattr(b, 'can_transmit', True)):
                devices.append({
                    'device_id': b.device_id,
                    'device_name': self._radio_label(b) or b.device_id,
                    'local_node_id': b.local_node_id,
                    'pub_key': getattr(b, '_local_pub_key', '') or '',
                })
        return devices

    def send_flood_advertisement(self, device_id: str | None = None) -> dict:
        """Send a flooded advertisement from a MeshCore device.

        Returns a dict with the flood start time and device info so the
        caller can begin polling for heard-back results.
        """
        backend = None
        for b in self.backends:
            if (b.backend_type == BackendType.MESHCORE and b.is_connected
                    and getattr(b, 'can_transmit', True)):
                if device_id is None or b.device_id == device_id:
                    backend = b
                    break

        if backend is None:
            return {'success': False, 'error': 'No connected MeshCore device found'}

        try:
            result = backend.send_advertisement(flood=True)
        except Exception as e:
            logger.error(f"Flood advertisement failed: {e}")
            return {'success': False, 'error': 'Device did not accept the advertisement'}
        if result != 'ok':
            return {'success': False, 'error': result}

        return {
            'success': True,
            'flood_time': datetime.now().isoformat(),
            'device_id': backend.device_id,
            'device_name': self._radio_label(backend) or backend.device_id,
            'pub_key': getattr(backend, '_local_pub_key', '') or '',
        }

    # ── Regions ────────────────────────────────────────────────

    def _load_regions(self) -> None:
        """Rebuild the book of region names from what repeaters answered and
        what the operator listed."""
        names = list(self.settings.region_names)
        try:
            for row in self.db_handler.load_region_carriers():
                names.extend(row['regions'])
        except Exception as e:
            logger.warning(f"Could not read stored regions: {e}")
        before = (self.regions.names(), self.regions.private())
        self.regions.replace(names)
        if (self.regions.names(), self.regions.private()) != before:
            self.region_generation += 1

    def region_job(self) -> dict:
        """Where the asking round under way has got to (``running`` False when none is)."""
        with self._region_lock:
            return dict(self._region_job)

    def start_region_discovery(self, device_id: str | None = None) -> dict:
        """Have a MeshCore radio (the one named, else each connected one in
        turn) ask the repeaters it reaches directly which regions they pass
        on.  Returns at once; :meth:`region_job` follows the round.

        This transmits: one call per radio that no repeater passes on, and one
        request to each repeater that answers it."""
        if device_id:
            self._backend_by_device_id(device_id)            # UnknownDeviceError for a radio we do not have
        radios = [b for b in self.backends
                  if b.backend_type == BackendType.MESHCORE and b.is_connected and hasattr(b, 'discover_regions')
                  and (not device_id or b.device_id == device_id)]
        if not radios:
            return {'success': False, 'error': 'No MeshCore radio is connected'}
        with self._region_lock:
            if self._region_job.get('running'):
                return {'success': False, 'busy': True, 'error': 'Nearby repeaters are already being asked'}
            self._region_job = {'running': True, 'started_at': datetime.now().isoformat(), 'step': 'calling',
                                'device_id': radios[0].device_id, 'device_name': self._radio_label(radios[0]),
                                'done': 0, 'of': 0, 'errors': []}
        threading.Thread(target=self._discover_regions, args=(radios,), name='region-discovery', daemon=True).start()
        return {'success': True}

    def _discover_regions(self, radios) -> None:
        def note(**changes):
            with self._region_lock:
                self._region_job.update(changes)

        errors = []
        try:
            for b in radios:
                name = self._radio_label(b) or b.device_id
                note(device_id=b.device_id, device_name=name, step='calling', done=0, of=0)
                when = datetime.now().isoformat()
                try:
                    entries = b.discover_regions(
                        progress=lambda done, of: note(step='asking', done=done, of=of))
                except Exception as e:
                    logger.warning(f"Region discovery from {name} failed: {e}")
                    errors.append({'device_id': b.device_id, 'device_name': name, 'error': str(e)})
                    try:
                        self.db_handler.note_region_ask(b.device_id, when, str(e))
                    except Exception as kept:
                        logger.warning(f"Could not record the failed round: {kept}")
                    continue
                try:
                    self.db_handler.store_region_answers(b.device_id, entries, when)
                except Exception as e:
                    logger.warning(f"Could not keep what the repeaters near {name} said: {e}")
                    errors.append({'device_id': b.device_id, 'device_name': name,
                                   'error': 'The answers could not be saved'})
                    continue
                answered = sum(1 for e in entries if e.get('answered'))
                logger.info(f"Region discovery from {name}: {len(entries)} repeater(s) in reach, {answered} answered")
            self._load_regions()
        finally:
            note(running=False, step='', errors=errors, finished_at=datetime.now().isoformat())

    def _ask_regions_when_due(self) -> None:
        """With ``[Regions] ask_every_hours`` set: start a round for a radio
        that has not asked for that long (or ever).  Called on every
        supervisor tick; looks once a minute."""
        hours = self._region_ask_hours
        now = time.time()
        if hours <= 0 or now < self._region_next_check or self._region_job.get('running'):
            return
        self._region_next_check = now + 60
        asks = self.db_handler.load_region_asks()
        for b in self.backends:
            if b.backend_type != BackendType.MESHCORE or not b.is_connected or not hasattr(b, 'discover_regions'):
                continue
            if now - (getattr(b, '_connect_time', 0.0) or 0.0) < 120:
                continue                                      # just connected: let it settle first
            asked = asks.get(b.device_id) or {}
            last = asked.get('asked_at')
            try:
                age = (datetime.now() - datetime.fromisoformat(last)).total_seconds() if last else None
            except ValueError:
                age = None
            wait = hours * 3600
            # A call nobody answered may only have been unlucky (an answer is
            # one short packet, sent once): ask again sooner, a few times.
            # A round that failed is not, the reason will not have changed.
            empty = bool(last) and not asked.get('found') and not asked.get('note')
            early = self._region_retries.get(b.device_id, 0)
            if empty and early < REGION_RETRIES:
                wait = min(wait, REGION_RETRY_MINUTES * 60)
            # Whatever the database says, a radio asks on its own once per
            # wait at most while this process runs.
            if now - self._region_tried.get(b.device_id, 0.0) < wait:
                continue
            if age is None or age >= wait:
                self._region_retries[b.device_id] = early + 1 if empty else 0
                self._region_tried[b.device_id] = now
                self.start_region_discovery(b.device_id)
                return

    # ── Room in the radios' lists of contacts ──────────────────

    def _clear_contacts_when_due(self) -> None:
        """With ``[Contacts] clear_stale`` on: go through the list of a
        MeshCore radio that has not been gone through for a while (or since
        it connected).  Called on every supervisor tick; looks once a minute
        and takes one radio at a time."""
        now = time.time()
        if self._contacts_mode == 'off' or now < self._contacts_next_check:
            return
        self._contacts_next_check = now + 60
        if self._region_job.get('running') or self._contacts_busy.locked():
            return
        read = self.sightings.read
        if read is None or read < days_kept(self._quiet_days()):
            return                                  # who was heard when is not all read yet
        for b in self.backends:
            if b.backend_type != BackendType.MESHCORE or not b.is_connected or not hasattr(b, 'clear_contacts'):
                continue
            if now - (getattr(b, '_connect_time', 0.0) or 0.0) < 120:
                continue                            # just connected: let it settle first
            if now - self._contacts_cleared.get(b.device_id, 0.0) < contact_rules.CHECK_HOURS * 3600:
                continue
            self._contacts_cleared[b.device_id] = now
            threading.Thread(target=self._clear_contacts, args=(b,), name='contact-clearing', daemon=True).start()
            return

    def _contact_rule(self) -> dict:
        """What a radio is told when its contacts are gone through: when the
        station last heard each MeshCore node, and which never to take out."""
        self.sightings.flush()
        hours, first = self.db_handler.last_node_hours('mc:', LISTENING + BackendType.MESHCORE.value)
        now = time.time()
        locals_ = self.get_local_node_ids()
        return {
            # heard some time in that hour: taken as its end
            'heard': {node: min(now, (hour + 1) * 3600.0) for node, hour in hours.items()},
            'since': first * 3600.0 if first is not None else None,
            'keep': {c['node_id'] for c in self.db_handler.fetch_conversations(locals_)
                     if str(c.get('node_id') or '').startswith('mc:')} | set(locals_),
            'stale_days': self.settings.contacts_stale_days,
            'keep_free': self.settings.contacts_keep_free,
            'report_only': self._contacts_mode == 'report',
        }

    def _clear_contacts(self, backend) -> None:
        name = self._radio_label(backend) or backend.device_id
        with self._contacts_busy:
            try:
                rule = self._contact_rule()
                report = backend.clear_contacts(rule)
            except Exception as e:
                logger.warning(f"Contacts on {name} were not gone through: {e}")
                return
        report['at'] = datetime.now().isoformat()
        self.contact_reports[backend.device_id] = report
        logger.info(contact_rules.told(name, report, rule['stale_days'], rule['keep_free']))

    # ══════════════════════════════════════════════════════════════
    # Traceroute
    # ══════════════════════════════════════════════════════════════

    def _init_traceroute_state(self) -> None:
        self.traceroute_results_lock = threading.RLock()
        self._tr_event = threading.Event()
        self._tr_results: dict = {}
        self._tr_request: dict | None = None      # {'id', 'destination', 'backend'}
        self._tr_seq = 0
        self._tr_run_lock = threading.Lock()      # one run_traceroute() at a time

    @property
    def traceroute_completed(self) -> bool:
        """True once the current traceroute has produced a result."""
        return self._tr_event.is_set()

    @traceroute_completed.setter
    def traceroute_completed(self, value) -> None:
        if value:
            self._tr_event.set()
        else:
            self._tr_event.clear()

    @property
    def traceroute_results(self) -> dict:
        with self.traceroute_results_lock:
            return self._tr_results

    @traceroute_results.setter
    def traceroute_results(self, value) -> None:
        with self.traceroute_results_lock:
            self._tr_results = dict(value or {})

    @property
    def is_traceroute_mode(self) -> bool:
        """CLI traceroute mode: backends print the result to the console."""
        return self._is_traceroute_mode

    @is_traceroute_mode.setter
    def is_traceroute_mode(self, value) -> None:
        self._is_traceroute_mode = bool(value)
        for b in self.backends:
            if hasattr(b, 'is_traceroute_mode'):
                b.is_traceroute_mode = self._is_traceroute_mode

    def _on_traceroute_result(self, backend: MeshBackend, result: dict) -> None:
        """A backend reports the answer to a traceroute *it* sent.

        Ignored unless it comes from the backend our pending request went
        out on — other nodes' traceroute traffic never reaches this point.
        """
        with self.traceroute_results_lock:
            req = self._tr_request
            if req is None or req.get('backend') is not backend:
                return
            result = dict(result or {})
            result.setdefault('destination', req.get('destination'))
            result['request_id'] = req.get('id')
            self._tr_results = result
            self._tr_request = None
        self._tr_event.set()

    def clear_traceroute_results(self):
        """Forget the previous traceroute's result."""
        with self.traceroute_results_lock:
            self._tr_results = {}
            self._tr_request = None
        self._tr_event.clear()
        for b in self.backends:
            if hasattr(b, 'traceroute_results_lock'):
                with b.traceroute_results_lock:
                    b.traceroute_results = {}
                b.traceroute_completed = False

    def get_traceroute_results(self) -> dict:
        """Result of the most recent traceroute ({} if none yet)."""
        with self.traceroute_results_lock:
            return dict(self._tr_results)

    def send_traceroute(self, destination_id, hop_limit=10, device_id=None):
        """Start a traceroute; completion is signalled via
        ``traceroute_completed`` / :meth:`wait_traceroute`.

        Raises if the request could not be handed to a connected radio.
        """
        backend = self._pick_backend(destination_id, device_id)
        with self.traceroute_results_lock:
            self._tr_seq += 1
            self._tr_results = {}
            self._tr_request = {
                'id': self._tr_seq,
                'destination': destination_id,
                'backend': backend,
            }
        self._tr_event.clear()
        try:
            backend.send_traceroute(destination_id, hop_limit)
        except Exception:
            with self.traceroute_results_lock:
                self._tr_request = None
            raise
        return self._tr_seq

    def wait_traceroute(self, timeout: float) -> dict:
        """Block until the pending traceroute completes; {} on timeout."""
        if self._tr_event.wait(timeout):
            return self.get_traceroute_results()
        return {}

    def run_traceroute(self, destination_id, hop_limit=10, timeout: float | None = None,
                       device_id=None) -> dict:
        """Send a traceroute and wait for its result.

        Only one may run at a time (``TracerouteBusyError`` otherwise).  On
        timeout returns ``{'success': False, 'timeout': True, ...}``.
        """
        if not self._tr_run_lock.acquire(blocking=False):
            raise TracerouteBusyError("Another traceroute is already in progress")
        try:
            if timeout is None:
                # MeshCore direct neighbours never produce a PATH_RESPONSE.
                timeout = 10 if str(destination_id).startswith('mc:') else 30
            self.send_traceroute(destination_id, hop_limit, device_id=device_id)
            results = self.wait_traceroute(timeout)
            if results:
                return results
            with self.traceroute_results_lock:
                self._tr_request = None
            return {
                'success': False,
                'error': 'Traceroute timed out — node may be unreachable or out of range',
                'timeout': True,
                'destination': destination_id,
            }
        finally:
            self._tr_run_lock.release()

    # ══════════════════════════════════════════════════════════════
    # Live events (SSE)
    # ══════════════════════════════════════════════════════════════

    def subscribe_sse(self):
        """Create a live-event subscriber queue.

        Returns ``None`` when the subscriber limit is reached — the caller
        should answer 503 rather than hold another connection open.
        """
        return self._sse.subscribe()

    def unsubscribe_sse(self, q) -> None:
        """Remove a live-event subscriber queue (``None`` is ignored)."""
        self._sse.unsubscribe(q)

    def _publish_sse(self, event: dict) -> None:
        self._sse.publish(event)

    def _build_trail_for_sse(self, packet_dict: dict) -> list[dict]:
        return build_trail(packet_dict, self.path_solver)

    # ══════════════════════════════════════════════════════════════
    # Status, health, telemetry
    # ══════════════════════════════════════════════════════════════

    @classmethod
    def _radio_label(cls, b: MeshBackend) -> str:
        """What to call a radio on screen: the ``label`` its config entry
        gives it, else the radio's own name.  Only for naming the radio as a
        piece of this station; the node it is on the mesh keeps its own name
        everywhere (node list, map, messages)."""
        label = getattr(b, 'label', '')
        if isinstance(label, str) and label.strip():
            return label.strip()
        return cls._device_name(b)

    @staticmethod
    def _device_name(b: MeshBackend) -> str:
        if b.backend_type == BackendType.MESHCORE:
            return getattr(b, '_device_name', None) or ''
        names = getattr(b, 'node_name_map', None)
        if names and b.local_node_id:
            return names.get(b.local_node_id) or ''
        return ''

    def get_backend_status_list(self) -> list[dict]:
        """Return per-backend connection status as a flat list."""
        status_list = []
        for b in self.backends:
            entry = {
                'device_id': b.device_id,
                'type': b.backend_type.value,
                'connected': b.is_connected,
                'local_node_id': b.local_node_id,
            }
            device_name = self._radio_label(b)
            if device_name:
                entry['device_name'] = device_name
            if getattr(b, 'is_feeder', False):
                entry['feeder'] = True
            status_list.append(entry)
        return status_list

    def get_backend_status(self) -> dict:
        """Per-backend status keyed by type (legacy shape for the web UI).

        With several devices of one type, the first is keyed by its type
        and the rest by their device_id.
        """
        status_dict = {}
        for entry in self.get_backend_status_list():
            key = entry['type'] if entry['type'] not in status_dict else entry['device_id']
            status_dict[key] = entry
        return status_dict

    def get_health(self) -> dict:
        """Service health summary (for ``/api/health`` and monitoring)."""
        backends = []
        for b in self.backends:
            entry = {
                'device_id': b.device_id,
                'type': b.backend_type.value,
                'connected': bool(b.is_connected),
                'name': self._radio_label(b) or b.device_id,
            }
            if getattr(b, 'is_feeder', False):
                entry['feeder'] = b.status()
            try:
                st = self.supervisor.state_of(b)
                if st.get('down'):
                    entry['reconnect_attempts'] = st['attempts']
                    entry['retry_in_seconds'] = st['retry_in']
                    if st.get('last_error'):
                        entry['last_error'] = st['last_error']
            except Exception:
                pass
            backends.append(entry)

        # A feeder is another computer's to keep running: one that is not
        # posting is shown as such, and the station is no worse for it.
        own = [e for e in backends if 'feeder' not in e]
        if not backends:
            status = 'no_devices'
        elif all(e['connected'] for e in own):
            status = 'ok'
        else:
            status = 'degraded'

        now_utc = datetime.now(timezone.utc)
        offset = datetime.now().astimezone().utcoffset() or timedelta(0)
        return {
            'status': status,
            'version': _package_version(),
            'uptime_seconds': int((datetime.now() - self.server_start_time).total_seconds()),
            'backends': backends,
            'auto_detect': self._auto_mode,
            'sse_clients': self._sse.subscriber_count,
            'packets_in_memory': len(self._store),
            'queue_depth': self._packet_queue.qsize(),
            'packets_dropped': self._packets_dropped,
            'time': {
                'utc': now_utc.strftime('%Y-%m-%dT%H:%M:%SZ'),
                'utc_offset_minutes': int(offset.total_seconds() // 60),
            },
        }

    def get_device_telemetry(self) -> list[dict]:
        """Return per-device stats for the enhanced Stats page."""
        devices = []
        for b in self.backends:
            entry = {
                'device_id': b.device_id,
                'name': self._radio_label(b) or b.device_id,
                'type': b.backend_type.value,
                'connected': b.is_connected,
                'local_node_id': b.local_node_id,
                'stats': {},
            }
            if getattr(b, 'is_feeder', False):
                entry['feeder'] = b.status()
            try:
                if b.is_connected and hasattr(b, 'get_device_stats'):
                    entry['stats'] = b.get_device_stats()
            except Exception as e:
                logger.debug(f"Error getting stats for {b.device_id}: {e}")
            devices.append(entry)

        # Per-device packet counts from DB. Read through the read-only pool, not
        # the writer cursor+lock, so this request-path query does not block the
        # packet worker (the module's own rule: reads use the pool).
        try:
            sql = ('SELECT device_id, COUNT(*), MAX(timestamp) FROM packets '
                   'WHERE timestamp >= ? GROUP BY +device_id')
            params = ((datetime.now() - timedelta(hours=24)).isoformat(),)
            reader = getattr(self.db_handler, '_reader', None)
            if reader:
                with reader() as cur:
                    cur.execute(sql, params)
                    heard = {row[0]: (row[1], row[2]) for row in cur.fetchall()}
            else:
                with self.db_handler.lock:
                    self.db_handler.cursor.execute(sql, params)
                    heard = {row[0]: (row[1], row[2]) for row in self.db_handler.cursor.fetchall()}
            now = datetime.now()
            for d in devices:
                count, last = heard.get(d['device_id'], (0, None))
                d['packet_count_24h'] = count
                # When this radio last heard a packet that was logged, within
                # the day: a radio can be connected and hear nothing.
                d['last_heard'] = last
                d['seconds_since_heard'] = None
                if last:
                    try:
                        d['seconds_since_heard'] = max(0, int((now - datetime.fromisoformat(str(last))).total_seconds()))
                    except ValueError:
                        d['last_heard'] = None
        except Exception as e:
            logger.debug(f"Per-device packet counts unavailable: {e}")

        return devices

    # ── Alerts ────────────────────────────────────────────────────

    def get_alert_events(self) -> list[dict]:
        """Recent alert events, newest first.  Keys: ts, kind, severity,
        title, detail, node_id (plus ts_utc)."""
        return self.alerts.get_events()

    def get_alert_config(self) -> dict:
        """Active alert rules.  Never contains the webhook URL — only
        ``webhook_configured``."""
        return self.alerts.get_config()

    # ══════════════════════════════════════════════════════════════
    # Route decoding and topology (delegates)
    # ══════════════════════════════════════════════════════════════

    @property
    def _decoder(self) -> RouteDecoder:
        decoder = self.__dict__.get('_route_decoder')
        if decoder is None:
            decoder = self.__dict__['_route_decoder'] = RouteDecoder(
                self, build_lookup=self._call_build_route_lookup, current=self.is_current_key)
        return decoder

    def is_current_key(self, key: str) -> bool:
        """Whether the MeshCore node with this key (its first twelve
        characters are enough) has been heard or seen relaying within the
        station's period.  Always true when there is no period."""
        solver = self.__dict__.get('path_solver')
        return solver.is_current(key) if solver is not None else True

    def current_floor(self) -> str:
        """The time before which a sighting no longer counts, as stored
        timestamps are written; empty when there is no period."""
        solver = self.__dict__.get('path_solver')
        return solver.floor if solver is not None else ''

    def _call_build_route_lookup(self, hash_size: int):
        # Looked up on every call so the method can be wrapped/replaced.
        return self._build_route_lookup(hash_size)

    def _build_route_lookup(self, hash_size: int):
        return self._decoder.build_route_lookup(hash_size)

    def _get_nodeinfo_entries(self):
        return self._decoder.get_nodeinfo_entries()

    def _get_nodeinfo_evidence(self) -> dict[str, dict]:
        return self._decoder.get_nodeinfo_evidence()

    def _read_history(self, upto: int) -> None:
        """What is read from stored traffic in the background at start-up."""
        try:
            self._read_path_history(upto)
        finally:
            if not self._closing.is_set():
                try:
                    found = self.db_handler.backfill_scoped_packets(stop=self._closing)
                    if found:
                        logger.info(f"Regions: {found} stored packet(s) were sent to a region")
                except Exception as e:
                    logger.warning(f"Could not go through stored packets for regions: {e}")
            if not self._closing.is_set():
                try:
                    self._backfill_sightings(upto)
                except Exception as e:
                    logger.warning(f"Reading sightings from history stopped: {e}")

    def _backfill_sightings(self, upto: int) -> None:
        """Note the hours each node was heard in, from traffic already in
        the database: its own packets, and the packets the path solver shows
        it passing on.

        Runs once in the background, after the solver has what it reads
        from history, and again only if the station's period is made longer
        than what was read.  Until it has finished nothing is called quiet.
        A reading cut short is done again at the next start; what it had
        noted by then is kept, and noting it twice changes nothing."""
        days = days_kept(self._quiet_days())
        read = self.sightings.read
        if read is not None and read >= days:
            return
        started = time.time()
        since = (datetime.now() - timedelta(days=days)).isoformat()
        packets = 0
        burst = time.perf_counter()
        for stamp, _, sender, raw in self.db_handler.iter_packets_since(since, upto):
            if self._closing.is_set():
                self.sightings.flush()
                return
            packets += 1
            self.sightings.note_packet(sender, stamp)
            if raw is not None and raw.get('path') and is_travelled(raw):
                self.sightings.note_relays(self.path_solver.passed_on(raw['path'], path_hash_size(raw)), stamp)
            if packets % SIGHTINGS_BURST == 0:
                # Naming hops is work, and a thread that works without a
                # break makes every request beside it wait its turn at each
                # read of the database.  So it works in short bursts and
                # stops after each for as long as the burst took.
                self._closing.wait(max(0.002, time.perf_counter() - burst))
                if packets % 20000 == 0:
                    self.sightings.flush()
                burst = time.perf_counter()
        self.sightings.mark_read(days)
        if packets:
            logger.info(f"Sightings: read {packets} stored packets of the last {days:g} days "
                        f"({time.time() - started:.1f}s)")

    def _read_path_history(self, upto: int) -> None:
        """What stored traffic can tell, read in the background at start-up:
        the steps between repeaters, when none are known yet, and then the
        last day's traffic on each trunk.  ``upto`` is the newest packet
        stored before this run began; later ones are counted as they arrive."""
        if not len(self.path_solver.book):
            self._backfill_path_steps()
        if self._closing.is_set():
            return
        read = self.path_solver.relays_read
        if read is None or read < self.path_solver.keep_days:
            self._backfill_relays(upto)
        if self._closing.is_set():
            return
        started = time.time()
        since = (datetime.now() - timedelta(seconds=BUCKET * KEEP)).isoformat()

        def rows():
            for stamp, raw in self.db_handler.iter_meshcore_raw_since(since, upto):
                if self._closing.is_set():
                    return
                try:
                    yield datetime.fromisoformat(stamp).timestamp(), raw
                except (TypeError, ValueError):
                    continue

        try:
            read = self.backbone.backfill(rows())
        except Exception as e:
            logger.warning(f"Backbone history stopped: {e}")
            return
        if read:
            logger.info(f"Backbone: read the last day's {read} packets ({time.time() - started:.1f}s)")

    def _backfill_relays(self, upto: int) -> None:
        """Note when each repeater was last seen passing packets on, from
        traffic already in the database.

        Runs once in the background, and again only if the station's period
        is made longer than what was read.  Until it has finished every known
        node is offered as a hop, as before; a reading cut short is done
        again at the next start."""
        started = time.time()
        days = max(float(self.path_solver.keep_days), RELAY_HISTORY_DAYS)
        since = (datetime.now() - timedelta(days=days)).isoformat()
        named = 0
        try:
            for stamp, raw in self.db_handler.iter_meshcore_raw_since(since, upto):
                if self._closing.is_set():
                    return
                size = path_hash_size(raw)
                if size < 2 or not raw.get('path') or not is_travelled(raw):
                    continue
                named += self.path_solver.note_relays(raw.get('path'), size, stamp)
            self.path_solver.flush_relays(read=days)
        except Exception as e:
            logger.warning(f"Reading relay sightings from history stopped: {e}")
            return
        if named:
            logger.info(f"Relays: {len(self.path_solver.relayed())} repeaters seen passing packets on "
                        f"in the last {days:g} days ({time.time() - started:.1f}s)")

    def _backfill_path_steps(self, max_rows: int = 600000) -> None:
        """Count the steps that traffic already in the database shows.

        Runs once, in the background, the first time there are none: without
        it a path could only be named from what is heard after the upgrade.
        Nothing is written until all of it has been read, so a reading cut
        short by a shutdown or a crash is simply done again at the next start."""
        started = time.time()
        paths = 0
        book = self.path_solver.book
        book.holding = True
        try:
            for raw in self.db_handler.iter_recent_meshcore_raw(max_rows):
                if self._closing.is_set():
                    return
                size = path_hash_size(raw)
                if size < 2 or not raw.get('path') or not is_travelled(raw):
                    continue
                paths += 1
                self.path_solver.learn(raw.get('path'), size)
            book.holding = False
            book.flush()
        except Exception as e:
            logger.warning(f"Path steps backfill stopped: {e}")
            return
        note = logger.info if paths else logger.debug
        note(f"Path links: read {paths} fully named paths from history, "
                    f"{len(self.path_solver.book)} links known ({time.time() - started:.1f}s)")

    def decode_route(self, path_hex: str, hash_size: int = 1) -> list[dict]:
        """Decode a MeshCore path to a list of hop dicts.

        Each hop: ``hash``, ``name``, ``node_id`` (``mc:<prefix>`` or None),
        ``ambiguous``, ``candidates``, ``candidate_names``, ``confidence``,
        ``observations``.  The list is cached and shared — do not mutate it.
        """
        return self._decoder.decode_route(path_hex, hash_size)

    def _build_device_edge_counts(self, device_ids: list[str]) -> tuple[dict, set]:
        return build_device_edge_counts(self, device_ids)

    def get_mesh_graph_data(self, max_nodes: int = 0, min_count: int = 2,
                            device_ids: list[str] | None = None,
                            focus_node: str | None = None, max_hops: int = 2) -> dict:
        """Return ``{nodes, links, total_nodes, total_links, ...}`` for the
        D3 topology view.  (``min_count`` is accepted for compatibility; the
        edge threshold is fixed at 2 observations.)"""
        return build_mesh_graph(self, max_nodes=max_nodes, device_ids=device_ids,
                                focus_node=focus_node, max_hops=max_hops)

    # ══════════════════════════════════════════════════════════════
    # CLI commands
    # ══════════════════════════════════════════════════════════════

    def list_nodes(self):
        """List all known nodes."""
        print("\nKnown Nodes:")
        for b in self.backends:
            try:
                nodes = b.get_nodes()
            except Exception:
                continue
            for node_id, node in sorted(nodes.items()):
                print(f"{node_id}: {node.display_name}")
        print()

    def export_data(self, export_format='json'):
        """Export data to a file (last 48 hours)."""
        filename = f"meshtastic_data.{export_format}"
        columns = ['timestamp', 'from_id', 'to_id', 'port_name', 'payload', 'raw_packet']
        packets = self.db_handler.fetch_packets(hours=48)

        if export_format == 'json':
            data = [{
                'timestamp': p[0], 'from_id': p[1], 'to_id': p[2],
                'port_name': p[3], 'payload': p[4],
                'raw_packet': decode_raw_packet(p[5]),
            } for p in packets]
            with open(filename, 'w') as f:
                json.dump(data, f, default=self._json_serializer, indent=2)
            logger.info(f"Data exported to {filename}")
        elif export_format == 'csv':
            import csv
            with open(filename, 'w', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(columns)
                for p in packets:
                    raw = json.dumps(decode_raw_packet(p[5]), default=self._json_serializer)
                    writer.writerow([p[0], p[1], p[2], p[3], p[4], raw])
            logger.info(f"Data exported to {filename}")
        else:
            logger.error(f"Unsupported export format: {export_format}")

    def display_stats(self):
        """Display statistics about the network or messages received."""
        packet_count, node_count, port_usage = self.db_handler.fetch_packet_stats()

        print("\nNetwork Statistics:")
        print(f"Total Packets Received: {packet_count}")
        print(f"Total Nodes Communicated: {node_count}")
        print("Port Usage:")
        for port, count in port_usage:
            print(f"  {port}: {count} packets")
        print()

    # ══════════════════════════════════════════════════════════════
    # Shutdown
    # ══════════════════════════════════════════════════════════════

    def cleanup(self):
        """Stop everything in dependency order.  Safe to call more than once.

        Radios are disconnected first so no new packets arrive, the packet
        queue is drained, learned routes are flushed, background database
        work is stopped, and only then is the database closed.
        """
        with self._cleanup_lock:
            if self._cleaned_up:
                return
            self._cleaned_up = True

        try:
            self.supervisor.stop(timeout=2)
        except Exception as e:
            logger.debug(f"Error stopping supervisor: {e}")

        for b in list(self.backends):
            try:
                b.disconnect()
            except Exception as e:
                logger.error(f"Error closing {b.backend_type.value} interface: {e}")

        try:
            self.drain_packets(timeout=5)
            self._packet_queue.put_nowait(_STOP)
            self._packet_worker.join(timeout=5)
        except Exception as e:
            logger.debug(f"Error stopping packet worker: {e}")

        try:
            self.route_analyzer.flush()
        except Exception as e:
            logger.error(f"Error flushing route analyzer: {e}")

        # Whatever is still reading stored history stops before the database
        # goes: a connection must not be closed under a thread that is using it.
        try:
            self._closing.set()
            if self._history is not threading.current_thread():
                self._history.join(timeout=15)
        except Exception as e:
            logger.debug(f"Error stopping the history reader: {e}")

        try:
            self.path_solver.book.flush()
            self.path_solver.flush_relays()
        except Exception as e:
            logger.error(f"Error saving path links: {e}")

        try:
            self.sightings.flush()
        except Exception as e:
            logger.error(f"Error saving sightings: {e}")

        try:
            stop_prune = getattr(self.db_handler, 'stop_prune_thread', None)
            if callable(stop_prune):
                stop_prune()
        except Exception as e:
            logger.debug(f"Error stopping retention: {e}")

        try:
            self.db_handler.close()
        except Exception as e:
            logger.error(f"Error during cleanup: {e}")


# ══════════════════════════════════════════════════════════════════
# MeshConsole -- preferred name for the orchestrator
# ══════════════════════════════════════════════════════════════════

MeshConsole = MeshtasticTool


# ══════════════════════════════════════════════════════════════════
# Entry point
# ══════════════════════════════════════════════════════════════════

def main():
    """Main function -- delegates to the CLI module's parser and dispatch."""
    from meshconsole.cli import cli_main
    cli_main()


if __name__ == '__main__':
    main()
