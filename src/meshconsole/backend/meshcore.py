"""
MeshConsole MeshCore Backend
-----------------------------
Backend implementation for MeshCore devices using the meshcore Python library.

Handles connection management (BLE, Serial, TCP), event-to-UnifiedPacket
conversion, contact/node resolution, and async-to-sync bridging for
MeshCore mesh radios.

Author: M9WAV
License: MIT
"""

import asyncio
import concurrent.futures
import configparser
import logging
import os
import random
import threading
import time
from datetime import datetime
from typing import Optional, Callable

from meshconsole.models import BackendType, ConnectionType, UnifiedPacket, UnifiedNode
from meshconsole.backend.base import MeshBackend
from meshconsole.errors import RecipientUnknownError
from meshconsole.meshcore_rx import UNKNOWN_SENDER, sender_prefix
from meshconsole.meshcore_channels import derive_hash, derive_secret, group_channel_hash, group_sender
from meshconsole.regions import SCOPED_ROUTES, parse_names
from meshconsole.contacts import choose as choose_contacts

# How long RX_LOG_DATA signal/path data stays attributable to the event that
# follows it.  The companion radio emits RX_LOG_DATA immediately before the
# decoded event for the same frame; anything older belongs to another packet.
_RX_CONTEXT_MAX_AGE = 1.5
# How long we wait for a PATH_RESPONSE to count as the answer to our request.
_TRACEROUTE_WINDOW = 60.0
# Asking nearby repeaters for their regions.  A repeater answers the call for
# repeaters after a random wait, so they do not all answer at once.
REGION_LISTEN = 20.0         # seconds to wait for repeaters to answer the call (answers come up to 8 s after it)
REGION_ANSWER_WAIT = 12.0    # the longest one repeater is waited for
REGION_ANSWER_MIN = 6.0      # ...and the shortest, whatever the radio suggests
REGION_MAX_ASKED = 8         # only the repeaters heard best are asked
_REPEATERS = 1 << 2          # the kind of node the call is for
_ASK_ANONYMOUSLY = 0x39      # the radio command that sends a request needing no login
_ASK_FOR_REGIONS = 0x01
REGION_QUEUE_WAIT = 3.0      # a radio with something still waiting to go out after this long is not sending
_A_REPEATER = 2              # the kind of contact a repeater is
NOT_TRANSMITTED = ("The radio took the call but did not transmit it. A MeshCore radio that has sent "
                   "nothing for about 25 days can stay silent until it is restarted")
CONTACT_REFUSALS = 3         # a radio that refuses this many removals running is left alone
CONTACT_LIST_FULL = "the radio's contact list is full, so it could not be asked"

logger = logging.getLogger(__name__)

# ── Import guard ──────────────────────────────────────────────────
try:
    from meshcore import MeshCore, EventType
    MESHCORE_AVAILABLE = True
except ImportError:
    MESHCORE_AVAILABLE = False
    MeshCore = None
    EventType = None


class MeshCoreBackend(MeshBackend):
    """MeshCore device backend using the meshcore Python library.

    Wraps connection management, event handling, packet conversion,
    sending, and path discovery for MeshCore radios.  Owns a dedicated
    asyncio event loop running in a background thread so that the
    sync-first MeshConsole orchestrator can call into it seamlessly.
    """

    # Rapid serial reconnect cycles have corrupted the SPIFFS config store on
    # at least one board, so MeshCore links are only declared dead after 30 s
    # of failed checks and are never reconnected more often than every 30 s.
    health_strikes_required = 6
    min_reconnect_interval = 30.0
    # After a successful reconnect, leave the radio alone this long even if the
    # link drops again: rapid serial reconnect cycles have corrupted the flash
    # of some boards.
    min_stable_interval = 120.0
    _CONNECT_GRACE = 120.0

    def __init__(
        self,
        connection_type: str = "ble",
        address: str = "",
        port: int | None = None,
        pin: str | None = None,
        verbose: bool = False,
        device_id: str = "",
    ):
        super().__init__()
        if not MESHCORE_AVAILABLE:
            raise ImportError(
                "meshcore is required for MeshCore support. "
                "Install it with: pip install meshconsole[meshcore]"
            )

        if device_id:
            self._device_id = device_id

        # Connection settings
        self._connection_type = ConnectionType(connection_type)
        self._address = address
        self._port = port
        self._pin = pin
        self._verbose = verbose

        # Internal state
        self._meshcore: Optional[object] = None  # MeshCore instance
        self._contacts: dict[str, dict] = {}     # pubkey_prefix -> contact dict
        self._contacts_generation: int = 0       # bumps on any contact mutation
        self._channels: list[dict] = []           # channel info list
        self._last_rx_snr: Optional[float] = None  # SNR from most recent RX_LOG_DATA
        self._last_rx_rssi: Optional[float] = None # RSSI from most recent RX_LOG_DATA
        self._last_rx_path: str = ""               # Path from most recent RX_LOG_DATA
        self._last_rx_path_hash_size: int = 1
        self._last_rx_type: str = ""               # ...and what kind of packet it was
        self._last_rx_time: float = 0.0            # monotonic time of that RX_LOG_DATA
        self._last_rx_scope: dict | None = None    # the region code that frame carried, if any
        self._radio_info: dict = {}                # what the radio said of itself at connect: firmware, room for contacts
        self._contact_rule: dict | None = None     # how stale contacts are cleared, once the station has said (clear_contacts)
        self._contact_lock: asyncio.Lock | None = None  # one going-through of the list at a time
        self._scopes_by_msg: dict = {}             # the same, by the message a frame carried
        self._connect_time: float = 0.0            # wall time the current connect began
        self._pending_traceroute: tuple[str, float] | None = None  # (pubkey prefix, monotonic)
        self._stats_cache: tuple[float, dict] = (0.0, {})
        self._connected = False
        self._local_node_id: str | None = None
        self._local_pub_key: str | None = None
        self._device_name: str | None = None
        # Shared across all MeshCore instances to prevent cross-device duplicate adverts
        if not hasattr(MeshCoreBackend, '_shared_advert_emits'):
            MeshCoreBackend._shared_advert_emits = {}
            MeshCoreBackend._shared_advert_lock = threading.Lock()
        self._recent_advert_emits = MeshCoreBackend._shared_advert_emits

        # Asyncio event loop (owned by background thread)
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread: Optional[threading.Thread] = None
        self._connect_event = threading.Event()
        self._connect_error: Optional[Exception] = None

        # Callbacks (registered by orchestrator)
        self._packet_callback: Callable[[UnifiedPacket], None] | None = None
        self._connection_callback: Callable[[], None] | None = None
        self._disconnection_callback: Callable[[], None] | None = None

        logger.info("MeshCoreBackend initialized.")

    # ══════════════════════════════════════════════════════════════
    # MeshBackend interface
    # ══════════════════════════════════════════════════════════════

    @property
    def backend_type(self) -> BackendType:
        return BackendType.MESHCORE

    def _load_bootstrap_config(self) -> dict | None:
        """Load bootstrap config for this device from device_bootstrap.ini."""
        # Search in common locations relative to the working directory
        for path in ['device_bootstrap.ini', os.path.join(os.getcwd(), 'device_bootstrap.ini')]:
            if os.path.exists(path):
                try:
                    cp = configparser.ConfigParser()
                    cp.read(path)
                    if self._device_id in cp:
                        sec = cp[self._device_id]
                        bc = {}
                        if sec.get('name'): bc['name'] = sec['name']
                        if sec.get('freq'): bc['freq'] = float(sec['freq'])
                        if sec.get('bw'): bc['bw'] = float(sec['bw'])
                        if sec.get('sf'): bc['sf'] = int(sec['sf'])
                        if sec.get('cr'): bc['cr'] = int(sec['cr'])
                        if sec.get('lat'): bc['lat'] = float(sec['lat'])
                        if sec.get('lon'): bc['lon'] = float(sec['lon'])
                        if sec.get('tx_power'): bc['tx_power'] = int(sec['tx_power'])
                        # Channel config: channel_0 = Public, channel_0_secret = hex
                        channels = {}
                        for i in range(8):
                            ch_val = sec.get(f'channel_{i}', '')
                            if ch_val:
                                ch_secret = sec.get(f'channel_{i}_secret', '')
                                channels[i] = {'name': ch_val, 'secret': ch_secret}
                        if channels:
                            bc['channels'] = channels
                        return bc if bc else None
                except Exception as e:
                    logger.debug(f"Error reading bootstrap config: {e}")
        return None

    @property
    def is_connected(self) -> bool:
        return self._connected and self._meshcore is not None

    @property
    def local_node_id(self) -> Optional[str]:
        return self._local_node_id

    @property
    def port_path(self) -> str:
        return self._address if self._connection_type == ConnectionType.USB else ''

    def describe(self) -> str:
        return self._device_name or self.device_id

    def health_check(self) -> bool:
        """Healthy while connected, or while a connect/bootstrap is in flight."""
        if self.is_connected:
            return True
        thread = self._thread
        if thread is not None and thread.is_alive() and not self._connect_event.is_set():
            return (time.time() - self._connect_time) < self._CONNECT_GRACE
        return False

    def contacts_snapshot(self) -> list[tuple[str, dict]]:
        """Thread-safe ``[(prefix, contact), ...]`` copy of the contact table."""
        for _ in range(5):
            try:
                return list(self._contacts.items())
            except RuntimeError:  # resized mid-copy by the loop thread
                continue
        return []

    def connect(self) -> None:
        """Start the asyncio event loop in a background thread and connect."""
        old = self._thread
        if old is not None and old.is_alive():
            raise ConnectionError(
                f"MeshCore {self.device_id}: previous connection is still shutting down"
            )
        self._connect_event.clear()
        self._connect_error = None
        self._connect_time = time.time()
        self._thread = threading.Thread(
            target=self._run_async_loop,
            name=f"meshcore-loop-{self._device_id or self._address}",
            daemon=True,
        )
        self._thread.start()

        # Wait for the async connection to complete (or fail)
        if not self._connect_event.wait(timeout=45):
            raise TimeoutError(
                f"MeshCore {self.device_id}: no answer from {self._address or 'device'} within 45s"
            )
        if self._connect_error:
            raise self._connect_error

    def disconnect(self) -> None:
        """Cleanly disconnect from the device, close the serial port, and stop the thread."""
        self._connected = False
        loop, thread, mc = self._loop, self._thread, self._meshcore
        # Ask meshcore_py to close the serial/BLE/TCP connection
        if mc and loop and loop.is_running():
            try:
                future = asyncio.run_coroutine_threadsafe(mc.disconnect(), loop)
                future.result(timeout=5)
            except Exception as e:
                logger.debug(f"Error during meshcore disconnect: {e}")
        # Stop the event loop
        if loop and loop.is_running():
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                pass
        if thread and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=5)
        self._meshcore = None
        self._loop = None
        if thread and thread.is_alive():
            # Keep the reference: connect() refuses to start a second thread on
            # the same port until this one has really gone.
            logger.warning(f"MeshCore {self.device_id}: connection thread did not stop within 5s")
        else:
            self._thread = None
        logger.info("MeshCoreBackend disconnected.")

    def reconnect(self) -> None:
        """Disconnect, give the port a moment to settle, and connect again."""
        self.disconnect()
        time.sleep(1)
        self.connect()

    def get_nodes(self) -> dict[str, UnifiedNode]:
        """Convert the internal contacts cache to UnifiedNode objects."""
        nodes: dict[str, UnifiedNode] = {}
        for prefix, contact in self.contacts_snapshot():
            node_id = f"mc:{prefix}"
            nodes[node_id] = UnifiedNode(
                node_id=node_id,
                display_name=contact.get("adv_name", "") or contact.get("name", prefix),
                short_name="",
                backend=BackendType.MESHCORE,
                public_key=contact.get("_full_pub_key") or contact.get("public_key"),
                last_seen=contact.get("last_seen"),
                latitude=contact.get("adv_lat") or contact.get("latitude"),
                longitude=contact.get("adv_lon") or contact.get("longitude"),
                raw_data=contact,
            )
        return nodes

    def resolve_node_name(self, node_id: str) -> str:
        """Resolve a node ID (mc:prefix) to the advertised name."""
        prefix = node_id.removeprefix("mc:")
        # Check if this is the local node
        if self._local_pub_key and prefix == self._local_pub_key[:12]:
            return self._device_name or prefix
        contact = self._contacts.get(prefix)
        if contact:
            return contact.get("adv_name", "") or contact.get("name", prefix) or prefix
        return prefix

    def send_message(self, destination: str, message: str) -> None:
        """Thread-safe message send via asyncio bridge.

        Picks the strongest destination form available:
          1. Device-loaded contact dict — has out_path / out_path_len so the
             firmware can route directly. Best case.
          2. Full 32-byte public key (hex string) — usually present in our
             advert cache as ``_full_pub_key``. The lib treats it as direct
             and lets the device's own routing find a path.
          3. Hex prefix (typically 6 bytes) — last resort. The device must
             already know the contact for this to work; if it doesn't,
             ``send_msg_with_retry`` returns ERROR and trips meshcore_py's
             KeyError('expected_ack') bug at messaging.py:131.

        If we don't have a full key we refresh the device contacts once —
        autoadd may have stored the contact since we last synced. Defensive
        translation of the lib's KeyError keeps the failure user-readable.
        """
        if not self.is_connected or not self._loop:
            raise ConnectionError(f"MeshCore device {self.device_id} is not connected")

        prefix = destination.removeprefix("mc:")
        dest, full_key = self._resolve_send_destination(prefix)

        if isinstance(dest, str) and len(dest) < 64:
            # No full key cached — ask the device for fresh contacts in case
            # autoadd stored them since startup. One-shot, then retry.
            try:
                refresh = asyncio.run_coroutine_threadsafe(
                    self._meshcore.commands.get_contacts(lastmod=0), self._loop,
                )
                refresh.result(timeout=5)
                dest, full_key = self._resolve_send_destination(prefix)
            except Exception as e:
                logger.debug(f"Contact refresh failed for {prefix}: {e}")

        if isinstance(dest, dict):
            logger.debug(f"Sending to {prefix} via contact dict (out_path_len={dest.get('out_path_len')})")
        elif isinstance(dest, str) and len(dest) >= 64:
            logger.debug(f"Sending to {prefix} via full pubkey ({dest[:12]}...)")
        else:
            logger.info(f"Sending to {prefix} by key prefix: it is not a contact of this radio, so the radio may refuse")

        future = asyncio.run_coroutine_threadsafe(
            self._meshcore.commands.send_msg_with_retry(dest, message),
            self._loop,
        )
        try:
            result = future.result(timeout=30)
        except KeyError as e:
            if str(e) == "'expected_ack'":
                # The radio answered with an error instead of an ACK code.  When
                # all we could give it was a key prefix, the reason is that the
                # node is not among its contacts.
                if not isinstance(dest, dict) and not full_key:
                    raise RecipientUnknownError(
                        f"{destination} is not in this radio's contact list") from None
                raise RuntimeError(
                    f"Device rejected send to {destination} (unknown contact, no path, or queue full)"
                ) from e
            raise
        if result is None:
            logger.warning(f"Message to {destination} sent but no ACK received (may still arrive)")
        elif self._is_error(result):
            payload = getattr(result, 'payload', 'unknown error')
            logger.error(f"Failed to send to {destination}: {payload}")
            raise RuntimeError(f"Send to {destination} failed: {payload}")
        else:
            logger.info(f"Message delivered to {destination} ({len(message)} chars)")

    def _resolve_send_destination(self, prefix: str):
        """Return (dest, full_key) for ``send_msg_with_retry``.

        ``dest`` is whichever form we have: contact dict > full hex key > prefix.
        ``full_key`` is the 64-char hex pubkey when known, else "".
        """
        contact = self._contacts.get(prefix)
        if contact and contact.get("public_key") and "out_path_len" in contact:
            return contact, contact["public_key"]
        full_key = ""
        if contact:
            full_key = contact.get("public_key") or contact.get("_full_pub_key") or ""
        if len(full_key) >= 64:
            return full_key, full_key
        return prefix, ""

    def send_channel_message(self, channel_idx: int, message: str) -> None:
        """Send a message to a MeshCore channel by index."""
        if not self._meshcore or not self._loop:
            raise ConnectionError("Not connected")

        future = asyncio.run_coroutine_threadsafe(
            self._meshcore.commands.send_chan_msg(channel_idx, message),
            self._loop,
        )
        result = future.result(timeout=30)
        if result is None:
            logger.warning(f"Channel {channel_idx} message sent (no ACK)")
        elif self._is_error(result):
            payload = getattr(result, 'payload', 'unknown')
            logger.error(f"Failed to send to channel {channel_idx}: {payload}")
            raise RuntimeError(f"Send to channel {channel_idx} failed: {payload}")
        else:
            logger.info(f"Channel {channel_idx} message sent ({len(message)} chars)")

    def set_channel(self, channel_idx: int, channel_name: str) -> bool:
        """Set a channel name (and auto-derive key if name starts with #)."""
        if not self._meshcore or not self._loop:
            raise ConnectionError("Not connected")

        future = asyncio.run_coroutine_threadsafe(
            self._meshcore.commands.set_channel(channel_idx, channel_name),
            self._loop,
        )
        result = future.result(timeout=30)
        if self._is_error(result):
            raise RuntimeError(f"Failed to set channel {channel_idx}: {getattr(result, 'payload', 'unknown')}")
        # Refresh channel cache
        ch = self._channel_by_index(channel_idx)
        if ch is None:
            ch = {'_idx': channel_idx}
            self._channels.append(ch)
            self._channels.sort(key=lambda c: c.get('_idx', 0))
        ch['channel_name'] = channel_name
        ch['_resolved_name'] = channel_name
        # Set by name alone, the radio derives the key from the name: keep our
        # copy in step, or traffic would go on being sorted by the old key.
        ch['channel_secret'] = derive_secret(channel_name)
        ch['channel_hash'] = derive_hash(ch['channel_secret'])
        logger.info(f"Channel {channel_idx} set to '{channel_name}' on {self.device_id}")
        return True

    def get_channels(self) -> list[dict]:
        """Return the channel list with index and name."""
        result = []
        for pos, ch in enumerate(list(self._channels)):
            idx = ch.get('_idx', pos)
            name = ch.get('_resolved_name', '') or f'Channel {idx}'
            if name.startswith('#'):
                name = name[1:]
            result.append({'index': idx, 'name': name, 'hash': ch.get('channel_hash') or ''})
        return result

    def channel_keys(self) -> set:
        """The keys of the channels this radio is on.

        A key says exactly which channel it is; the one-byte hash on air is
        shared by many."""
        keys = set()
        for ch in list(self._channels):
            name = ch.get('_resolved_name') or ch.get('channel_name') or ''
            if not name:
                continue                              # an empty slot
            secret = ch.get('channel_secret')
            if isinstance(secret, str):
                try:
                    secret = bytes.fromhex(secret)
                except ValueError:
                    secret = None
            if isinstance(secret, (bytes, bytearray)) and len(secret) == 16:
                keys.add(bytes(secret))
            elif name.startswith('#'):
                keys.add(derive_secret(name))
        return keys

    def _channel_by_index(self, channel_idx: int) -> dict | None:
        """Look a channel up by its device slot, not its position in our list."""
        for pos, ch in enumerate(list(self._channels)):
            if ch.get('_idx', pos) == channel_idx:
                return ch
        return None

    @staticmethod
    def _is_error(result) -> bool:
        err = getattr(EventType, 'ERROR', None)
        return result is not None and err is not None and getattr(result, 'type', None) == err

    def send_traceroute(self, destination: str, hop_limit: int = 10) -> None:
        """Initiate path discovery to the destination."""
        if not self.is_connected or not self._loop:
            raise ConnectionError(f"MeshCore device {self.device_id} is not connected")
        prefix = destination.removeprefix("mc:")
        contact = self._contacts.get(prefix)
        dest = contact if contact else prefix

        self._pending_traceroute = (prefix.lower(), time.monotonic())
        future = asyncio.run_coroutine_threadsafe(
            self._meshcore.commands.send_path_discovery(dest),
            self._loop,
        )
        result = future.result(timeout=30)
        if self._is_error(result):
            self._pending_traceroute = None
            payload = getattr(result, 'payload', 'unknown')
            logger.error(f"Path discovery failed for {destination}: {payload}")
            raise RuntimeError(f"Path discovery to {destination} failed: {payload}")
        logger.info(f"Path discovery sent to {destination}; waiting for PATH_RESPONSE")

    def get_device_stats(self) -> dict:
        """Return device radio/packet/core stats for telemetry display.

        Results are cached for 10 s and the three queries share one 6 s
        budget, so a slow radio cannot hold a web request for 45 s.
        """
        if not self.is_connected or not self._loop:
            return {}
        cached_at, cached = self._stats_cache
        if time.monotonic() - cached_at < 10:
            return dict(cached)
        stats = {}
        deadline = time.monotonic() + 6
        for cmd_name, key in [('get_stats_radio', 'radio'), ('get_stats_packets', 'packets'), ('get_stats_core', 'core')]:
            remaining = deadline - time.monotonic()
            if remaining <= 0.2:
                break
            try:
                cmd = getattr(self._meshcore.commands, cmd_name, None)
                if cmd:
                    result = asyncio.run_coroutine_threadsafe(cmd(), self._loop).result(timeout=min(3, remaining))
                    if result and result.payload and not self._is_error(result):
                        stats[key] = result.payload
            except Exception:
                pass
        self._stats_cache = (time.monotonic(), stats)
        return dict(stats)

    def send_advertisement(self, flood: bool = False) -> str:
        """Send a device advertisement, optionally as a flood.

        Args:
            flood: If True, broadcast with 255-hop flood.

        Returns:
            'ok' on success, error string otherwise.
        """
        if not self._meshcore or not self._loop:
            return "Not connected"

        future = asyncio.run_coroutine_threadsafe(
            self._meshcore.commands.send_advert(flood=flood),
            self._loop,
        )
        result = future.result(timeout=15)
        if result is None:
            return "No response from device"
        if self._is_error(result):
            return f"Error: {getattr(result, 'payload', 'unknown')}"
        logger.info(f"Advertisement sent (flood={flood}) from {self._device_name}")
        return "ok"

    # ── Regions ────────────────────────────────────────────────

    def discover_regions(self, listen: float = REGION_LISTEN, progress=None) -> list[dict]:
        """Ask the repeaters this radio reaches directly which regions they pass on.

        Transmits one short call that no repeater passes on; the repeaters that
        hear it answer.  Each of those (the ``REGION_MAX_ASKED`` heard best) is
        then sent one request, again not passed on.  Blocks until every one has
        answered or been given up on.  ``progress(done, of)`` is called as it goes.

        Returns one entry per repeater that answered the call::

            {'key': <64 hex>, 'snr': 9.5, 'snr_there': 8.0,
             'answered': True, 'regions': ['ex', 'sw'], 'unscoped': True, 'note': ''}

        ``unscoped`` says whether it also passes on packets sent to no region;
        ``note`` says why there is no answer.  Raises ``ConnectionError`` when
        the radio is not connected and ``RuntimeError`` when the radio or the
        installed library cannot make the call.
        """
        if not self.is_connected or not self._loop or not self._meshcore:
            raise ConnectionError(f"MeshCore device {self.device_id} is not connected")
        future = asyncio.run_coroutine_threadsafe(self._discover_regions(listen, progress), self._loop)
        try:
            return future.result(timeout=listen + REGION_QUEUE_WAIT + REGION_MAX_ASKED * (REGION_ANSWER_WAIT + 16) + 40)
        except (TimeoutError, concurrent.futures.TimeoutError):
            future.cancel()
            raise RuntimeError("The radio took too long to answer") from None

    @staticmethod
    def _stop_listening(mc, subscription) -> None:
        try:
            if subscription is not None and hasattr(mc, "unsubscribe"):
                mc.unsubscribe(subscription)
        except Exception:
            pass

    async def _discover_regions(self, listen: float, progress) -> list[dict]:
        mc = self._meshcore
        call = getattr(mc.commands, "send_node_discover_req", None)
        answer_type = getattr(EventType, "DISCOVER_RESPONSE", None)
        if call is None or answer_type is None or getattr(EventType, "BINARY_RESPONSE", None) is None:
            raise RuntimeError("The installed meshcore library cannot look for repeaters; a newer one is needed")
        tag = random.getrandbits(32) or 1
        tag_hex = tag.to_bytes(4, "little").hex()
        found: dict[str, dict] = {}

        async def heard(event):
            p = getattr(event, "payload", None) or {}
            key = str(p.get("pubkey") or "").lower()
            if p.get("tag") != tag_hex or len(key) != 64:
                return
            found.setdefault(key, {"key": key, "snr": p.get("SNR"), "snr_there": p.get("SNR_in")})

        # A radio that is not sending would only add this call to the others
        # it is holding: leave it be.
        before = await self._sent_so_far()
        if before and before[1]:
            await asyncio.sleep(REGION_QUEUE_WAIT)
            again = await self._sent_so_far()
            if again and again[1] and again[0] == before[0]:
                raise RuntimeError(NOT_TRANSMITTED)
            before = again

        listening = mc.subscribe(answer_type, heard)
        try:
            sent = await call(_REPEATERS, prefix_only=False, tag=tag)
            if sent is None or self._is_error(sent):
                logger.info(f"The radio refused the call for repeaters: {self._said(sent)}")
                raise RuntimeError("The radio would not make the call; its firmware may be too old to look for repeaters")
            await asyncio.sleep(max(0.0, listen))
        finally:
            self._stop_listening(mc, listening)
        if not found and before:
            after = await self._sent_so_far()
            if after and after[0] == before[0]:
                raise RuntimeError(NOT_TRANSMITTED)

        def heard_best(entry):
            snr = entry.get("snr")
            return -snr if isinstance(snr, (int, float)) and not isinstance(snr, bool) else 99.0

        nearest = sorted(found.values(), key=heard_best)[:REGION_MAX_ASKED]
        logger.info(f"Region discovery from {self._device_name}: {len(found)} repeater(s) answered the call")
        # The radio's list of contacts decides how each request is sent.
        try:
            if hasattr(mc, "ensure_contacts"):
                await asyncio.wait_for(mc.ensure_contacts(follow=True), timeout=20)
        except Exception as e:
            logger.debug(f"Could not refresh contacts before asking for regions: {e}")
        for done, entry in enumerate(nearest):
            if progress:
                try:
                    progress(done, len(nearest))
                except Exception:
                    pass
            try:
                entry.update(await self._ask_regions(entry["key"]))
            except Exception as e:
                logger.warning(f"Asking {entry['key'][:12]} for its regions failed: {e}")
                entry.update(answered=False, regions=[], unscoped=False, note="the request could not be sent")
        return nearest

    @staticmethod
    def _said(result) -> str:
        """What the radio answered, for the log."""
        if result is None:
            return "no answer"
        return f"{getattr(result, 'type', '')} {getattr(result, 'payload', None) or ''}".strip()

    async def _sent_so_far(self) -> tuple[int, int] | None:
        """How many packets the radio has transmitted since it started and how
        many are waiting to go out, or ``None`` when it cannot say."""
        cmds = self._meshcore.commands
        counts = []
        for name, part in (("get_stats_packets", "sent"), ("get_stats_core", "queue_len")):
            ask = getattr(cmds, name, None)
            if ask is None:
                return None
            try:
                answer = await ask()
            except Exception:
                return None
            value = (getattr(answer, "payload", None) or {}).get(part) if not self._is_error(answer) else None
            if not isinstance(value, int) or isinstance(value, bool):
                return None
            counts.append(value)
        return counts[0], counts[1]

    async def _lend_contact(self, key: str) -> str:
        """Put a repeater in the radio's contacts, with a route straight to
        it, for as long as it is being asked.  Returns ``''`` or why not."""
        add = getattr(self._meshcore.commands, "add_contact", None)
        if add is None:
            return "the installed meshcore library cannot add a contact"
        # A full radio may make room by dropping its oldest contact: do not
        # cost it one.  A station that clears stale contacts does so now.
        if self._list_is_full():
            await self._radio_contacts()        # the library's copy of the list only ever grows: look again
        if self._list_is_full() and not (await self._make_room()):
            return CONTACT_LIST_FULL
        contact = {"public_key": key, "type": _A_REPEATER, "flags": 0, "out_path_len": 0, "out_path": "",
                   "out_path_hash_mode": 0, "adv_name": key[:12], "last_advert": int(time.time()),
                   "adv_lat": 0.0, "adv_lon": 0.0}
        added = await add(contact)
        if added is None or self._is_error(added):
            logger.info(f"The radio would not hold {key[:12]} as a contact: {self._said(added)}")
            return "the radio could not take it as a contact; its list may be full"
        return ""

    # ── Room in the radio's list of contacts ───────────────────

    def clear_contacts(self, rule: dict, timeout: float = 180.0) -> dict:
        """Take the contacts that have gone out of the radio's list (see
        :mod:`meshconsole.contacts`).  Blocks until it is done.

        ``rule``: ``heard`` (``{node id: seconds}``, when the station last
        heard each node), ``since`` (when that record begins), ``keep`` (ids
        never to take out), ``stale_days``, ``keep_free`` and ``report_only``
        (say what would go, take nothing).  It is kept, and used again when a
        repeater has to be lent to a full radio.

        Returns what :func:`meshconsole.contacts.choose` found, with
        ``taken`` (how many the radio let go), ``free_now`` and
        ``report_only``.  Raises ``ConnectionError`` when the radio is not
        connected and ``RuntimeError`` when it would not give its list.
        """
        if not self.is_connected or not self._loop or not self._meshcore:
            raise ConnectionError(f"MeshCore device {self.device_id} is not connected")
        future = asyncio.run_coroutine_threadsafe(self._clear_contacts(rule), self._loop)
        try:
            return future.result(timeout=timeout)
        except (TimeoutError, concurrent.futures.TimeoutError):
            future.cancel()
            raise RuntimeError("The radio took too long over its contacts") from None

    async def _clear_contacts(self, rule: dict) -> dict:
        # One at a time: a second going-through would ask the radio for
        # contacts the first had just taken out, and count each as a refusal.
        if self._contact_lock is None:
            self._contact_lock = asyncio.Lock()
        async with self._contact_lock:
            return await self._clear_contacts_now(rule)

    async def _clear_contacts_now(self, rule: dict) -> dict:
        self._contact_rule = dict(rule)
        held = await self._radio_contacts()
        if held is None:
            raise RuntimeError("The radio did not give its list of contacts")
        room = self._radio_info.get("max_contacts")
        report = choose_contacts(
            held, rule.get("heard") or {}, time.time(), room if isinstance(room, int) else None,
            stale_days=rule.get("stale_days", 30), keep_free=rule.get("keep_free", 0),
            keep=rule.get("keep") or (), since=rule.get("since"))
        report["report_only"] = bool(rule.get("report_only"))
        report["taken"], report["free_now"] = 0, (room - len(held)) if isinstance(room, int) and room > 0 else None
        if report["report_only"]:
            return report
        remove = getattr(self._meshcore.commands, "remove_contact", None)
        if remove is None:
            raise RuntimeError("The installed meshcore library cannot remove a contact")
        refused = 0
        for entry in report["stale"] + report["for_room"]:
            try:
                gone = await remove(entry["key"])
            except Exception as e:
                logger.info(f"Taking {entry['key'][:12]} out of the radio's contacts failed: {e}")
                gone = None
            if gone is None or self._is_error(gone):
                refused += 1
                if refused >= CONTACT_REFUSALS:
                    logger.warning(f"{self._device_name}: the radio refused {refused} contacts running "
                                   f"({self._said(gone)}); its list is left as it is")
                    break
                continue
            refused = 0
            report["taken"] += 1
            self._off_the_radio(entry["key"])
            await asyncio.sleep(0.02)           # the radio goes on receiving between two
        if report["free_now"] is not None:
            report["free_now"] += report["taken"]
        return report

    async def _radio_contacts(self) -> dict | None:
        """The contacts the radio holds now, ``{public key: contact}``, read
        afresh; ``None`` when it would not say.  The library adds to its own
        copy of the list and never takes away, so its copy and ours are put
        right by this one."""
        try:
            answer = await self._meshcore.commands.get_contacts(lastmod=0)
        except Exception as e:
            logger.info(f"The radio's contacts could not be read: {e}")
            return None
        listed = getattr(answer, "payload", None)
        if answer is None or self._is_error(answer) or not isinstance(listed, dict):
            return None
        held = {str(c.get("public_key") or key).lower(): dict(c) for key, c in listed.items() if isinstance(c, dict)}
        copy = getattr(self._meshcore, "contacts", None)
        if isinstance(copy, dict):
            for key in [k for k in copy if str(k).lower() not in held]:
                copy.pop(key, None)
        for prefix, ours in self.contacts_snapshot():
            if "out_path_len" in ours and str(ours.get("_full_pub_key") or ours.get("public_key") or "").lower() not in held:
                self._off_the_radio(str(ours.get("_full_pub_key") or ours.get("public_key") or prefix))
        return held

    def _off_the_radio(self, key: str) -> None:
        """The radio no longer holds this node: say so in the library's copy
        of its list and in ours, which keeps the node's name and position
        but not the route only a contact has."""
        key = str(key or "").lower()
        copy = getattr(self._meshcore, "contacts", None)
        if isinstance(copy, dict):
            for held in [k for k in copy if str(k).lower() == key]:
                copy.pop(held, None)
        ours = self._contacts.get(key[:12])
        if ours is not None and "out_path_len" in ours:
            for part in ("out_path_len", "out_path", "out_path_hash_mode"):
                ours.pop(part, None)
            self._contacts_generation += 1

    def _list_is_full(self) -> bool:
        room, held = self._radio_info.get("max_contacts"), getattr(self._meshcore, "contacts", None)
        return isinstance(room, int) and room > 0 and isinstance(held, dict) and len(held) >= room

    async def _make_room(self) -> bool:
        """Clear stale contacts now, when the station does that, because a
        place is needed.  True when the list then has one."""
        rule = self._contact_rule
        if not rule or rule.get("report_only"):
            return False
        try:
            report = await self._clear_contacts(rule)
        except Exception as e:
            logger.info(f"{self._device_name}: no room could be made among the radio's contacts: {e}")
            return False
        logger.info(f"{self._device_name}: made room among the radio's contacts for a repeater to be asked: "
                    f"took out {report['taken']}")
        return not self._list_is_full()

    def _radio_contact(self, key: str) -> dict | None:
        """The radio's own entry for a node, as the library holds it (with the
        way the radio would send to it), or ``None`` when it has none."""
        lookup = getattr(self._meshcore, "get_contact_by_key_prefix", None)
        try:
            contact = lookup(key) if lookup else None
        except Exception:
            contact = None
        return contact if isinstance(contact, dict) and "out_path_len" in contact else None

    async def _ask_regions(self, key: str) -> dict:
        """Ask one repeater in earshot for the regions it passes on.

        A repeater answers this only when it is sent straight to it, not as a
        flood.  The radio sends a request the way its contact for the node
        says: along the stored route for one it has a route to, as a flood
        for one it holds without a route; in that case the contact is given
        an empty route for the moment of sending and put back as it was.

        A node the radio does not hold is asked straight by newer firmware.
        Older firmware (1.14 is one) refuses, and needs the node among its
        contacts to send the request and to read the answer: the repeater is
        then lent to the radio as a contact until it has answered or been
        given up on, and taken out again."""
        mc = self._meshcore
        cmds = mc.commands
        nothing = {"answered": False, "regions": [], "unscoped": False}
        contact = self._radio_contact(key)
        hops = contact.get("out_path_len") if contact else 0
        back = b"\x00"                       # the way back: straight, no repeater between
        borrowed = False
        if contact is not None and isinstance(hops, int) and hops > 0:
            size = (contact.get("out_path_hash_mode") or 0) + 1
            try:
                path = bytes.fromhex(contact.get("out_path") or "")
            except ValueError:
                path = b""
            if size not in (1, 2, 3) or len(path) != hops * size:
                return {**nothing, "note": "the radio's stored route to it could not be read"}
            steps = [path[i:i + size] for i in range(0, len(path), size)]
            back = bytes([hops | ((size - 1) << 6)]) + b"".join(reversed(steps))

        answers: dict[str, str] = {}

        async def answered(event):
            p = getattr(event, "payload", None) or {}
            if p.get("tag"):
                answers[str(p["tag"])] = str(p.get("data") or "")

        listening = mc.subscribe(EventType.BINARY_RESPONSE, answered)
        lent = False
        try:
            if contact is not None and hops == -1:
                try:
                    set_path = await cmds.change_contact_path(contact, "", path_hash_mode=0)
                except TypeError:
                    set_path = await cmds.change_contact_path(contact, "")
                if set_path is None or self._is_error(set_path):
                    return {**nothing, "note": "the radio would not set a direct route to it"}
                borrowed = True
            try:
                frame = bytes([_ASK_ANONYMOUSLY]) + bytes.fromhex(key) + bytes([_ASK_FOR_REGIONS]) + back
                sent = await cmds.send(frame, [EventType.MSG_SENT, EventType.ERROR])
                if contact is None and self._is_error(sent):
                    why_not = await self._lend_contact(key)
                    if why_not:
                        return {**nothing, "note": why_not}
                    lent = True
                    sent = await cmds.send(frame, [EventType.MSG_SENT, EventType.ERROR])
            finally:
                if borrowed:
                    try:
                        await cmds.reset_path(contact)
                    except Exception as e:
                        logger.warning(f"Could not put back the route of {key[:12]}: {e}")
            if sent is None or self._is_error(sent):
                logger.info(f"The radio would not send the request to {key[:12]}: {self._said(sent)}")
                return {**nothing, "note": "the radio would not send the request; its firmware may be too old"}
            info = getattr(sent, "payload", None) or {}
            if info.get("type") == 1:
                # Sent as a flood: the radio holds this node without a route
                # and the library did not know.  A repeater does not answer that.
                return {**nothing, "note": "the radio had no direct route to it"}
            tag = info.get("expected_ack")
            tag = tag.hex() if isinstance(tag, (bytes, bytearray)) else str(tag or "")
            suggested = info.get("suggested_timeout")
            wait = suggested / 800.0 if isinstance(suggested, (int, float)) and suggested > 0 else 0.0
            deadline = time.monotonic() + min(REGION_ANSWER_WAIT, max(REGION_ANSWER_MIN, wait))
            while tag not in answers and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            if tag not in answers:
                return {**nothing, "note": "it did not answer"}
            try:
                data = bytes.fromhex(answers[tag])
            except ValueError:
                return {**nothing, "note": "its answer could not be read"}
            # The answer: the repeater's clock (4 bytes), then the names.
            names, unscoped = parse_names(data[4:])
            return {"answered": True, "regions": names, "unscoped": unscoped, "note": ""}
        finally:
            self._stop_listening(mc, listening)
            if lent:
                try:
                    gone = await cmds.remove_contact(key)
                    if gone is None or self._is_error(gone):
                        logger.warning(f"The radio kept {key[:12]} as a contact: {self._said(gone)}")
                    else:
                        self._off_the_radio(key)
                except Exception as e:
                    logger.warning(f"Could not take {key[:12]} out of the radio's contacts again: {e}")

    def on_packet_received(self, callback: Callable[[UnifiedPacket], None]) -> None:
        """Register a callback for incoming packets."""
        self._packet_callback = callback

    def on_connection_established(self, callback: Callable[[], None]) -> None:
        """Register a callback for connection establishment."""
        self._connection_callback = callback

    def on_connection_lost(self, callback: Callable[[], None]) -> None:
        """Register a callback for connection loss."""
        self._disconnection_callback = callback

    # ══════════════════════════════════════════════════════════════
    # Async event loop (runs in background thread)
    # ══════════════════════════════════════════════════════════════

    def _run_async_loop(self):
        """Run the async event loop in a dedicated thread."""
        loop = asyncio.new_event_loop()
        self._loop = loop
        asyncio.set_event_loop(loop)
        me = threading.current_thread()
        try:
            try:
                loop.run_until_complete(self._async_connect())
            except Exception as exc:
                mc = self._meshcore
                if mc is not None:
                    # Release the serial port / socket we may have opened.
                    try:
                        loop.run_until_complete(asyncio.wait_for(mc.disconnect(), timeout=5))
                    except Exception:
                        pass
                if self._thread is me:
                    self._meshcore = None
                    self._connected = False
                self._connect_error = exc
                self._connect_event.set()
                return
            self._connect_event.set()
            try:
                loop.run_forever()
            except Exception as exc:
                logger.error(f"MeshCore event loop error: {exc}")
        finally:
            # A stale thread from an earlier connection must not knock out the
            # connection that replaced it.
            if self._thread is me:
                self._connected = False
                if self._loop is loop:
                    self._loop = None
            try:
                loop.close()
            except Exception:
                pass

    async def _async_connect(self):
        """Establish the async connection to a MeshCore device."""
        self_info = None
        if self._connection_type == ConnectionType.BLE:
            self._meshcore = await MeshCore.create_ble(
                self._address, pin=self._pin
            )
        elif self._connection_type == ConnectionType.USB:
            # Use lower-level API to set 15s timeout before connect — some boards
            # need >5s to respond to appstart after cold boot
            from meshcore import SerialConnection as _SerialCx
            cx = _SerialCx(self._address, 115200)
            self._meshcore = MeshCore(cx, default_timeout=15)
            self_info = await self._meshcore.connect()
        elif self._connection_type == ConnectionType.TCP:
            self._meshcore = await MeshCore.create_tcp(
                self._address, self._port or 4000
            )
        else:
            raise ValueError(f"Unsupported connection type: {self._connection_type}")

        if self._meshcore is None:
            raise ConnectionError(
                f"Failed to connect to MeshCore device at {self._address}. "
                "Ensure the device is running MeshCore companion firmware "
                "and the connection type is correct."
            )

        # Mark connected early so the health check grace period protects
        # the bootstrap config phase from being killed prematurely
        self._connected = True

        # Initialize device state — subscribe to events AFTER bootstrap
        # to avoid DISCONNECTED events killing the connection during config
        def _answered(res) -> bool:
            return bool(res is not None and not self._is_error(res)
                        and getattr(res, "payload", None))

        if not _answered(self_info):
            # Either the transport did not run appstart itself (BLE/TCP) or
            # the board was slow after a cold boot: ask (again).
            self_info = await self._meshcore.commands.send_appstart()
        logger.debug(f"send_appstart result type: {getattr(self_info, 'type', None)}")
        if not _answered(self_info) and not self._load_bootstrap_config():
            # No self-info and nothing to bootstrap it with: this is not a
            # responsive MeshCore companion radio.  Fail the connect so the
            # supervisor retries with backoff instead of reporting a dead
            # device as connected forever.
            raise ConnectionError(
                f"MeshCore device at {self._address} did not answer the app-start query"
            )
        if _answered(self_info):
            info = self_info.payload
            # meshcore_py may use different key names — try common variants
            self._local_pub_key = (
                info.get("pub_key", "")
                or info.get("public_key", "")
                or info.get("pubkey", "")
            )
            self._device_name = (
                info.get("name", "")
                or info.get("adv_name", "")
                or info.get("device_name", "")
            )
            if self._local_pub_key:
                self._local_node_id = f"mc:{self._local_pub_key[:12]}"
            logger.info(f"Self info: name={self._device_name}, pub_key={self._local_pub_key[:12] if self._local_pub_key else 'N/A'}")

        # If self_info is empty or has a default hex name (SPIFFS persistence
        # failure), apply bootstrap config from device_bootstrap.ini.
        # This configures the device inline during the existing connection —
        # no separate connect/disconnect cycle that would corrupt SPIFFS.
        _needs_bootstrap = (
            not self._device_name
            or (len(self._device_name) == 8 and all(c in '0123456789ABCDEFabcdef' for c in self._device_name))
        )
        if _needs_bootstrap:
            bc = self._load_bootstrap_config()
            if bc:
                logger.info(f"Empty self info for {self._device_id} — applying bootstrap config inline")
                try:
                    if 'name' in bc:
                        await self._meshcore.commands.set_name(bc['name'])
                    if 'freq' in bc:
                        await self._meshcore.commands.set_radio(
                            bc['freq'], bc.get('bw', 62.5), bc.get('sf', 8), bc.get('cr', 8))
                    if 'lat' in bc and 'lon' in bc:
                        await self._meshcore.commands.set_coords(bc['lat'], bc['lon'])
                    if 'tx_power' in bc:
                        await self._meshcore.commands.set_tx_power(bc['tx_power'])
                    await self._meshcore.commands.set_autoadd_config(1)
                    for ch_idx, ch_conf in bc.get('channels', {}).items():
                        ch_name = ch_conf['name'] if isinstance(ch_conf, dict) else ch_conf
                        ch_secret = None
                        if isinstance(ch_conf, dict) and ch_conf.get('secret'):
                            ch_secret = bytes.fromhex(ch_conf['secret'])
                        await self._meshcore.commands.set_channel(ch_idx, ch_name, ch_secret)
                        logger.info(f"Bootstrap channel {ch_idx}: {ch_name}")
                    self._device_name = bc.get('name', self._device_id)
                    logger.info(f"Bootstrap config applied: {self._device_name}")
                except Exception as e:
                    logger.warning(f"Failed to apply bootstrap config: {e}")
                    self._device_name = self._device_id or 'MeshCore'
            else:
                self._device_name = self._device_id or 'MeshCore'
                logger.warning(f"Empty self info for {self._device_id}, no bootstrap config found")

        device_info = await self._meshcore.commands.send_device_query()
        logger.debug(f"device_query result type: {getattr(device_info, 'type', None)}")
        about = getattr(device_info, 'payload', None)
        self._radio_info = dict(about) if isinstance(about, dict) and not self._is_error(device_info) else {}
        if self._radio_info.get('ver') or self._radio_info.get('fw ver') is not None:
            logger.info(f"{self._device_name}: firmware {self._radio_info.get('ver') or '?'} "
                        f"(code {self._radio_info.get('fw ver', '?')}), {self._radio_info.get('model') or 'model not given'}, "
                        f"room for {self._radio_info.get('max_contacts', '?')} contacts")

        # Set time on the device
        await self._meshcore.commands.set_time(int(time.time()))

        # Now subscribe to events — after bootstrap is complete so
        # transient serial glitches during config don't kill the connection
        self._meshcore.subscribe(EventType.CONTACT_MSG_RECV, self._on_contact_message)
        self._meshcore.subscribe(EventType.CHANNEL_MSG_RECV, self._on_channel_message)
        self._meshcore.subscribe(EventType.ADVERTISEMENT, self._on_advertisement)
        self._meshcore.subscribe(EventType.BATTERY, self._on_battery)
        self._meshcore.subscribe(EventType.TELEMETRY_RESPONSE, self._on_telemetry)
        self._meshcore.subscribe(EventType.PATH_RESPONSE, self._on_path_response)
        self._meshcore.subscribe(EventType.ACK, self._on_ack)
        self._meshcore.subscribe(EventType.DISCONNECTED, self._on_disconnected)
        self._meshcore.subscribe(EventType.STATUS_RESPONSE, self._on_status_response)
        self._meshcore.subscribe(EventType.RX_LOG_DATA, self._on_rx_log_data)
        self._meshcore.subscribe(EventType.MESSAGES_WAITING, self._on_messages_waiting)

        # A delivered channel message says how many hops it took, not which
        # repeaters they were.  The library can match the message to the frame
        # that carried it and hand over that frame's path.  Older releases did
        # so unasked; newer ones wait to be told.
        ask = getattr(self._meshcore, "set_decrypt_channel_logs", None)
        if callable(ask):
            try:
                ask(True)
            except Exception as exc:
                logger.debug(f"Channel path matching not turned on: {exc}")

        # Fetch contacts — payload is dict[full_pubkey_hex -> contact_dict]
        contacts_result = await self._meshcore.commands.get_contacts(lastmod=0)
        if contacts_result and hasattr(contacts_result, "payload") and contacts_result.payload:
            contacts_dict = contacts_result.payload
            if isinstance(contacts_dict, dict):
                for pub_key, contact in list(contacts_dict.items()):
                    # meshcore_py uses 'public_key' and full hex key as dict key
                    prefix = pub_key[:12] if pub_key else ""
                    if prefix:
                        contact = dict(contact)
                        contact["_full_pub_key"] = pub_key
                        self._contacts[prefix] = contact
                self._contacts_generation += 1

        logger.info(f"Loaded {len(self._contacts)} contacts from device")

        # Fetch channels (try indices 0-7)
        self._channels = []
        for idx in range(8):
            try:
                ch_result = await self._meshcore.commands.get_channel(idx)
                if ch_result and hasattr(ch_result, "payload") and ch_result.payload:
                    if self._is_error(ch_result):
                        continue
                    ch_info = dict(ch_result.payload)
                    # meshcore_py uses 'channel_name' not 'name'
                    ch_name = ch_info.get("channel_name", "") or ch_info.get("name", "")
                    ch_info["_resolved_name"] = ch_name
                    ch_info["_idx"] = idx
                    self._channels.append(ch_info)
                    if ch_name:
                        logger.debug(f"Channel {idx}: {ch_name}")
            except Exception:
                break

        logger.info(f"Loaded {len(self._channels)} channels")

        # Start auto message fetching
        await self._meshcore.start_auto_message_fetching()

        self._connected = True
        logger.info(
            f"MeshCore connected via {self._connection_type.value} "
            f"(node: {self._local_node_id})"
        )

        if self._connection_callback:
            self._connection_callback()

    # ══════════════════════════════════════════════════════════════
    # Event handlers — convert meshcore events to UnifiedPacket
    # ══════════════════════════════════════════════════════════════

    async def _on_contact_message(self, event):
        """Convert a MeshCore contact message to a UnifiedPacket."""
        payload = event.payload
        ts = payload.get("timestamp", 0)
        timestamp = (
            datetime.fromtimestamp(ts).isoformat() if ts else datetime.now().isoformat()
        )
        pubkey_prefix = payload.get("pubkey_prefix", "unknown")

        # Enrich payload with the RX context of the frame that carried it
        rx_snr, rx_rssi, rx_path, rx_hash_size = self._take_rx_context()
        snr = payload.get("snr") or rx_snr
        rssi = payload.get("rssi") or rx_rssi
        enriched = dict(payload)
        if snr is not None:
            enriched["snr"] = snr
        if rssi is not None:
            enriched["rssi"] = rssi
        if rx_path:
            enriched.setdefault("path", rx_path)
            enriched.setdefault("path_hash_size", rx_hash_size)

        packet = UnifiedPacket(
            timestamp=timestamp,
            from_id=f"mc:{pubkey_prefix}",
            to_id=self._local_node_id or "self",
            from_name=self._resolve_contact_name(pubkey_prefix),
            to_name="Local",
            port_name="TEXT_MESSAGE",
            backend=BackendType.MESHCORE,
            message=payload.get("text", ""),
            snr=snr,
            rssi=rssi,
            hop_limit=payload.get("path_len"),
            raw_packet=enriched,
        )
        self._emit_packet(packet)

    async def _on_channel_message(self, event):
        """Convert a MeshCore channel message to a UnifiedPacket."""
        payload = event.payload
        ts = payload.get("timestamp", 0)
        timestamp = (
            datetime.fromtimestamp(ts).isoformat() if ts else datetime.now().isoformat()
        )

        channel_idx = payload.get("channel_idx", 0)
        ch = self._channel_by_index(channel_idx)
        channel_name = (ch.get("_resolved_name") if ch else "") or f"ch{channel_idx}"
        # Strip # prefix — MeshCore uses it for auto-key derivation but
        # the display name should be consistent (e.g. "Public" not "#Public")
        if channel_name.startswith('#'):
            channel_name = channel_name[1:]
        pubkey_prefix = payload.get("pubkey_prefix", "")
        text = payload.get("text", "")

        # Resolve sender name
        if pubkey_prefix:
            from_name = self._resolve_contact_name(pubkey_prefix)
            from_id = f"mc:{pubkey_prefix}"
        else:
            # Channel messages may not have sender pubkey.
            # MeshCore convention: message text is "SenderName: actual message"
            from_name = "Unknown"
            from_id = "channel"
            embedded_name = group_sender(text)
            if embedded_name:
                from_name = embedded_name
                from_id = embedded_name

        rx_type = self._last_rx_type
        rx_scope = self._take_rx_scope()
        rx_snr, rx_rssi, rx_path, rx_hs = self._take_rx_context()
        snr = payload.get("snr") or rx_snr
        rssi = payload.get("rssi") or rx_rssi
        enriched = dict(payload)
        if snr is not None:
            enriched["snr"] = snr
        if rssi is not None:
            enriched["rssi"] = rssi
        # A library that does not match a message to its frame leaves the
        # path out.  The receive-log frame just before the message is the one
        # that carried it: take its path, but only when the two agree on what
        # it was -- a group text, the same number of hops, named by the same
        # number of bytes.  A library that looked and found nothing (it leaves
        # txt_hash) has the better answer, so nothing is guessed after it.
        if (not enriched.get("path") and rx_path and rx_type == "GRP_TXT"
                and "txt_hash" not in payload):
            hops, mode = payload.get("path_len"), payload.get("path_hash_mode")
            if (isinstance(hops, int) and not isinstance(hops, bool)
                    and len(rx_path) == hops * rx_hs * 2
                    and (not isinstance(mode, int) or mode + 1 == rx_hs)):
                enriched["path"] = rx_path
                enriched["path_hash_size"] = rx_hs
        # The region the message was sent to, from the frame that carried it:
        # the frame whose text the library hashed to this message's.  A frame
        # the library could not hash is taken when it came just before, was a
        # group text and came the same number of hops.
        scope = None
        if payload.get("txt_hash") is not None:
            scope = self._scopes_by_msg.pop(payload["txt_hash"], None)
        if (scope is None and rx_scope and rx_type == "GRP_TXT" and rx_scope.get("hash") is None
                and rx_scope.get("hops") == payload.get("path_len")):
            scope = rx_scope
        if scope:
            enriched["scope"] = {k: scope[k] for k in ("code", "type", "payload")}

        packet = UnifiedPacket(
            timestamp=timestamp,
            from_id=from_id,
            to_id=f"channel:{channel_name}",
            from_name=from_name,
            to_name=channel_name,
            port_name="TEXT_MESSAGE",
            backend=BackendType.MESHCORE,
            message=payload.get("text", ""),
            snr=snr,
            rssi=rssi,
            raw_packet=enriched,
        )
        self._emit_packet(packet)

    async def _on_advertisement(self, event):
        """Convert an advertisement to a NODEINFO-equivalent UnifiedPacket.

        The ADVERTISEMENT event from meshcore_py may only contain 'public_key'.
        The richer data (name, lat, lon) arrives via RX_LOG_DATA and is stored
        in the contacts cache.  We merge both sources here.
        """
        payload = event.payload
        pub_key = (
            payload.get("public_key", "")
            or payload.get("pub_key", "")
            or payload.get("pubkey", "")
        )
        prefix = pub_key[:12] if pub_key else "unknown"

        # Skip if any MeshCore instance already emitted for this advert recently
        with MeshCoreBackend._shared_advert_lock:
            last_emit = self._recent_advert_emits.get(prefix, 0)
            if time.time() - last_emit < 3:
                return

        # Look up existing contact info for richer data
        existing = self._contacts.get(prefix, {})
        adv_name = (
            payload.get("name", "")
            or payload.get("adv_name", "")
            or existing.get("adv_name", "")
            or prefix
        )
        latitude = payload.get("latitude") or payload.get("adv_lat") or existing.get("adv_lat")
        longitude = payload.get("longitude") or payload.get("adv_lon") or existing.get("adv_lon")

        # Pull SNR/RSSI from contacts cache (set by RX_LOG_DATA which fires first)
        snr = existing.get("_last_snr")
        rssi = existing.get("_last_rssi")

        # Enrich raw_packet with resolved data so it persists to DB
        enriched_raw = dict(payload)
        enriched_raw["adv_name"] = adv_name
        if pub_key:
            enriched_raw["public_key"] = pub_key
        if latitude:
            enriched_raw["adv_lat"] = latitude
        if longitude:
            enriched_raw["adv_lon"] = longitude
        if snr is not None:
            enriched_raw["snr"] = snr
        if rssi is not None:
            enriched_raw["rssi"] = rssi
        _s, _r, rx_path, rx_hash_size = self._take_rx_context()
        if rx_path:
            enriched_raw["path"] = rx_path
            enriched_raw["path_hash_size"] = rx_hash_size
            enriched_raw["path_len"] = len(rx_path) // max(1, rx_hash_size * 2)

        packet = UnifiedPacket(
            timestamp=datetime.now().isoformat(),
            from_id=f"mc:{prefix}",
            to_id="broadcast",
            from_name=adv_name,
            to_name="all",
            port_name="NODEINFO",
            backend=BackendType.MESHCORE,
            payload=f"Advertisement: {adv_name}",
            latitude=latitude,
            longitude=longitude,
            hop_limit=enriched_raw.get("path_len"),
            snr=snr,
            rssi=rssi,
            raw_packet=enriched_raw,
        )

        # Update contacts cache
        self._store_contact(prefix, {
            **existing,
            "pub_key_prefix": prefix,
            "adv_name": adv_name,
            "_full_pub_key": pub_key or existing.get("_full_pub_key", ""),
            "adv_lat": latitude,
            "adv_lon": longitude,
            "last_seen": datetime.now().isoformat(),
        })
        self._emit_packet(packet)

    async def _on_battery(self, event):
        """Convert a battery event to a TELEMETRY UnifiedPacket."""
        payload = event.payload
        voltage_mv = payload.get("voltage_mv", 0)
        voltage_v = voltage_mv / 1000.0 if voltage_mv else None

        packet = UnifiedPacket(
            timestamp=datetime.now().isoformat(),
            from_id=self._local_node_id or "self",
            to_id=self._local_node_id or "self",
            from_name=self._device_name or "Local",
            to_name="Local",
            port_name="TELEMETRY",
            backend=BackendType.MESHCORE,
            voltage=voltage_v,
            payload=f"Battery: {voltage_mv}mV",
            raw_packet=payload,
        )
        self._emit_packet(packet)

    async def _on_telemetry(self, event):
        """Convert a telemetry response to a TELEMETRY UnifiedPacket."""
        payload = event.payload

        packet = UnifiedPacket(
            timestamp=datetime.now().isoformat(),
            from_id=self._local_node_id or "self",
            to_id=self._local_node_id or "self",
            from_name=self._device_name or "Local",
            to_name="Local",
            port_name="TELEMETRY",
            backend=BackendType.MESHCORE,
            payload=str(payload),
            raw_packet=payload,
        )
        self._emit_packet(packet)

    async def _on_path_response(self, event):
        """Convert a path response to a TRACEROUTE UnifiedPacket."""
        payload = event.payload
        logger.info(f"PATH_RESPONSE received: {payload}")

        # Only a response to a path discovery *we* sent, for the node we
        # asked about, counts as a traceroute result.
        pending = self._pending_traceroute
        if pending and time.monotonic() - pending[1] <= _TRACEROUTE_WINDOW:
            want = pending[0]
            got = str((payload or {}).get("pubkey_pre", "") or "").lower()
            if not got or not want or got.startswith(want[:len(got)]) or want.startswith(got):
                self._pending_traceroute = None
                dest_id = f"mc:{got or want}"
                self._report_traceroute({
                    'success': True,
                    'timestamp': datetime.now().isoformat(),
                    'destination': dest_id,
                    'route': [{'node': dest_id, 'snr': None}],
                    'out_path': (payload or {}).get('out_path', ''),
                    'in_path': (payload or {}).get('in_path', ''),
                    'out_path_hash_len': (payload or {}).get('out_path_hash_len', 1),
                    'in_path_hash_len': (payload or {}).get('in_path_hash_len', 1),
                    'raw': str(self._sanitize_for_json(payload)),
                    'backend': 'meshcore',
                })

        packet = UnifiedPacket(
            timestamp=datetime.now().isoformat(),
            from_id=self._local_node_id or "self",
            to_id=self._local_node_id or "self",
            from_name=self._device_name or "Local",
            to_name="Local",
            port_name="TRACEROUTE",
            backend=BackendType.MESHCORE,
            payload=str(payload),
            raw_packet=payload,
        )
        self._emit_packet(packet)

    async def _on_status_response(self, event):
        """Convert a status response to a TELEMETRY UnifiedPacket."""
        payload = event.payload

        packet = UnifiedPacket(
            timestamp=datetime.now().isoformat(),
            from_id=self._local_node_id or "self",
            to_id=self._local_node_id or "self",
            from_name=self._device_name or "Local",
            to_name="Local",
            port_name="TELEMETRY",
            backend=BackendType.MESHCORE,
            payload=str(payload),
            raw_packet=payload,
        )
        self._emit_packet(packet)

    async def _on_ack(self, event):
        """Convert an ACK event to a ROUTING UnifiedPacket."""
        payload = event.payload

        packet = UnifiedPacket(
            timestamp=datetime.now().isoformat(),
            from_id=self._local_node_id or "self",
            to_id=self._local_node_id or "self",
            from_name=self._device_name or "Local",
            to_name="Local",
            port_name="ROUTING",
            backend=BackendType.MESHCORE,
            payload=str(payload),
            raw_packet=payload,
        )
        self._emit_packet(packet)

    def _own_channel_hashes(self) -> set:
        """One-byte channel hashes (as hex) of the channels this radio holds."""
        return {c.get("channel_hash") for c in self._channels if c.get("channel_hash")}

    def _is_own_channel(self, payload) -> bool:
        """True when an overheard group packet is on one of our own channels."""
        h = group_channel_hash(payload.get("pkt_payload"))
        return h is not None and h in self._own_channel_hashes()

    async def _on_rx_log_data(self, event):
        """Handle raw RX packet log data from MeshCore (see _handle_rx_log)."""
        self._handle_rx_log(event.payload)

    def _handle_rx_log(self, payload, heard: datetime | None = None) -> None:
        """Take in one received LoRa packet with its metadata (SNR, RSSI,
        payload type, etc.).  We use it to:
        1. Update the contacts cache with advert data (name, coords)
        2. Emit packets ONLY for types not already handled by dedicated handlers
           (CONTACT_MSG_RECV, CHANNEL_MSG_RECV, ADVERTISEMENT, etc.)

        ``heard``: when the packet was heard, when that is not this moment (a
        feeder passes a packet on a second or two after its radio heard it).
        """
        stamp = (heard or datetime.now()).isoformat()
        payload_type = payload.get("payload_typename", "") or str(payload.get("payload_type", ""))
        snr = payload.get("snr")
        rssi = payload.get("rssi")

        # Store latest signal/path data so dedicated event handlers can use it
        # (RX_LOG_DATA fires before CONTACT_MSG_RECV/CHANNEL_MSG_RECV/ADVERTISEMENT)
        self._last_rx_snr = snr
        self._last_rx_rssi = rssi
        self._last_rx_path = payload.get("path", "") or ""
        self._last_rx_path_hash_size = payload.get("path_hash_size", 1) or 1
        self._last_rx_type = payload_type
        self._last_rx_time = time.monotonic()
        # A frame sent to one region carries that region's code.  A message on
        # one of this radio's own channels is delivered without it, so it is
        # kept here for the handler that stores the message.
        self._last_rx_scope = self._frame_scope(payload) if payload_type == "GRP_TXT" else None
        if self._last_rx_scope and payload.get("msg_hash") is not None:
            kept = self._scopes_by_msg
            kept[payload["msg_hash"]] = self._last_rx_scope
            if len(kept) > 64:
                for old in list(kept)[:16]:
                    del kept[old]

        # Always update contacts cache from adverts (RX_LOG_DATA carries
        # adv_name, adv_key, and sometimes lat/lon + SNR/RSSI that the
        # ADVERTISEMENT event doesn't have)
        adv_name = payload.get("adv_name", "")
        adv_key = payload.get("adv_key", "")
        if adv_name and adv_key:
            prefix = adv_key[:12]
            existing = self._contacts.get(prefix, {})
            update = {
                **existing,
                "pub_key_prefix": prefix,
                "adv_name": adv_name,
                "_full_pub_key": adv_key,
                "last_seen": stamp,
            }
            # Store signal data and position from RX_LOG_DATA
            if snr is not None:
                update["_last_snr"] = snr
            if rssi is not None:
                update["_last_rssi"] = rssi
            adv_lat = payload.get("adv_lat") or payload.get("latitude")
            adv_lon = payload.get("adv_lon") or payload.get("longitude")
            if adv_lat:
                update["adv_lat"] = adv_lat
            if adv_lon:
                update["adv_lon"] = adv_lon
            self._store_contact(prefix, update)

        # Skip types that have dedicated event handlers to avoid duplicates:
        # CONTACT_MSG_RECV for TXT_MSG, _on_ack for ACK. ADVERT is NOT skipped
        # here — the _on_advertisement handler may not fire for all nodes.
        handled_types = {"TXT_MSG", "TEXT_MSG", "ACK"}
        if payload_type in handled_types:
            return

        # GRP_TXT on a channel this radio is a member of is decrypted by the
        # firmware and arrives via CHANNEL_MSG_RECV, which stores it; let that
        # handler have it.  GRP_TXT on any OTHER channel is chat this radio
        # merely overheard and cannot decrypt — the firmware never raises
        # CHANNEL_MSG_RECV for it, so without this it is lost.  Capture it here
        # (still encrypted); the web layer reads it when the channel name is
        # known, and shows it as channel activity when it is not.
        if payload_type == "GRP_TXT" and self._is_own_channel(payload):
            return

        # Emit packets for other types (REQ, RESPONSE, TRACE, PATH, etc.)
        pkt_hash = payload.get("pkt_hash", "")
        if adv_key:
            from_prefix = adv_key[:12]
            from_name = adv_name or self._resolve_contact_name(from_prefix)
        else:
            # Everything else here is a packet this radio overheard on its way
            # across the mesh: the radio is neither end of it.  An ANON_REQ
            # carries its sender's public key; the other types name nobody
            # exactly (the web layer offers a best guess from their one-byte
            # hashes), so they are filed under the mesh as a whole.
            from_prefix = sender_prefix(payload)
            if from_prefix:
                from_name = self._resolve_contact_name(from_prefix)
            else:
                from_prefix = UNKNOWN_SENDER
                from_name = "Mesh Network"

        port_map = {
            "ADVERT": "NODEINFO",
            "REQ": "ROUTING",
            "RESPONSE": "ROUTING",
            "TRACE": "TRACEROUTE",
            "PATH": "TRACEROUTE",
            "CONTROL": "CONTROL",
        }
        port_name = port_map.get(payload_type, payload_type or "RAW")

        # An advert that leaves its coordinates out gets the ones its node last
        # gave.  Only adverts: a request carries no position, and its caller's
        # last known one would be passed off as part of the packet.
        enriched = dict(payload)
        if adv_key and not enriched.get("adv_lat") and from_prefix in self._contacts:
            contact = self._contacts[from_prefix]
            if contact.get("adv_lat"):
                enriched["adv_lat"] = contact["adv_lat"]
            if contact.get("adv_lon"):
                enriched["adv_lon"] = contact["adv_lon"]

        packet = UnifiedPacket(
            timestamp=stamp,
            from_id=f"mc:{from_prefix}",
            to_id="broadcast",
            from_name=from_name,
            to_name="all",
            port_name=port_name,
            backend=BackendType.MESHCORE,
            payload=f"{payload_type}: {adv_name}" if adv_name else str(payload_type),
            snr=snr,
            rssi=rssi,
            hop_limit=payload.get("path_len"),
            raw_packet=enriched,
        )
        self._emit_packet(packet)
        # Track ADVERT emits to prevent duplicate from _on_advertisement (shared across instances)
        if payload_type == "ADVERT" and adv_key:
            with MeshCoreBackend._shared_advert_lock:
                now = time.time()
                emits = self._recent_advert_emits
                emits[adv_key[:12]] = now
                if len(emits) > 512:
                    for k in [k for k, t in emits.items() if now - t > 60]:
                        del emits[k]

    async def _on_messages_waiting(self, event):
        """Handle MESSAGES_WAITING — trigger message fetch."""
        logger.debug("Messages waiting on device, fetching...")
        if self._meshcore:
            try:
                await self._meshcore.commands.get_msg()
            except Exception as e:
                logger.debug(f"Error fetching messages: {e}")

    async def _on_disconnected(self, event):
        """Handle disconnection from the MeshCore device."""
        self._connected = False
        logger.warning("MeshCore device disconnected.")
        if self._disconnection_callback:
            self._disconnection_callback()

    # ══════════════════════════════════════════════════════════════
    # Internal helpers
    # ══════════════════════════════════════════════════════════════

    @staticmethod
    def _frame_scope(payload) -> dict | None:
        """The region code a received frame carries, with what is needed to
        name the region later, or ``None`` when it was sent to no region."""
        if str(payload.get("route_typename") or "").upper() not in SCOPED_ROUTES:
            return None
        code = payload.get("transport_code")
        body = payload.get("pkt_payload")
        if isinstance(body, (bytes, bytearray, memoryview)):
            body = bytes(body).hex()
        if not isinstance(code, str) or len(code) < 4 or not isinstance(body, str):
            return None
        code = code[:4].lower()
        if code in ("0000", "ffff"):
            return None
        return {"code": code, "type": payload.get("payload_type", 5), "payload": body,
                "hops": payload.get("path_len"), "hash": payload.get("msg_hash")}

    def _take_rx_scope(self) -> dict | None:
        """Return and clear the region code of the frame just received.  Call
        before :meth:`_take_rx_context`, which forgets when that frame came."""
        fresh = (time.monotonic() - self._last_rx_time) <= _RX_CONTEXT_MAX_AGE
        scope, self._last_rx_scope = self._last_rx_scope, None
        return scope if fresh else None

    def _take_rx_context(self):
        """Return and clear ``(snr, rssi, path, hash_size)`` of the RX_LOG_DATA
        frame that immediately preceded the current event.

        Stale context (a message pulled later from the device queue, say) is
        discarded rather than attributed to an unrelated packet.
        """
        fresh = (time.monotonic() - self._last_rx_time) <= _RX_CONTEXT_MAX_AGE
        ctx = (
            self._last_rx_snr if fresh else None,
            self._last_rx_rssi if fresh else None,
            self._last_rx_path if fresh else "",
            self._last_rx_path_hash_size if fresh else 1,
        )
        self._last_rx_snr = None
        self._last_rx_rssi = None
        self._last_rx_path = ""
        self._last_rx_path_hash_size = 1
        self._last_rx_time = 0.0
        return ctx

    _CONTACT_IDENTITY_KEYS = ("adv_name", "_full_pub_key", "adv_lat", "adv_lon")

    MAX_HEARD_CONTACTS = 5000     # cap on contacts only ever heard over the air

    def _store_contact(self, prefix: str, contact: dict) -> None:
        """Replace a contact entry; bump the generation only on real change.

        Route decoding rebuilds its lookup tables whenever the generation
        moves, so bumping it for every advert (which merely refreshes
        last_seen/SNR) made that cache useless.
        """
        old = self._contacts.get(prefix)
        changed = old is None or any(
            old.get(k) != contact.get(k) for k in self._CONTACT_IDENTITY_KEYS
        )
        self._contacts[prefix] = contact
        if old is None:
            self._cap_heard_contacts(keep=prefix)
        if changed:
            self._contacts_generation += 1

    def _cap_heard_contacts(self, keep: str = "") -> None:
        """Bound the contacts that were only ever *heard* over the air (not
        loaded from the radio, so without ``out_path_len``).  One transmitter —
        or a feeder — announcing random keys would otherwise grow memory for
        days and slow every route decode, which is O(contacts).  The oldest by
        ``last_seen`` go first; contacts the radio actually holds are never
        dropped, and nor is the one just stored."""
        if len(self._contacts) <= self.MAX_HEARD_CONTACTS:
            return
        heard = sorted((str(c.get("last_seen") or ""), p)
                       for p, c in self._contacts.items()
                       if p != keep and "out_path_len" not in c)
        target = len(self._contacts) - int(self.MAX_HEARD_CONTACTS * 0.9)
        dropped = 0
        for _, p in heard:
            if dropped >= target:
                break
            self._contacts.pop(p, None)
            dropped += 1
        if dropped:
            self._contacts_generation += 1

    def _resolve_contact_name(self, pubkey_prefix: str) -> str:
        """Look up a contact's advertised name by pubkey prefix."""
        contact = self._contacts.get(pubkey_prefix)
        if contact:
            return (
                contact.get("adv_name", "")
                or contact.get("name", pubkey_prefix)
                or pubkey_prefix
            )
        return pubkey_prefix

    @staticmethod
    def _sanitize_for_json(obj):
        """Make a dict JSON-serializable by converting bytes to hex strings."""
        if isinstance(obj, dict):
            return {k: MeshCoreBackend._sanitize_for_json(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [MeshCoreBackend._sanitize_for_json(v) for v in obj]
        if isinstance(obj, bytes):
            return obj.hex()
        return obj

    def _emit_packet(self, packet: UnifiedPacket) -> None:
        """Fire the registered packet callback if one is set."""
        # Sanitize raw_packet to ensure JSON serialization works
        if packet.raw_packet:
            packet.raw_packet = self._sanitize_for_json(packet.raw_packet)
        if self._verbose:
            self._print_packet(packet)
        if self._packet_callback:
            self._packet_callback(packet)

    def _print_packet(self, packet: UnifiedPacket) -> None:
        """Print verbose packet summary to console."""
        parts = [
            f"[MeshCore] {packet.port_name}",
            f"{packet.from_name} ({packet.from_id})",
            "→",
            f"{packet.to_name}",
        ]
        if packet.message:
            parts.append(f": {packet.message}")
        if packet.snr is not None:
            parts.append(f" [SNR: {packet.snr}dB]")
        if packet.rssi is not None:
            parts.append(f" [RSSI: {packet.rssi}dBm]")
        if packet.latitude and packet.longitude:
            parts.append(f" [Pos: {packet.latitude:.4f},{packet.longitude:.4f}]")
        if packet.voltage:
            parts.append(f" [Batt: {packet.voltage:.2f}V]")
        print(" ".join(parts))
