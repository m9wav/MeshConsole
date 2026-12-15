"""
MeshConsole Feeder Radio
------------------------
A MeshCore radio that is plugged into another computer.  That computer runs
``meshconsole feeder``, which posts every frame its radio hears to this
station (``POST /api/feeder``, see meshconsole.web) with a key that belongs to
the one radio.  Here the frames are read exactly as a local radio's are: the
same parser, the same handling, the same packets out.

A feeder only listens.  Nothing can be sent through it, so it is never offered
or chosen for a message, an advert, a traceroute or a question to a repeater.

What a post may hold is kept small on purpose: the frame as it came off the
air, how well it was heard, and how long ago.  Names, positions and everything
else shown for a packet are worked out here from the frame's own bytes, never
taken from the feeder's word.

Author: M9WAV
License: MIT
"""

import asyncio
import hashlib
import hmac
import logging
import threading
import time
from collections import OrderedDict
from datetime import datetime, timedelta
from typing import Callable, Optional

from meshconsole.backend.base import MeshBackend
from meshconsole.errors import MeshtasticToolError
from meshconsole.models import BackendType, UnifiedNode, UnifiedPacket

logger = logging.getLogger(__name__)

#: The shortest key a feeder may be given.
MIN_KEY_LENGTH = 32
#: A LoRa frame is at most this long, and a MeshCore one is never shorter
#: than its header and path-length bytes.
MAX_FRAME_BYTES = 255
MIN_FRAME_BYTES = 2
#: Frames in one post.  With the web layer's 64 KiB limit on a request this
#: is what fits with room to spare.
MAX_FRAMES_PER_POST = 64
#: A frame heard longer ago than this is refused: the feeder was cut off for
#: too long, and a packet filed minutes late is out of place everywhere.
MAX_AGE_SECONDS = 120.0
#: How long after its last post a feeder still counts as connected.  The
#: feeder posts at least once a minute, heard anything or not.
ONLINE_FOR_SECONDS = 180.0
#: A post may carry a name for its batch of frames.  One whose answer never
#: reached the feeder is posted again under the same name, and is then
#: answered as before without its frames being filed twice.  This many names
#: are remembered for each feeder.
BATCHES_REMEMBERED = 64
MAX_BATCH_NAME = 64

# The companion protocol's code for "a frame was heard", which the radio
# library's parser is given so that a posted frame is read by the same code as
# one from a radio on a cable: code, SNR in quarter dB, RSSI, then the frame.
_LOG_RX_DATA = 0x88

_HEX = frozenset('0123456789abcdefABCDEF')


class FrameRefused(ValueError):
    """One posted frame is not something a radio could have heard."""


class FeederNotRunning(MeshtasticToolError):
    """A post came for a feeder the station has not started yet."""


def key_digest(key: str) -> bytes:
    return hashlib.sha256(key.encode('utf-8')).digest()


def key_problem(key) -> Optional[str]:
    """What is wrong with ``key`` as a feeder's key, or None when it will do.

    A key travels in a request header, so it is one run of visible ASCII: no
    spaces, no line breaks, nothing a header cannot carry.
    """
    if not isinstance(key, str) or len(key) < MIN_KEY_LENGTH:
        return f"a feeder's key is at least {MIN_KEY_LENGTH} characters"
    if any(not '!' <= c <= '~' for c in key):
        return "a feeder's key is one run of letters, digits and punctuation, with no spaces or line breaks"
    return None


def check_frame(frame) -> tuple[bytes, Optional[float], Optional[int], float]:
    """``(raw, snr, rssi, age)`` of one posted frame, or :class:`FrameRefused`.

    ``raw`` is the frame in hex; ``snr`` (dB) and ``rssi`` (dBm) are optional,
    for a receiver that does not measure one of them; ``age`` is how many
    seconds ago the frame was heard, by the feeder's own count, so that its
    clock need not agree with ours.
    """
    if not isinstance(frame, dict):
        raise FrameRefused('not an object')
    raw = frame.get('raw')
    if not isinstance(raw, str) or len(raw) % 2 or not raw or any(c not in _HEX for c in raw):
        raise FrameRefused('raw is not hex')
    if not MIN_FRAME_BYTES <= len(raw) // 2 <= MAX_FRAME_BYTES:
        raise FrameRefused('raw is not the length of a frame')

    def number(name, low, high):
        value = frame.get(name)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value != value:
            raise FrameRefused(f'{name} is not a number')
        if not low <= value <= high:
            raise FrameRefused(f'{name} is out of range')
        return value

    snr = number('snr', -32.0, 31.75)
    rssi = number('rssi', -128, 0)
    age = number('age', 0.0, MAX_AGE_SECONDS)
    return (bytes.fromhex(raw), None if snr is None else float(snr),
            None if rssi is None else int(round(rssi)), float(age or 0.0))


class _Capture:
    """Stands where the radio library's event dispatcher would: keeps the one
    event the parser makes of a frame."""

    def __init__(self):
        self.event = None

    async def dispatch(self, event) -> None:
        self.event = event


class FeederBackend(MeshBackend):
    """One feeder: a MeshCore radio heard through another computer."""

    can_transmit = False
    is_feeder = True

    def __init__(self, key: str, device_id: str, verbose: bool = False,
                 clock: Callable[[], float] = time.monotonic):
        super().__init__()
        problem = key_problem(key)
        if problem:
            raise ValueError(problem)
        if not device_id:
            raise ValueError("a feeder needs a device id")
        # Raises ImportError when the MeshCore library is not installed.
        from meshconsole.backend.meshcore import MeshCoreBackend
        self._device_id = device_id
        self._key_digest = key_digest(key)
        self._clock = clock
        # Never connected to anything: it is here for what it does with a
        # frame once one has been heard (contacts, names, the packet made).
        self._rx = MeshCoreBackend(connection_type='tcp', address='', verbose=verbose,
                                   device_id=device_id)
        self._rx._packet_callback = self._forward
        self._packet_callback: Callable[[UnifiedPacket], None] | None = None
        self._connection_callback: Callable[[], None] | None = None
        self._disconnection_callback: Callable[[], None] | None = None
        self._lock = threading.Lock()           # one post at a time
        self._capture = _Capture()
        self._reader = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._started = False
        self._last_post: float | None = None    # by self._clock
        self._last_post_at: datetime | None = None
        self._batches: OrderedDict = OrderedDict()   # batch name -> what was answered
        self.posts = 0
        self.frames_accepted = 0
        self.frames_refused = 0
        # What the rest of MeshConsole reads from a MeshCore radio.
        self._device_name = ''
        self._local_pub_key = None
        self._connect_time = 0.0

    # ── The key ───────────────────────────────────────────────────

    def key_matches(self, presented: str) -> bool:
        """Is ``presented`` this feeder's key?  Takes the same time either way."""
        if not isinstance(presented, str):
            return False
        return hmac.compare_digest(key_digest(presented), self._key_digest)

    def same_key_as(self, other: 'FeederBackend') -> bool:
        return hmac.compare_digest(self._key_digest, other._key_digest)

    # ── MeshBackend ───────────────────────────────────────────────

    @property
    def backend_type(self) -> BackendType:
        return BackendType.MESHCORE

    @property
    def is_connected(self) -> bool:
        """True while the feeder is posting: there is no link to hold open."""
        last = self._last_post
        return bool(self._started and last is not None
                    and self._clock() - last < ONLINE_FOR_SECONDS)

    def health_check(self) -> bool:
        # Nothing here can be reconnected; a feeder that has gone quiet comes
        # back by posting again.
        return True

    @property
    def local_node_id(self) -> Optional[str]:
        return None

    def describe(self) -> str:
        return self.label or self.device_id

    def connect(self) -> None:
        self._started = True
        self._connect_time = time.time()

    def disconnect(self) -> None:
        self._started = False
        with self._lock:
            loop, self._loop, self._reader = self._loop, None, None
        if loop is not None:
            try:
                loop.close()
            except Exception:
                pass

    def reconnect(self) -> None:
        self._started = True

    def get_nodes(self) -> dict[str, UnifiedNode]:
        return self._rx.get_nodes()

    def resolve_node_name(self, node_id: str) -> str:
        return self._rx.resolve_node_name(node_id)

    def contacts_snapshot(self) -> list[tuple[str, dict]]:
        return self._rx.contacts_snapshot()

    @property
    def _contacts(self) -> dict:
        return self._rx._contacts

    @property
    def _contacts_generation(self) -> int:
        return self._rx._contacts_generation

    def send_message(self, destination: str, message: str) -> None:
        raise MeshtasticToolError(f"{self.describe()} is a feeder: it only listens")

    def send_traceroute(self, destination: str, hop_limit: int = 10) -> None:
        raise MeshtasticToolError(f"{self.describe()} is a feeder: it only listens")

    def on_packet_received(self, callback: Callable[[UnifiedPacket], None]) -> None:
        self._packet_callback = callback

    def on_connection_established(self, callback: Callable[[], None]) -> None:
        self._connection_callback = callback

    def on_connection_lost(self, callback: Callable[[], None]) -> None:
        self._disconnection_callback = callback

    def _forward(self, packet: UnifiedPacket) -> None:
        callback = self._packet_callback
        if callback:
            callback(packet)

    # ── Posts ─────────────────────────────────────────────────────

    def status(self) -> dict:
        """For the health report: when it last posted and what came of it."""
        last = self._last_post
        return {
            'posts': self.posts,
            'frames': self.frames_accepted,
            'refused': self.frames_refused,
            'last_post': self._last_post_at.isoformat(timespec='seconds') if self._last_post_at else None,
            'seconds_since_post': None if last is None else int(self._clock() - last),
        }

    def ingest(self, frames, now: datetime | None = None, batch: str | None = None) -> dict:
        """Take the frames of one post (none is a heartbeat).

        Returns ``{'accepted': n, 'refused': m}``.  A frame that is malformed,
        too old or not a MeshCore frame is refused on its own; the rest of the
        post is still taken.  ``batch``: the post's name for its frames; a
        name already taken is answered as it was the first time (with
        ``'again': True``) and nothing is filed twice.
        """
        now = now or datetime.now()
        accepted = refused = 0
        with self._lock:
            if not self._started:
                raise FeederNotRunning("this feeder is not running")
            self._last_post = self._clock()
            self._last_post_at = now
            self.posts += 1
            if batch and batch in self._batches:
                return dict(self._batches[batch], again=True)
            for frame in frames:
                try:
                    raw, snr, rssi, age = check_frame(frame)
                    payload = self._parse(raw, snr, rssi)
                except FrameRefused as e:
                    refused += 1
                    logger.debug(f"Feeder {self.device_id}: frame refused: {e}")
                    continue
                heard = now - timedelta(seconds=age)
                payload['recv_time'] = int(heard.timestamp())
                try:
                    self._rx._handle_rx_log(payload, heard=heard)
                except Exception as e:
                    refused += 1
                    logger.warning(f"Feeder {self.device_id}: frame could not be handled: {e}")
                    continue
                accepted += 1
            self.frames_accepted += accepted
            self.frames_refused += refused
            if batch:
                self._batches[batch] = {'accepted': accepted, 'refused': refused}
                while len(self._batches) > BATCHES_REMEMBERED:
                    self._batches.popitem(last=False)
        return {'accepted': accepted, 'refused': refused}

    def _parse(self, raw: bytes, snr: Optional[float], rssi: Optional[int]) -> dict:
        """What the radio library makes of one frame: the same dict a radio on
        a cable gives for it.  Call with the lock held."""
        if self._reader is None:
            from meshcore.reader import MessageReader
            self._reader = MessageReader(self._capture)
            self._loop = asyncio.new_event_loop()
        snr_q = max(-128, min(127, int(round((snr or 0.0) * 4))))
        data = bytearray([_LOG_RX_DATA, snr_q & 0xFF, (rssi or 0) & 0xFF]) + raw
        self._capture.event = None
        try:
            self._loop.run_until_complete(self._reader.handle_rx(data))
        except Exception as e:
            raise FrameRefused(f'not read as a MeshCore frame: {e}') from None
        event = self._capture.event
        payload = getattr(event, 'payload', None)
        if (not isinstance(payload, dict) or not payload.get('payload_typename')
                or payload.get('path_len') is None):
            raise FrameRefused('not read as a MeshCore frame')
        payload = dict(payload)
        # The receiver did not measure it: say so, not zero.
        if snr is None:
            payload['snr'] = None
        if rssi is None:
            payload['rssi'] = None
        return payload
