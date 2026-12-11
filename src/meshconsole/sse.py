"""
MeshConsole SSE Broker
----------------------
Fan-out of live events to Server-Sent-Events subscribers, plus the compact
"trail" descriptor the live map animates when a packet arrives.

Author: M9WAV
License: MIT
"""

import logging
import queue
import threading

from meshconsole.path_solver import is_travelled, path_hash_size
from meshconsole.placement import place

logger = logging.getLogger(__name__)


class SSEBroker:
    """Bounded publish/subscribe hub.

    * At most ``max_subscribers`` queues exist at once; ``subscribe()``
      returns ``None`` beyond that so the web layer can answer 503 instead of
      tying up yet another server thread.
    * A slow client never blocks the publisher and is never silently cut
      off: when its queue is full the oldest event is dropped to make room.
    """

    def __init__(self, max_subscribers: int = 64, queue_size: int = 50):
        self.max_subscribers = max_subscribers
        self.queue_size = queue_size
        self._subscribers: list[queue.Queue] = []
        self._lock = threading.Lock()
        self.dropped = 0

    @property
    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subscribers)

    def subscribe(self) -> 'queue.Queue | None':
        with self._lock:
            if len(self._subscribers) >= self.max_subscribers:
                return None
            q: queue.Queue = queue.Queue(maxsize=self.queue_size)
            self._subscribers.append(q)
            return q

    def unsubscribe(self, q) -> None:
        if q is None:
            return
        with self._lock:
            try:
                self._subscribers.remove(q)
            except ValueError:
                pass

    def publish(self, event: dict) -> None:
        with self._lock:
            for q in self._subscribers:
                try:
                    q.put_nowait(event)
                except queue.Full:
                    try:
                        q.get_nowait()          # drop the oldest
                        self.dropped += 1
                    except queue.Empty:
                        pass
                    try:
                        q.put_nowait(event)
                    except queue.Full:
                        pass


def _mc_pubkey_prefix(node_id: str) -> str:
    """Return the hex pubkey prefix of an ``mc:<hex>`` id, or '' otherwise.

    Channel senders are stored under their display name ("Dad"), which is
    not a key and must never be used in a key-prefix lookup.
    """
    if not isinstance(node_id, str) or not node_id.startswith('mc:'):
        return ''
    prefix = node_id[3:].lower()
    if len(prefix) < 8 or any(c not in '0123456789abcdef' for c in prefix):
        return ''
    return prefix


def build_trail(packet_dict: dict, solver) -> list[dict]:
    """Compact trail descriptor for the live map's trail-on-arrival animation.

    A list of ``{name, lat, lon}`` from sender to last hop.  A hop has a
    position only where the path solver names the repeater and the position
    is one radio could have reached (see :mod:`meshconsole.placement`); the
    client draws through the points that have one.  Empty when there is
    nothing to place.
    """
    backend = packet_dict.get('backend')
    if hasattr(backend, 'value'):
        backend = backend.value
    if backend != 'meshcore':
        return []
    raw = packet_dict.get('raw_packet') or {}
    if not isinstance(raw, dict):
        return []

    path_hex = raw.get('path', '') or ''
    hash_size = path_hash_size(raw)
    if not isinstance(path_hex, str) or len(path_hex) < 2 * hash_size:
        path_hex = ''
    sender_key = _mc_pubkey_prefix(packet_dict.get('from_id') or '')[:12]
    if len(sender_key) < 12:
        sender_key = ''
    if not path_hex and not sender_key:
        return []

    hops, sender = place(solver, path_hex, hash_size, sender_key, travelled=is_travelled(raw))
    trail: list[dict] = []
    if sender:
        node = solver.node(sender_key) or {}
        trail.append({'name': node.get('name') or sender_key, 'lat': sender[0], 'lon': sender[1]})
    for hop in hops:
        trail.append({'name': hop['name'] or hop['hash'], 'lat': hop['lat'], 'lon': hop['lon']})
    return trail
