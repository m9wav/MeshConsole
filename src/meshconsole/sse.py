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

from meshconsole.path_solver import path_hash_size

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


def build_trail(packet_dict: dict, db_handler, decode_route) -> list[dict]:
    """Compact trail descriptor for the live map's trail-on-arrival animation.

    A list of ``{name, lat, lon}`` from sender to last hop, with coordinates
    where known.  Empty when there is no spatial information — the client
    simply draws nothing.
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
    hops: list[dict] = []
    if path_hex and len(path_hex) >= 2 * hash_size:
        try:
            hops = decode_route(path_hex, hash_size) or []
        except Exception:
            hops = []

    sender_prefix = _mc_pubkey_prefix(packet_dict.get('from_id') or '')
    hop_names = [h.get('name') for h in hops if h.get('name')]
    if not sender_prefix and not hop_names:
        return [{'name': h.get('hash'), 'lat': None, 'lon': None} for h in hops]

    # One pass over nodes_live instead of one query per hop.
    coords_by_name: dict[str, tuple] = {}
    sender = None
    try:
        for row in db_handler.fetch_nodes_live(backend='meshcore'):
            if not row.get('has_gps'):
                continue
            name = row.get('name') or ''
            if name and name not in coords_by_name:
                coords_by_name[name] = (row.get('lat'), row.get('lon'))
            if sender_prefix and sender is None and (row.get('full_key') or '').startswith(sender_prefix):
                sender = {'name': name or sender_prefix[:12], 'lat': row.get('lat'), 'lon': row.get('lon')}
    except Exception as e:
        logger.debug(f"trail lookup failed: {e}")

    trail: list[dict] = []
    if sender:
        trail.append(sender)
    for hop in hops:
        name = hop.get('name')
        lat, lon = coords_by_name.get(name, (None, None)) if name else (None, None)
        trail.append({'name': name or hop.get('hash'), 'lat': lat, 'lon': lon})
    return trail
