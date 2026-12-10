"""Which repeaters a MeshCore packet passed through.

A packet's path names each repeater it went through by the start of that
repeater's key: one byte on older firmware, two or three on newer.  One byte
is shared by dozens of known nodes, so on its own it names nobody.  Two or
three bytes usually name one node, and every such path shows which repeaters
hear each other.

Those links are what identify the hops of a one-byte path.  A hop is given a
name only when a link seen on a fully named path joins that repeater to the
hop next to it (or to this station, for the last hop).  Measured against paths
whose repeaters are known, a hop joined on both sides was right every time
and one joined on one side 19 times in 20, where the nearest node sharing the
byte was right about one time in three.  So a hop with no link to go by is
left unnamed rather than guessed.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from datetime import datetime

logger = logging.getLogger(__name__)

MAX_PATH_BYTES = 64                 # the longest path a packet can carry
STATION = '@station'                # the far end of a link to the radio that heard the packet

# Leg costs.  Only their order matters: a known link beats any guess, and
# among guesses a short hop beats a long one.
_LINK = 1.0
_GUESS = 20.0
_EASY_KM = 60.0                     # a hop this long is unremarkable
_BLIND = 200.0                      # no positions to judge by


def path_hash_size(raw) -> int:
    """Bytes that name each hop in a MeshCore packet's path.

    The radio's receive log gives the size itself; a message delivered by the
    companion radio gives a mode instead: 0, 1 and 2 for one, two and three
    bytes."""
    if not isinstance(raw, dict):
        return 1
    for key, offset in (('path_hash_size', 0), ('path_hash_mode', 1)):
        try:
            value = int(raw.get(key))
        except (TypeError, ValueError):
            continue
        if 1 <= value + offset <= 3:
            return value + offset
    return 1


def split_path(path_hex, size: int = 1) -> list[str]:
    """The hop hashes of a path, in the order the packet travelled."""
    if not isinstance(path_hex, str):
        return []
    step = max(1, min(3, int(size or 1))) * 2
    text = path_hex.strip().lower()
    if len(text) % step or len(text) > MAX_PATH_BYTES * 2:
        return []
    try:
        bytes.fromhex(text)
    except ValueError:
        return []
    return [text[i:i + step] for i in range(0, len(text), step)]


def _km(a, b) -> float:
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(min(1.0, h)))


def _guess_cost(a, b, span: int = 1) -> float:
    """Cost of a leg no known link vouches for, over ``span`` hops."""
    if a is None or b is None:
        return _BLIND * span
    d = _km(a, b) / span
    return span * (_GUESS + d + 6.0 * max(0.0, d - _EASY_KM))


class LinkBook:
    """Pairs of nodes seen next to each other on fully named paths.

    Kept in memory and written to ``path_links`` in batches, so what has
    been learned survives a restart."""

    _FLUSH_AT = 200

    def __init__(self, db_handler=None):
        self._db = db_handler
        self._lock = threading.Lock()
        self._links: dict[tuple[str, str], int] = {}
        self._members: set[str] = set()
        self._pending: dict[tuple[str, str], int] = {}
        self.generation = 0
        loader = getattr(db_handler, 'load_path_links', None)
        if loader:
            try:
                for a, b, count in loader():
                    self._links[(a, b)] = count
                    self._members.update((a, b))
            except Exception as e:
                logger.warning(f"Path links could not be loaded: {e}")
        self._members.discard(STATION)

    def __len__(self) -> int:
        return len(self._links)

    @staticmethod
    def _pair(a: str, b: str) -> tuple[str, str]:
        return (a, b) if a <= b else (b, a)

    def learn(self, keys: list) -> int:
        """Take in one path: node keys in travel order, ``None`` where a hop
        could not be named.  The last hop was heard by this station itself.
        Returns the number of links it showed."""
        pairs = [self._pair(a, b) for a, b in zip(keys, keys[1:]) if a and b and a != b]
        if keys and keys[-1]:
            pairs.append(self._pair(keys[-1], STATION))
        if not pairs:
            return 0
        batch = None
        with self._lock:
            for pair in pairs:
                if pair not in self._links:
                    self.generation += 1
                self._links[pair] = self._links.get(pair, 0) + 1
                self._pending[pair] = self._pending.get(pair, 0) + 1
                self._members.update(pair)
            self._members.discard(STATION)
            if len(self._pending) >= self._FLUSH_AT:
                batch, self._pending = self._pending, {}
        if batch:
            self._write(batch)
        return len(pairs)

    def flush(self) -> None:
        with self._lock:
            batch, self._pending = self._pending, {}
        if batch:
            self._write(batch)

    def _write(self, batch: dict) -> None:
        writer = getattr(self._db, 'batch_upsert_path_links', None)
        if not writer:
            return
        now = datetime.now().isoformat()
        try:
            writer([(a, b, count, now) for (a, b), count in batch.items()])
        except Exception as e:
            logger.error(f"Path links could not be saved: {e}")

    def linked(self, a: str, b: str) -> bool:
        return self._pair(a, b) in self._links

    def direct(self, key: str) -> bool:
        """Whether this station has itself heard the node as a path's last hop."""
        return self._pair(key, STATION) in self._links

    def knows(self, key: str) -> bool:
        return key in self._members


class PathSolver:
    """Names the hops of a path from the links in a :class:`LinkBook`.

    ``nodes`` is a callable returning the known MeshCore nodes as dicts with
    ``full_key``, ``name``, ``lat``, ``lon`` and ``has_gps``; it is read
    again every few minutes."""

    NODES_TTL = 300

    def __init__(self, db_handler=None, nodes=None):
        self._db = db_handler
        self._nodes = nodes or (lambda: db_handler.fetch_nodes_live(backend='meshcore'))
        self.book = LinkBook(db_handler)
        self._lock = threading.Lock()
        self._built = 0.0
        self._by_key: dict[str, dict] = {}
        self._by_prefix: dict[str, list[dict]] = {}

    # ── known nodes ─────────────────────────────────────────

    def _index(self) -> None:
        now = time.time()
        with self._lock:
            if self._built and now - self._built < self.NODES_TTL:
                return
            by_key, by_prefix = {}, {}
            try:
                rows = self._nodes() or []
            except Exception as e:
                logger.debug(f"Known nodes could not be read: {e}")
                rows = []
            for row in rows:
                full = str(row.get('full_key') or '').lower()
                if len(full) < 12:
                    continue
                key = full[:12]
                lat, lon = row.get('lat'), row.get('lon')
                placed = (bool(row.get('has_gps')) and isinstance(lat, (int, float))
                          and isinstance(lon, (int, float)) and (lat or lon))
                node = {'key': key, 'name': row.get('name') or '',
                        'pos': (float(lat), float(lon)) if placed else None}
                if key in by_key:
                    continue
                by_key[key] = node
                for width in (2, 4, 6):
                    by_prefix.setdefault(key[:width], []).append(node)
            self._by_key, self._by_prefix, self._built = by_key, by_prefix, now

    def refresh(self) -> None:
        """Read the known nodes again on the next use."""
        self._built = 0.0

    def position(self, key: str):
        """``(lat, lon)`` of a node by the first twelve characters of its key."""
        self._index()
        node = self._by_key.get(str(key or '').lower()[:12])
        return node['pos'] if node else None

    # ── learning ────────────────────────────────────────────

    def learn(self, path_hex, size: int) -> int:
        """Learn the links a path shows.  Only a path that names its hops by
        two or three bytes can teach anything, and only where a hop matches
        exactly one known node."""
        if int(size or 1) < 2:
            return 0
        hashes = split_path(path_hex, size)
        if not hashes:
            return 0
        self._index()
        keys = []
        for h in hashes:
            found = self._by_prefix.get(h, ())
            keys.append(found[0]['key'] if len(found) == 1 else None)
        return self.book.learn(keys)

    # ── solving ─────────────────────────────────────────────

    def solve(self, path_hex, size: int = 1, station=None) -> list[dict]:
        """One dict per hop, in travel order.

        ``how`` is ``'certain'`` (the packet names the repeater outright),
        ``'linked'`` (a known link joins it to the hop beside it) or
        ``'unknown'``.  A named hop has ``name`` and ``node_id``, and ``lat``
        and ``lon`` when the node has given a position.  Every hop has
        ``hash`` and ``candidates``, the number of known nodes that share it.
        ``station`` is this station's ``(lat, lon)``, used only to choose
        between guesses."""
        hashes = split_path(path_hex, size)
        if not hashes:
            return []
        self._index()
        book = self.book

        layers, sharing = [], []
        for h in hashes:
            found = self._by_prefix.get(h, [])
            sharing.append(found)
            if len(h) > 2 and len(found) == 1:
                layers.append(found)                      # named outright
            else:
                layers.append([n for n in found if book.knows(n['key'])])

        # Cheapest chain of candidates, worked back from the station.
        ahead, ahead_cost, span = [None], [0.0], 1        # None stands for the station
        steps = []
        for i in range(len(layers) - 1, -1, -1):
            layer = layers[i]
            if not layer:
                span += 1
                continue
            costs, chosen = [], []
            for cand in layer:
                best, best_j = None, 0
                for j, nxt in enumerate(ahead):
                    if nxt is None:
                        if span == 1 and book.direct(cand['key']):
                            leg = _LINK
                        else:
                            leg = _guess_cost(cand['pos'], station, span)
                    elif span == 1 and book.linked(cand['key'], nxt['key']):
                        leg = _LINK
                    else:
                        leg = _guess_cost(cand['pos'], nxt['pos'], span)
                    total = ahead_cost[j] + leg
                    if best is None or total < best:
                        best, best_j = total, j
                costs.append(best)
                chosen.append(best_j)
            steps.append((i, layer, chosen))
            ahead, ahead_cost, span = layer, costs, 1

        picked = [None] * len(layers)
        if steps:
            j = min(range(len(ahead_cost)), key=ahead_cost.__getitem__)
            for i, layer, chosen in reversed(steps):
                picked[i] = layer[j]
                j = chosen[j]

        hops = []
        last = len(hashes) - 1
        for i, h in enumerate(hashes):
            node = picked[i]
            how = 'unknown'
            if node is not None:
                if len(h) > 2 and len(sharing[i]) == 1:
                    how = 'certain'
                else:
                    before = picked[i - 1] if i else None
                    after = picked[i + 1] if i < last else None
                    if ((before and book.linked(before['key'], node['key']))
                            or (after and book.linked(node['key'], after['key']))
                            or (i == last and book.direct(node['key']))):
                        how = 'linked'
            hop = {'hash': h, 'how': how, 'candidates': len(sharing[i]),
                   'name': None, 'node_id': None, 'lat': None, 'lon': None}
            if how == 'unknown':
                # Offer the repeaters it could be, never the first as an answer.
                hop['candidate_names'] = [n['name'] for n in layers[i] if n['name']][:8]
            else:
                hop['name'] = node['name'] or node['key']
                hop['node_id'] = f"mc:{node['key']}"
                hop['candidate_names'] = [hop['name']]
                if node['pos']:
                    hop['lat'], hop['lon'] = node['pos']
            hops.append(hop)
        return hops
