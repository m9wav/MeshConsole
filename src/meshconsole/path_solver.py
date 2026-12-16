"""Which repeaters a MeshCore packet passed through.

A packet's path names each repeater it went through by the start of that
repeater's key: one byte on older firmware, two or three on newer.  One byte
is shared by dozens of known nodes, so on its own it names nobody.  Two or
three bytes usually name one node, and every such path shows one repeater
handing a packet to the next.

Those sightings are counted, and the counts are what identify the hops of a
one-byte path.  For each hop the question is how likely each known repeater
with that byte is, given who is known to hand packets to whom on the way to
this station, against the chance that it is a repeater never seen on a named
path at all.  A hop is given a name only when one repeater comes out at
:data:`SURE` or better; otherwise it is left unnamed, not guessed.

How well that works is measured, not assumed: ``python -m
meshconsole.path_benchmark`` cuts a station's own fully named paths down to
one byte and scores the names against the truth, with the newest paths held
back, and again with a share of the repeaters hidden from everything that is
learned.  On two stations' traffic in December 2026 it named about seven
hops in ten and was right for 99 in 100 of those; with a third of the
repeaters hidden it named four in ten and was right for 98 in 100.  The rule
before it, which named a hop wherever any link joined it to its neighbour,
was right for 90 to 95 in 100 and for as few as 77 with repeaters hidden.

Who is still there
------------------
A station that has run for a year knows thousands of nodes that have gone.
A solver given ``keep_days`` offers as a one-byte hop only the nodes that are
*current*: heard announcing themselves within that many days, or seen passing
packets on within them.  The second matters as much as the first.  On one
station one hop in seven of a week's traffic went through a repeater whose
own announcements had not been heard for a month, and leaving those out named
78 hops in 100 where 91 had been named; counting them, as many hops were
named as from every node ever heard, and no more names were wrong.

A repeater is seen passing a packet on when a path names it by two or three
bytes that no other known node shares.  Three bytes are taken at their word.
Two are not: a repeater this station has never heard announce itself shares
its two bytes with some known node one time in ten, and the same station saw
1,500 such hashes in a month.  So two bytes count only once the node has been
seen on two different days in the period, which four in five of those chance
matches are not.
"""

from __future__ import annotations

import logging
import math
import sys
import threading
import time
from collections import OrderedDict
from datetime import datetime

from meshconsole.placement import usable

logger = logging.getLogger(__name__)

MAX_PATH_BYTES = 64                 # the longest path a packet can carry
STATION = '@station'                # the far end of a step to the radio that heard the packet
RELAYS_READ = '@read'               # in the relay sightings: stored traffic has been gone through

SURE = 0.9                          # how likely a repeater has to be before a hop is given its name
UNSEEN = 0.2                        # share of hops made by repeaters never seen on a named path
NEW_MIN, NEW_MAX = 0.03, 0.5        # chance that the repeater before a known one is new beside it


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


def is_travelled(raw) -> bool:
    """Whether a packet's path is where it has been.

    A flooded packet collects the repeaters it passes.  A directly routed one
    carries the repeaters still ahead of it, so its last hop is not one this
    station heard."""
    kind = str((raw or {}).get('route_typename') or '').upper() if isinstance(raw, dict) else ''
    return not kind.endswith('DIRECT')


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


class LinkBook:
    """How often one repeater has been seen handing a packet to the next.

    Counted from fully named paths only.  A step runs from the repeater
    further from this station (``up``) to the one nearer (``down``), which
    is :data:`STATION` for the repeater this station heard.  Kept in memory
    and written to ``path_steps`` in batches, so it survives a restart."""

    _FLUSH_AT = 200

    def __init__(self, db_handler=None):
        self._db = db_handler
        self._lock = threading.Lock()
        self._steps: dict[tuple[str, str], int] = {}     # (up, down) -> times seen
        self._pairs: dict[tuple[str, str], int] = {}     # the same, whichever way round
        self._into: dict[str, int] = {}                  # down -> packets seen handed to it
        self._seen: dict[str, int] = {}                  # node -> times seen in any step
        self._once: dict[str, int] = {}                  # node -> neighbours seen beside it just once
        self._total = 0                                  # every repeater's sightings together
        self._pending: dict[tuple[str, str], int] = {}
        self.generation = 0
        # While set, nothing is written: stored history is being read, and a
        # reading cut short must leave nothing behind, or it would pass for
        # a finished one at the next start.
        self.holding = False
        loader = getattr(db_handler, 'load_path_steps', None)
        if loader:
            try:
                for up, down, count in loader():
                    self._add(up, down, int(count or 0))
            except Exception as e:
                logger.warning(f"Path steps could not be loaded: {e}")

    def __len__(self) -> int:
        """The number of links: pairs of nodes seen next to each other."""
        return len(self._pairs)

    @staticmethod
    def _pair(a: str, b: str) -> tuple[str, str]:
        return (a, b) if a <= b else (b, a)

    def _add(self, up: str, down: str, n: int) -> None:
        """Count ``n`` more sightings of one step.  The caller holds the lock."""
        if n <= 0 or not up or not down or up == down or up == STATION:
            return
        self._steps[(up, down)] = self._steps.get((up, down), 0) + n
        pair = self._pair(up, down)
        before = self._pairs.get(pair, 0)
        self._pairs[pair] = before + n
        if before == 0:
            self.generation += 1
        change = (1 if before == 0 and n == 1 else 0) - (1 if before == 1 else 0)
        if change:
            for key in pair:
                self._once[key] = self._once.get(key, 0) + change
        self._into[down] = self._into.get(down, 0) + n
        self._seen[up] = self._seen.get(up, 0) + n
        self._total += n
        if down != STATION:
            self._seen[down] = self._seen.get(down, 0) + n
            self._total += n

    def learn(self, keys: list) -> int:
        """Take in one path: node keys in travel order, ``None`` where a hop
        could not be named.  The last hop was heard by this station itself.
        Returns the number of steps it showed."""
        steps = [(a, b) for a, b in zip(keys, keys[1:]) if a and b and a != b]
        if keys and keys[-1]:
            steps.append((keys[-1], STATION))
        if not steps:
            return 0
        batch = None
        with self._lock:
            for up, down in steps:
                self._add(up, down, 1)
                self._pending[(up, down)] = self._pending.get((up, down), 0) + 1
            if len(self._pending) >= self._FLUSH_AT and not self.holding:
                batch, self._pending = self._pending, {}
        if batch:
            self._write(batch)
        return len(steps)

    def flush(self) -> None:
        """Write what has been learned since the last write, unless held."""
        if self.holding:
            return
        with self._lock:
            batch, self._pending = self._pending, {}
        if batch:
            self._write(batch)

    def _write(self, batch: dict) -> None:
        writer = getattr(self._db, 'batch_upsert_path_steps', None)
        if not writer:
            return
        now = datetime.now().isoformat()
        try:
            writer([(up, down, count, now) for (up, down), count in batch.items()])
        except Exception as e:
            logger.error(f"Path steps could not be saved: {e}")

    # ── what has been seen ──────────────────────────────────

    def linked(self, a: str, b: str) -> bool:
        """Whether the two have been seen next to each other, either way round."""
        return self._pair(a, b) in self._pairs

    def direct(self, key: str) -> bool:
        """Whether this station has itself heard the node as a path's last hop."""
        return (key, STATION) in self._steps

    def knows(self, key: str) -> bool:
        return key != STATION and key in self._seen

    def count(self, up: str, down: str) -> int:
        """Times ``up`` was seen handing a packet to ``down``."""
        return self._steps.get((up, down), 0)

    def into(self, down: str) -> int:
        """Packets seen handed to ``down`` by anybody."""
        return self._into.get(down, 0)

    def share(self, key: str) -> float:
        """The node's share of every sighting of a repeater: how busy it is."""
        return (self._seen.get(key, 0) + 0.5) / (self._total + 1.0)

    def novel(self, key: str) -> float:
        """Chance that the repeater before ``key`` is one not yet seen beside
        it: high for a node seen a few times, low for a well known one."""
        seen = self._into.get(STATION, 0) if key == STATION else self._seen.get(key, 0)
        return min(NEW_MAX, max(NEW_MIN, (self._once.get(key, 0) + 1.0) / (seen + 2.0)))

    def steps(self) -> list[tuple[str, str, int]]:
        """Every step as ``(up, down, times seen)``."""
        with self._lock:
            return [(up, down, n) for (up, down), n in self._steps.items()]


class PathSolver:
    """Names the hops of a path from the steps counted in a :class:`LinkBook`.

    ``nodes`` is a callable returning the known MeshCore nodes as dicts with
    ``full_key``, ``name``, ``lat``, ``lon``, ``has_gps`` and ``last_seen``
    (when the node was last heard announcing itself); it is read again every
    few minutes.  ``keep_days``: a node neither heard nor seen relaying for
    that long is not offered as a hop (see :meth:`is_current`); 0 offers
    every known node."""

    NODES_TTL = 300
    REMEMBER = 30000            # answers kept by named_keys()
    REMEMBER_SECONDS = 86400    # and for how long each is used
    RELAYS_FLUSH_AT = 200       # relay sightings written once this many repeaters have newer ones

    def __init__(self, db_handler=None, nodes=None, clock=time.time, keep_days: float = 0):
        self._db = db_handler
        self._nodes = nodes or (lambda: db_handler.fetch_nodes_live(backend='meshcore'))
        self.book = LinkBook(db_handler)
        self._lock = threading.Lock()
        self._built = 0.0
        self._by_key: dict[str, dict] = {}
        self._by_prefix: dict[str, list[dict]] = {}
        self._clock = clock
        self._named: OrderedDict = OrderedDict()                    # (path, size) -> (keys, when asked)
        self._named_lock = threading.Lock()
        self.keep_days = max(0.0, float(keep_days or 0))
        self._floor = ''                                            # heard or seen before this: no longer current
        # key -> [newest sighting, newest on an earlier day than that, newest by three bytes]
        self._relays: dict[str, list] = {}
        self._relays_new: set[str] = set()                          # the ones not written yet
        self._relays_lock = threading.Lock()
        # Days of stored traffic gone through for sightings; None: not yet,
        # and until then every known node is offered, as before there was a
        # period at all.  A solver with nowhere to keep them has nothing to read.
        self.relays_read = None
        loader = getattr(db_handler, 'load_relay_seen', None)
        if loader is None:
            self.relays_read = 0.0
        else:
            try:
                for key, last, before, wide in loader():
                    if key == RELAYS_READ:
                        try:
                            self.relays_read = float(before or 0)
                        except ValueError:
                            self.relays_read = 0.0
                    elif key:
                        self._relays[key] = [last or '', before or '', wide or '']
            except Exception as e:
                logger.warning(f"Relay sightings could not be loaded: {e}")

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
            if not rows and self._by_key:
                # A failed or empty read must not wipe a good index and then cache
                # the gap (and its all-unknown answers) for the full TTL: keep
                # what we have and try again in about 30 s.
                self._built = now - self.NODES_TTL + 30
            else:
                for row in rows:
                    full = str(row.get('full_key') or '').lower()
                    if len(full) < 12:
                        continue
                    key = full[:12]
                    lat, lon = row.get('lat'), row.get('lon')
                    placed = bool(row.get('has_gps')) and usable(lat, lon)
                    node = {'key': key, 'name': row.get('name') or '',
                            'pos': (float(lat), float(lon)) if placed else None,
                            'heard': str(row.get('last_seen') or '')}
                    if key in by_key:
                        continue
                    by_key[key] = node
                    for width in (2, 4, 6):
                        by_prefix.setdefault(key[:width], []).append(node)
                self._by_key, self._by_prefix, self._built = by_key, by_prefix, now
            self._floor = (datetime.fromtimestamp(self._clock() - self.keep_days * 86400).isoformat()
                           if self.keep_days and self.relays_read is not None else '')
        self.flush_relays()

    def refresh(self) -> None:
        """Read the known nodes again on the next use.  Waits for a reading
        in progress, which would otherwise pass for one made after this."""
        with self._lock:
            self._built = 0.0

    @property
    def floor(self) -> str:
        """The time before which a sighting no longer makes a node current,
        as stored timestamps are written; empty when every node is."""
        self._index()
        return self._floor

    def node(self, key: str):
        """``{'key', 'name', 'pos'}`` of a known node by the first twelve
        characters of its key, or ``None``."""
        self._index()
        return self._by_key.get(str(key or '').lower()[:12])

    def position(self, key: str):
        """``(lat, lon)`` of a node by the first twelve characters of its key."""
        node = self.node(key)
        return node['pos'] if node else None

    # ── learning ────────────────────────────────────────────

    def _named_outright(self, path_hex, size: int) -> list:
        """The key at each hop of a path that names its hops by two or three
        bytes, ``None`` where a hash does not match exactly one known node.
        Empty for a path that names nobody."""
        if int(size or 1) < 2:
            return []
        hashes = split_path(path_hex, size)
        if not hashes:
            return []
        self._index()
        keys = []
        for h in hashes:
            found = self._by_prefix.get(h, ())
            keys.append(found[0]['key'] if len(found) == 1 else None)
        return keys

    def learn(self, path_hex, size: int, when: str | None = None) -> int:
        """Learn the steps a path shows.  Only a path that names its hops by
        two or three bytes can teach anything, and only where a hop matches
        exactly one known node.  ``when``, the time the packet was heard,
        also notes each repeater it names as seen passing a packet on then."""
        keys = self._named_outright(path_hex, size)
        if not keys:
            return 0
        if when:
            self._note_relays(keys, str(when), size)
        return self.book.learn(keys)

    # ── who is still there ──────────────────────────────────

    def note_relays(self, path_hex, size: int, when: str) -> int:
        """Note the repeaters a path names as seen passing a packet on at
        ``when``, without counting its steps again: for stored traffic whose
        steps are already known.  Returns how many it named."""
        keys = [k for k in self._named_outright(path_hex, size) if k]
        if keys and when:
            self._note_relays(keys, str(when), size)
        return len(keys)

    def _note_relays(self, keys, when: str, size: int = 2) -> None:
        # A sighting time is capped a little ahead of now: these values are
        # persisted, and a future one would keep a dead repeater "current" until
        # that date (see is_current).  Receive times are never ahead, so this
        # only ever catches a clock that has run fast.
        cap = datetime.fromtimestamp(self._clock() + 300).isoformat()
        if when > cap:
            when = cap
        wide = int(size or 1) >= 3
        day = when[:10]
        batch = None
        with self._relays_lock:
            for key in keys:
                if not key:
                    continue
                seen = self._relays.get(key)
                if seen is None:
                    seen = self._relays[key] = ['', '', '']
                changed = False
                if day > seen[0][:10]:
                    seen[1], seen[0] = seen[0], when
                    changed = True
                elif when > seen[0]:
                    seen[0] = when
                    changed = True
                elif day < seen[0][:10] and when > seen[1]:
                    seen[1] = when
                    changed = True
                if wide and when > seen[2]:
                    seen[2] = when
                    changed = True
                if changed:
                    self._relays_new.add(key)
            if len(self._relays_new) >= self.RELAYS_FLUSH_AT:
                batch = self._take_relays()
        if batch:
            self._write_relays(batch)

    def _take_relays(self) -> list:
        """The rows not written yet.  The caller holds the lock."""
        rows = [(key, *self._relays[key]) for key in self._relays_new]
        self._relays_new = set()
        return rows

    def flush_relays(self, read: float | None = None) -> None:
        """Write the sightings not written yet.  ``read``: so many days of
        stored traffic have now been gone through for them, which is noted
        so that it is not done again, and from now on only current nodes
        are offered as hops."""
        with self._relays_lock:
            batch = self._take_relays()
        if read is not None:
            batch.append((RELAYS_READ, datetime.fromtimestamp(self._clock()).isoformat(), f'{float(read):g}', ''))
        if batch:
            self._write_relays(batch)
        if read is not None:
            self.relays_read = float(read)
            self.forget()

    def forget(self) -> None:
        """Drop what is remembered, so the next question is worked out again."""
        with self._lock:
            self._built = 0.0
        with self._named_lock:
            self._named.clear()

    def _write_relays(self, batch: list) -> None:
        writer = getattr(self._db, 'batch_upsert_relay_seen', None)
        if not writer:
            return
        try:
            writer(batch)
        except Exception as e:
            logger.error(f"Relay sightings could not be saved: {e}")

    @staticmethod
    def _relaying(seen, floor: str):
        """When a node with these sightings was last seen passing packets on,
        or ``None`` if what there is since ``floor`` is too little to go by:
        three bytes once, or two bytes on two different days."""
        if not seen:
            return None
        last, before, wide = seen
        if before and before >= floor and last >= floor:
            return last
        if wide and wide >= floor:
            return last
        return None

    def relayed(self) -> dict:
        """``{key: when}`` for every node seen passing packets on within the
        period (ever, when there is none), by the first twelve characters of
        its key."""
        self._index()
        floor = self._floor
        with self._relays_lock:
            found = {key: self._relaying(seen, floor) for key, seen in self._relays.items()}
        return {key: when for key, when in found.items() if when}

    def relayed_at(self, key: str) -> str | None:
        """When one node was last seen passing packets on within the period, or
        ``None`` -- the single-node form of :meth:`relayed`, looked up by the
        first twelve characters of its key.  Same evidence bar (three bytes
        once, or two on two different days), so a node a panel shows as
        "probably still up -- seen relaying" is exactly one the lists count.
        """
        self._index()
        with self._relays_lock:
            return self._relaying(self._relays.get(str(key or "").lower()[:12]), self._floor)

    def _current(self, node: dict) -> bool:
        floor = self._floor
        return (not floor or node['heard'] >= floor
                or self._relaying(self._relays.get(node['key']), floor) is not None)

    def is_current(self, key: str) -> bool:
        """Whether a node is still part of the mesh as this station sees it:
        heard announcing itself, or seen passing packets on, within
        ``keep_days``.  Every node is, when no period is set.  So is a node
        this solver does not know: one heard for the first time a moment
        ago, or one only the radio's own table holds."""
        self._index()
        if not self._floor:
            return True
        node = self._by_key.get(str(key or '').lower()[:12])
        return node is None or self._current(node)

    # ── solving ─────────────────────────────────────────────

    def _handed(self, up, down, unseen: float) -> float:
        """Chance that ``up`` is the repeater that handed the packet to
        ``down``.  ``None`` stands for a repeater never seen on a named path;
        ``unseen`` is the chance of one with the hash this hop carries."""
        if up is None:
            return unseen
        book = self.book
        if down is None:
            return (1.0 - UNSEEN) * book.share(up)
        new = book.novel(down)
        seen = book.count(up, down)
        if seen:
            return (1.0 - new) * (1.0 - UNSEEN) * seen / book.into(down)
        return new * (1.0 - UNSEEN) * book.share(up)

    def named_keys(self, path_hex, size: int = 1) -> tuple:
        """The key of the repeater at each hop of a path, ``None`` where
        :meth:`solve` does not name one.

        The answer is remembered, because the same path is asked about over
        and over: counted as it arrives, drawn on the map, drawn again each
        time a film of that hour is played, and a path of thirty hops takes
        milliseconds to work out.  A remembered answer is as the links stood
        when it was first asked and is used for a day; who is at a key and
        where is always read fresh (:meth:`node`)."""
        asked = (path_hex, size)
        now = self._clock()
        with self._named_lock:
            hit = self._named.get(asked)
            if hit is not None and now - hit[1] < self.REMEMBER_SECONDS:
                self._named.move_to_end(asked)
                return hit[0]
        keys = tuple(sys.intern(hop['node_id'][3:]) if hop.get('node_id') else None
                     for hop in self.solve(path_hex, size))
        with self._named_lock:
            self._named[asked] = (keys, now)
            self._named.move_to_end(asked)
            while len(self._named) > self.REMEMBER:
                self._named.popitem(last=False)
        return keys

    def passed_on(self, path_hex, size: int = 1) -> list[tuple[str, bool]]:
        """The repeaters a travelled path shows passing the packet on, as
        ``(key, named outright)``: every hop :meth:`solve` gives a name,
        and whether the packet itself named it (two or three bytes that one
        known node alone has) or the name was worked out."""
        keys = self.named_keys(path_hex, size)
        if not any(keys):
            return []
        self._index()
        found = []
        for key, h in zip(keys, split_path(path_hex, size)):
            if key:
                found.append((key, len(h) > 2 and len(self._by_prefix.get(h, ())) == 1))
        return found

    def solve(self, path_hex, size: int = 1, station=None) -> list[dict]:
        """One dict per hop, in travel order.

        ``how`` is ``'certain'`` (the packet names the repeater outright),
        ``'linked'`` (the steps seen on named paths make one repeater at
        least :data:`SURE` likely, and it has been seen beside a repeater the
        next hop could be) or ``'unknown'``.  A named hop has ``name`` and
        ``node_id``, and ``lat`` and ``lon`` when the node has given a
        position.  Every hop has ``hash`` and ``candidates``, the number of
        known nodes that share it.  ``station`` is not used; it is accepted
        for callers written against earlier versions."""
        hashes = split_path(path_hex, size)
        if not hashes:
            return []
        self._index()
        book = self.book
        last = len(hashes) - 1

        # Who each hop could be: the one node a long hash names, or else every
        # known repeater with that hash that has been seen on a named path,
        # and "somebody never seen on one" (None).
        layers, sharing, unseen, outright = [], [], [], []
        current = self._current
        for h in hashes:
            found = self._by_prefix.get(h, [])
            unseen.append(UNSEEN / 256.0 ** (len(h) // 2))
            outright.append(len(h) > 2 and len(found) == 1)
            if outright[-1]:
                # Named outright, and so at work now, whenever it was last heard.
                sharing.append(found)
                layers.append([found[0]['key']])
            else:
                found = [n for n in found if current(n)] if self._floor else found
                sharing.append(found)
                layers.append([n['key'] for n in found if book.knows(n['key'])] + [None])

        # Two passes, each hop weighing its candidates by the hops on one side
        # of it: back from the station, and forward from the far end.
        handed = self._handed
        back = [None] * len(layers)
        back[last] = [handed(u, STATION, unseen[last]) for u in layers[last]]
        for i in range(last - 1, -1, -1):
            nxt, weights = layers[i + 1], back[i + 1]
            row = [sum(handed(u, v, unseen[i]) * w for v, w in zip(nxt, weights)) for u in layers[i]]
            scale = sum(row) or 1.0
            back[i] = [x / scale for x in row]
        fore = [None] * len(layers)
        fore[0] = [1.0] * len(layers[0])
        for i in range(1, len(layers)):
            prev, weights = layers[i - 1], fore[i - 1]
            row = [sum(handed(u, v, unseen[i - 1]) * w for u, w in zip(prev, weights)) for v in layers[i]]
            scale = sum(row) or 1.0
            fore[i] = [x / scale for x in row]

        hops = []
        for i, h in enumerate(hashes):
            odds = [a * b for a, b in zip(fore[i], back[i])]
            scale = sum(odds) or 1.0
            ranked = sorted(((p / scale, key) for p, key in zip(odds, layers[i]) if key), reverse=True)
            how, key = 'unknown', None
            if outright[i]:
                how, key = 'certain', layers[i][0]
            elif ranked and ranked[0][0] >= SURE:
                best = ranked[0][1]
                beside = [k for j in (i - 1, i + 1) if 0 <= j <= last for k in layers[j] if k]
                if any(book.linked(best, k) for k in beside) or (i == last and book.direct(best)):
                    how, key = 'linked', best
            hop = {'hash': h, 'how': how, 'candidates': len(sharing[i]),
                   'name': None, 'node_id': None, 'lat': None, 'lon': None}
            if key is None:
                # Offer the repeaters it could be, likeliest first, never one as the answer.
                names = [self._by_key[k]['name'] for _, k in ranked if self._by_key[k]['name']]
                hop['candidate_names'] = names[:8]
            else:
                node = self._by_key[key]
                hop['name'] = node['name'] or key
                hop['node_id'] = f"mc:{key}"
                hop['candidate_names'] = [hop['name']]
                if node['pos']:
                    hop['lat'], hop['lon'] = node['pos']
            hops.append(hop)
        return hops
