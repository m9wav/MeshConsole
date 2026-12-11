"""How much traffic each link between repeaters is carrying.

Every MeshCore packet heard with a path is read by the path solver.  Where
two neighbouring hops are both named, the packet is counted once on the
trunk between them; a named last hop counts on its trunk to this station.
A hop the solver would not name counts for nothing, so a trunk's figure is a
floor: what is known to have crossed it, never an estimate.

Counts are kept in memory in five-minute buckets for a day, and read again
from stored packets when the program starts.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from datetime import datetime

from meshconsole.path_solver import STATION, is_travelled, path_hash_size

BUCKET = 300          # seconds in one bucket
KEEP = 288            # buckets kept: one day
_RECENT = 4000        # packets remembered, so that one heard again by another route counts once
_SOLVED = 50000       # paths remembered while history is read


class Backbone:
    """Counts packets on each trunk as they are heard.

    ``solver`` is a :class:`~meshconsole.path_solver.PathSolver`."""

    def __init__(self, solver, clock=time.time):
        self._solver = solver
        self._clock = clock
        self._lock = threading.Lock()
        self._trunks: dict[tuple[str, str], dict[int, int]] = {}    # (up, down) -> {bucket: packets}
        self._relays: dict[str, dict[int, int]] = {}                # node -> {bucket: packets passed on}
        self._packets: dict[int, int] = {}                          # bucket -> packets heard with a path
        self._last: dict = {}                                       # trunk or node -> when it last carried one
        self._recent: OrderedDict = OrderedDict()                   # packet -> what it has been counted on
        self._trimmed = 0
        self.ready = False                                          # stored history has been read

    # ── counting ────────────────────────────────────────────

    def _hops(self, path, size, solved):
        key = (path, size)
        if solved is not None and key in solved:
            return solved[key]
        keys = [h['node_id'][3:] if h['how'] != 'unknown' else None
                for h in self._solver.solve(path, size)]
        if solved is not None:
            if len(solved) >= _SOLVED:
                solved.clear()
            solved[key] = keys
        return keys

    def record(self, raw, when=None, seen=None, solved=None) -> list[tuple[str, str]]:
        """Count one heard packet and return the trunks it is newly counted
        on, as ``(up, down)`` in travel order; ``down`` is ``STATION`` for
        the repeater this station heard.

        The same packet often arrives more than once, by different last
        hops.  It is counted once on each trunk, however many copies crossed
        it.  ``when`` (seconds), ``seen`` and ``solved`` are for reading
        stored history."""
        if not isinstance(raw, dict) or not raw.get('path') or not is_travelled(raw):
            return []
        keys = self._hops(raw['path'], path_hash_size(raw), solved)
        if not keys:
            return []
        now = self._clock()
        when = now if when is None else float(when)
        bucket = int(when // BUCKET)
        if bucket <= int(now // BUCKET) - KEEP:
            return []
        steps = [(a, b) for a, b in zip(keys, keys[1:]) if a and b and a != b]
        if keys[-1]:
            steps.append((keys[-1], STATION))
        packet = raw.get('pkt_hash') or raw.get('txt_hash') or None
        fresh = []
        with self._lock:
            seen = self._recent if seen is None else seen
            marks = seen.get(packet) if packet is not None else None
            if marks is None:
                marks = set()
                self._packets[bucket] = self._packets.get(bucket, 0) + 1
                if packet is not None:
                    seen[packet] = marks
                    while len(seen) > _RECENT:
                        seen.popitem(last=False)
            for key in keys:
                if key and key not in marks:
                    marks.add(key)
                    counts = self._relays.setdefault(key, {})
                    counts[bucket] = counts.get(bucket, 0) + 1
                    self._last[key] = max(when, self._last.get(key, 0))
            for step in steps:
                if step not in marks:
                    marks.add(step)
                    counts = self._trunks.setdefault(step, {})
                    counts[bucket] = counts.get(bucket, 0) + 1
                    self._last[step] = max(when, self._last.get(step, 0))
                    fresh.append(step)
            if bucket > self._trimmed:
                self._trim(int(now // BUCKET) - KEEP)
                self._trimmed = bucket
        return fresh

    def _trim(self, floor: int) -> None:
        """Forget buckets at or before ``floor``.  The caller holds the lock."""
        for table in (self._trunks, self._relays):
            for key in list(table):
                counts = table[key]
                for b in [b for b in counts if b <= floor]:
                    del counts[b]
                if not counts:
                    del table[key]
                    self._last.pop(key, None)
        for b in [b for b in self._packets if b <= floor]:
            del self._packets[b]

    def backfill(self, rows) -> int:
        """Count packets already stored.  ``rows`` yields ``(when, raw)``,
        oldest first, ``when`` in seconds.  Returns how many were read."""
        seen, solved, read = OrderedDict(), {}, 0
        try:
            for when, raw in rows:
                read += 1
                self.record(raw, when, seen, solved)
        finally:
            self.ready = True
        return read

    # ── reading ─────────────────────────────────────────────

    def snapshot(self, hours: float = 24, points: int = 24) -> dict:
        """What was carried in the last ``hours``.

        ``trunks`` are busiest first, each ``{a, b, ab, ba, packets, last,
        series}``: ``a`` to ``b`` is the way most of its traffic went, ``ab``
        and ``ba`` the packets each way, and ``b`` is ``STATION`` for a trunk
        that ends at this station.  ``relays`` maps a repeater to ``{packets,
        last}``: the packets it is known to have passed on.  Every ``series``
        has the same number of points, oldest first, ``point_seconds`` each."""
        span = max(1, min(KEEP, int(round(float(hours) * 3600 / BUCKET))))
        per = max(1, -(-span // max(1, int(points))))
        size = -(-span // per)
        first = int(self._clock() // BUCKET) - span + 1

        def series(counts):
            out = [0] * size
            for bucket, n in counts.items():
                if bucket >= first:
                    out[min(size - 1, (bucket - first) // per)] += n
            return out

        def stamp(key):
            when = self._last.get(key)
            return datetime.fromtimestamp(when).isoformat(timespec='seconds') if when else None

        with self._lock:
            pairs: dict[tuple[str, str], dict] = {}
            for (up, down), counts in self._trunks.items():
                n = sum(c for b, c in counts.items() if b >= first)
                if not n:
                    continue
                pair = (up, down) if down == STATION or up <= down else (down, up)
                entry = pairs.setdefault(pair, {'ways': {}, 'counts': {}, 'last': 0})
                entry['ways'][(up, down)] = n
                entry['last'] = max(entry['last'], self._last.get((up, down), 0))
                for b, c in counts.items():
                    entry['counts'][b] = entry['counts'].get(b, 0) + c
            trunks = []
            for entry in pairs.values():
                (a, b), ab = max(entry['ways'].items(), key=lambda kv: kv[1])
                ba = entry['ways'].get((b, a), 0)
                trunks.append({
                    'a': a, 'b': b, 'ab': ab, 'ba': ba, 'packets': ab + ba,
                    'last': datetime.fromtimestamp(entry['last']).isoformat(timespec='seconds'),
                    'series': series(entry['counts']),
                })
            relays = {}
            for key, counts in self._relays.items():
                n = sum(c for b, c in counts.items() if b >= first)
                if n:
                    relays[key] = {'packets': n, 'last': stamp(key)}
            heard = series(self._packets)
        trunks.sort(key=lambda t: (-t['packets'], t['a'], t['b']))
        return {'hours': span * BUCKET / 3600, 'point_seconds': per * BUCKET,
                'packets': sum(heard), 'series': heard, 'trunks': trunks, 'relays': relays}
