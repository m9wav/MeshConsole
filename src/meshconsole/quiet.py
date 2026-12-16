"""Which nodes have gone quiet: silent for longer than is normal for them.

Every node has its own normal.  One repeater announces itself twice a day,
another once in three days while routes run through it every hour; a
handheld is heard when its owner is out with it.  So a node is not called
quiet for having been silent a day, but for having been silent much longer
than it ever was in the month before.

**What counts as hearing a node.**  A packet of its own (an announcement,
telemetry, a message), or a packet it passed on: a hop of a MeshCore path
that names it outright, or that the path solver gives its name (see
:mod:`meshconsole.path_solver`).  A repeater that is relaying is not quiet,
however long ago its own announcement was heard.  The hours in which a node
was heard are kept in the ``node_hours`` table.

**Normal.**  The 30 days before a node was last heard.  It has a normal when
it was heard on at least :data:`MIN_DAYS` of them, in :data:`MIN_HOURS` hours
or more; a node heard less than that has no pattern to depart from and is
never listed.

**Quiet.**  Silent for more than :data:`FACTOR` times the longest silence in
those 30 days, and never for less than :data:`FLOOR_HOURS`.  A node that has
been silent longer than the station keeps nodes listed (``[Web]
hide_nodes_after_days``) has gone, and is left out here as everywhere else.

**The station's own silences are not the node's.**  Time is counted only
while the station was listening: an hour in which MeshConsole ran with a
radio of that network connected (kept as a mark in the same table), or, for
the time before those marks were kept, an hour in which the network was
heard at all, with gaps of up to :data:`FLOOR_HOURS` between such hours
filled in.  A station that was switched off for three days does not come
back to find every node quiet.  A station that is up and hears far less than
it did, because a repeater it depends on has stopped passing traffic on,
does see the nodes behind that repeater go quiet together, which is what
happened.

**Still heard, but passing far fewer packets on.**  A repeater whose own
announcements still arrive is not quiet, though it may have all but stopped
passing other nodes' packets on, and then it is the nodes behind it that go
quiet.  So a repeater that was heard passing packets on in at least
:data:`RELAY_FLOOR` hours of a day, on every day but one of the 30 before,
is listed apart when its days since have come to under :data:`RELAY_SHARE`
of that and a packet of its own has been heard within the day
(:func:`passing_less`).

The figures were chosen on two stations' own traffic (80 days each); see
``CHANGELOG.md`` for 4.16.0 and 4.17.0.
"""

from __future__ import annotations

import logging
import threading
import time
from bisect import bisect_right
from datetime import datetime

logger = logging.getLogger(__name__)

BASE_DAYS = 30          # a node's normal is read from this long before it was last heard
MIN_DAYS = 7            # heard on at least this many of those days, or it has no normal
MIN_HOURS = 12          # and in at least this many hours
FLOOR_HOURS = 12        # never called quiet sooner than this
FACTOR = 2.0            # quiet: silent for more than this many times its longest silence
BACK_HOURS = 48         # a node heard again is shown as back for this long
TOGETHER_HOURS = 6      # nodes last heard within this long of each other went quiet together,
TOGETHER_LEAST = 8      # when there are at least this many of them
TOGETHER_SHARE = 0.25   # and they are at least this share of the quiet nodes
SPARE_DAYS = 10         # sightings are kept this much longer than they are needed
RELAY_FLOOR = 18        # a repeater that passed packets on in at least this many hours of a day,
RELAY_LEAST = 14        # on every day but one of the month before (of this many days at least, on a new station),
RELAY_SHARE = 1 / 3     # is passing fewer on when its days since come to under this share of that

OWN, NAMED, SOLVED = 1, 2, 4            # how a node was heard in an hour: its own packet; named on a
RELAYED = NAMED | SOLVED                # path outright; given its name on a path by the solver
LISTENING = '@'                         # '@meshcore', '@meshtastic': hours the station listened
READ = '@read'                          # stored traffic has been gone through, and to how many days

BASE = BASE_DAYS * 24


def hour_of(when) -> int | None:
    """The hour a stored timestamp, or a time in seconds, falls in."""
    if isinstance(when, (int, float)):
        return int(when // 3600)
    try:
        return int(datetime.fromisoformat(str(when)).timestamp() // 3600)
    except (TypeError, ValueError):
        return None


def stamp_of(hour: int) -> str:
    """An hour as stored timestamps are written."""
    return datetime.fromtimestamp(int(hour) * 3600).isoformat()


def network_of(node_id: str) -> str:
    return 'meshcore' if str(node_id or '').startswith('mc:') else 'meshtastic'


def listening(marked, heard, fill: int = FLOOR_HOURS) -> list[int]:
    """The hours a station was listening to a network, in order.

    ``marked``: the hours it noted itself as up with a radio connected.
    ``heard``: the hours in which it heard the network at all, which is all
    there is to go by before the first mark; between two of those no more
    than ``fill`` hours apart it is taken to have been listening throughout."""
    marked = sorted(set(marked or ()))
    hours = set(marked)
    first = marked[0] if marked else None
    before = sorted(h for h in set(heard or ()) if first is None or h < first)
    last = None
    for h in before:
        if last is not None and h - last <= fill:
            hours.update(range(last + 1, h))
        hours.add(h)
        last = h
    if last is not None and first is not None and first - last <= fill:
        hours.update(range(last + 1, first))
    return sorted(hours)


def clock_of(hours: list[int]):
    """``tick(hour)``: how many listening hours there were up to and
    including ``hour``.  The difference between two ticks is the time
    between two hours as the station lived it."""
    return lambda hour: bisect_right(hours, hour)


def normal_at(hours: list[int], i: int, tick) -> dict | None:
    """What was normal for a node when it was heard in ``hours[i]``, from the
    :data:`BASE_DAYS` days up to then; ``None`` when it had been heard too
    little to have a normal.  ``hours`` are in order.

    ``limit``: a silence longer than this is beyond its normal.
    ``longest``: its longest silence in those days.  ``days`` and ``heard``:
    on how many days and in how many hours it was heard.  All but ``days``
    are in listening hours."""
    at = hours[i]
    lo = bisect_right(hours, at - BASE, 0, i + 1)
    base = hours[lo:i + 1]
    if len(base) < MIN_HOURS:
        return None
    days = len({h // 24 for h in base})
    if days < MIN_DAYS:
        return None
    longest, before = 0, tick(base[0])
    for h in base[1:]:
        now = tick(h)
        if now - before > longest:
            longest = now - before
        before = now
    return {
        'limit': max(float(FLOOR_HOURS), FACTOR * longest),
        'longest': longest,
        'days': days,
        'heard': len(base),
        'span': max(1, tick(at) - tick(base[0])),
    }


def judge(hours: list[int], now: int, tick) -> dict | None:
    """Where a node heard in ``hours`` stands at the hour ``now``.

    ``None`` when it has no normal.  Otherwise its normal (see
    :func:`normal_at`) with ``last`` (the hour it was last heard),
    ``silent`` (listening hours since) and ``quiet``.  When it is not quiet
    but its last silence was beyond its normal and ended within
    :data:`BACK_HOURS`, ``back`` is the hour it was heard again and ``away``
    how long that silence was."""
    if not hours:
        return None
    last = len(hours) - 1
    found = normal_at(hours, last, tick)
    silent = tick(now) - tick(hours[last])
    if found is not None:
        found.update(last=hours[last], silent=silent, quiet=silent > found['limit'])
        if found['quiet']:
            return found
    # Back from a silence beyond its normal?  The newest one that ended lately.
    for i in range(last, 0, -1):
        if hours[i] < now - BACK_HOURS:
            break
        away = tick(hours[i]) - tick(hours[i - 1])
        if away <= FLOOR_HOURS:
            continue
        was = normal_at(hours, i - 1, tick)
        if was is not None and away > was['limit']:
            was.update(last=hours[last], silent=silent, quiet=False, back=hours[i], away=away, since=hours[i - 1])
            return was
    return found


def passing_less(relayed: list[int], now: int, tick, most_days: int = BASE_DAYS) -> dict | None:
    """A repeater heard passing on far fewer packets than it did, at ``now``.

    ``relayed``: the hours it was heard passing a packet on, sorted.  Days
    are counted back from ``now`` in 24 hours of listening.  Its normal is
    the fewest hours of a day it was heard passing packets on in the
    ``BASE_DAYS`` days before the fall began, one bad day forgiven; a
    repeater not heard doing so through all of those days has none.  It is
    passing fewer on when that is ``RELAY_FLOOR`` or more and every day
    since has come to under ``RELAY_SHARE`` of it.  A fall that began more
    than ``most_days`` ago is what is normal for the repeater now.

    This is for the repeater whose own packets still arrive, so that it is
    not quiet, while what came through it has all but stopped: the caller
    checks that they do.  Returns ``days`` (how many it has been so),
    ``hours`` (in the last of them) and ``before``, or None."""
    top = tick(now)
    days = min(top // 24, most_days + BASE_DAYS)        # whole days of listening there are to count
    if days <= RELAY_LEAST:
        return None
    counts = [0] * days
    for hour in reversed(relayed[:bisect_right(relayed, now)]):
        day = (top - tick(hour)) // 24
        if day >= days:
            break
        if day and counts[0] >= RELAY_SHARE * 24:
            return None                                 # nearly every repeater, on nearly every day
        counts[day] += 1
    for run in range(1, most_days + 1):
        before = sorted(counts[run:run + BASE_DAYS])
        if len(before) < RELAY_LEAST:
            break
        floor = before[1]
        if floor >= RELAY_FLOOR and all(c < RELAY_SHARE * floor for c in counts[:run]):
            # The one bad day forgiven may be the first day of the fall itself.
            while run < days and counts[run] < RELAY_SHARE * floor:
                run += 1
            return {'days': run, 'hours': counts[0], 'before': floor} if run <= most_days else None
    return None


def is_node(node_id) -> bool:
    """Whether an id a packet came from is a node's: a MeshCore key, or a
    Meshtastic number.  Channel messages and the like come from neither."""
    text = str(node_id or '')
    if text.startswith('mc:'):
        return len(text) == 15 and not text[3:].isdigit()
    return text.startswith('!') and len(text) > 1


def days_kept(keep_days: float) -> float:
    """How many days of sightings the survey reads, for a station that keeps
    nodes listed for ``keep_days``: a node about to be left out still needs
    the month before it was last heard."""
    return float(keep_days) + BASE_DAYS


def _together(lasts: list[int]) -> dict | None:
    """The :data:`TOGETHER_HOURS` in which most of the quiet nodes were last
    heard, when that is enough of them to be one event and not many."""
    lasts = sorted(lasts)
    best, at, lo = 0, 0, 0
    for hi, hour in enumerate(lasts):
        while hour - lasts[lo] >= TOGETHER_HOURS:
            lo += 1
        if hi - lo + 1 > best:
            best, at = hi - lo + 1, lo
    if best < TOGETHER_LEAST or best < TOGETHER_SHARE * len(lasts):
        return None
    return {'count': best, 'from': stamp_of(lasts[at]), 'to': stamp_of(lasts[at + best - 1] + 1)}


def survey(rows, now=None, keep_days: float = BASE_DAYS, skip=(), also=None) -> dict:
    """Which nodes are quiet, and which are back, at ``now``.

    ``rows``: ``(node id, hour, how heard)`` from the ``node_hours`` table,
    in any order, with the station's own listening marks among them.
    ``keep_days``: a node silent for longer has gone and is left out.
    ``skip``: ids to leave out (the station's own radios).  ``also``:
    ``{node id: hour}`` for nodes heard by something the table does not
    hold, which counts as hearing them then.

    Returns ``quiet`` and ``back`` (lists of dicts, the nodes the station
    heard most first), ``judged`` (how many nodes of each network had a
    normal to be held to), ``together``: for a network many of whose
    quiet nodes were last heard within a few hours of each other, how many
    and when; and ``passing_less``: the repeaters whose own packets still
    arrive while far fewer come through them than did (``passing_less``).
    Times are as stored timestamps are written; lengths of time are in
    hours the station was listening."""
    at = hour_of(time.time() if now is None else now)
    skip = set(skip or ())
    seen: dict[str, dict[int, int]] = {}
    heard = {'meshcore': set(), 'meshtastic': set()}
    marks = {'meshcore': set(), 'meshtastic': set()}
    for node_id, hour, how in rows:
        if hour > at:
            continue
        if node_id.startswith(LISTENING):
            if node_id[1:] in marks:
                marks[node_id[1:]].add(hour)
            continue
        heard[network_of(node_id)].add(hour)
        hours = seen.get(node_id)
        if hours is None:
            hours = seen[node_id] = {}
        hours[hour] = hours.get(hour, 0) | how
    for node_id, hour in (also or {}).items():
        if hour is not None and hour <= at and node_id in seen:
            seen[node_id].setdefault(hour, OWN)
    ticks = {net: clock_of(listening(marks[net], heard[net])) for net in heard}
    gone = float(keep_days or BASE_DAYS) * 24
    quiet, back, less, judged = [], [], [], dict.fromkeys(heard, 0)
    run = max(1, int(keep_days or BASE_DAYS))
    for node_id, by_hour in seen.items():
        if node_id in skip or not is_node(node_id):
            continue
        hours = sorted(by_hour)
        if at - hours[-1] > gone:
            continue
        network = network_of(node_id)
        found = judge(hours, at, ticks[network])
        if found is None:
            continue
        judged[network] += 1
        returned = 'back' in found
        if not found['quiet'] and not returned:
            relayed = [h for h in hours if by_hour[h] & RELAYED]
            if len(relayed) >= RELAY_FLOOR * (RELAY_LEAST - 1):
                tick = ticks[network]
                fewer = passing_less(relayed, at, tick, run)
                own = next((h for h in reversed(hours) if by_hour[h] & OWN), None)
                # Its own packets within the day: it is there, and it is not passing others' on.
                if fewer and own is not None and tick(at) - tick(own) < 24:
                    less.append({
                        'id': node_id,
                        'network': network,
                        'passed_hours': fewer['hours'],
                        'passed_before': fewer['before'],
                        'days': fewer['days'],
                        'last_own': stamp_of(own),
                        'last_passed': stamp_of(relayed[-1]),
                    })
            continue
        # Its normal is the month before the silence in question began.
        end = found['since'] if returned else found['last']
        base = [h for h in hours if end - BASE < h <= end]
        entry = {
            'id': node_id,
            'network': network,
            'last_heard': stamp_of(found['last']),
            'silent_hours': found['silent'],
            'longest_hours': found['longest'],
            'limit_hours': round(found['limit'], 1),
            'days_heard': found['days'],
            'hours_heard': found['heard'],
            'hours_a_day': round(min(24.0, 24.0 * found['heard'] / found['span']), 1),
            'own_hours': sum(1 for h in base if by_hour[h] & OWN),
            'relay_hours': sum(1 for h in base if by_hour[h] & RELAYED),
        }
        if returned:
            entry.update(back_at=stamp_of(found['back']), away_hours=found['away'], quiet_from=stamp_of(found['since']))
            back.append(entry)
        else:
            entry['unheard_hours'] = at - found['last']
            quiet.append(entry)
    quiet.sort(key=lambda e: (-e['hours_a_day'], e['silent_hours'], e['id']))
    back.sort(key=lambda e: (e['back_at'], e['hours_a_day']), reverse=True)
    less.sort(key=lambda e: (-e['passed_before'], e['passed_hours'], e['id']))
    return {
        'now': stamp_of(at),
        'days': keep_days or BASE_DAYS,
        'judged': judged,
        'quiet': quiet,
        'back': back,
        'passing_less': less,
        'together': [dict(found, network=network) for network in heard
                     for found in [_together([hour_of(e['last_heard']) for e in quiet if e['network'] == network])]
                     if found],
    }


class Sightings:
    """The hours each node was heard in, noted as packets arrive and written
    to the ``node_hours`` table a batch at a time."""

    FLUSH_SECONDS = 60

    def __init__(self, db_handler=None, clock=time.time):
        self._db = db_handler
        self._clock = clock
        self._lock = threading.Lock()
        self._latest: dict[str, tuple[int, int]] = {}       # node id -> (newest hour noted, how)
        self._new: dict[tuple[str, int], int] = {}          # not written yet
        self._written = clock()
        self._pruned = 0.0
        # Days of stored traffic gone through for sightings; None: not yet.
        self.read = None
        reader = getattr(db_handler, 'node_hours_read', None)
        if reader is None:
            self.read = 0.0
        else:
            try:
                self.read = reader()
            except Exception as e:
                logger.warning(f"Sightings could not be read: {e}")

    def note(self, node_id, when, how: int = OWN) -> None:
        """A node was heard at ``when`` (a stored timestamp, or seconds)."""
        hour = hour_of(when)
        if hour is None or not node_id:
            return
        with self._lock:
            was = self._latest.get(node_id)
            if was is not None and was[0] == hour:
                if was[1] & how == how:
                    return
                self._latest[node_id] = (hour, was[1] | how)
            elif was is None or hour > was[0]:
                self._latest[node_id] = (hour, how)
            key = (node_id, hour)
            self._new[key] = self._new.get(key, 0) | how

    def note_packet(self, node_id, when) -> None:
        """A packet of a node's own was heard."""
        if is_node(node_id):
            self.note(node_id, when, OWN)

    def note_relays(self, passed, when) -> None:
        """Repeaters were seen passing a packet on: ``(key, named
        outright)`` for each, as :meth:`PathSolver.passed_on` gives them."""
        for key, outright in passed or ():
            self.note(f'mc:{key}', when, NAMED if outright else SOLVED)

    def listening(self, network: str, when=None) -> None:
        """The station is up with a radio of this network connected."""
        self.note(LISTENING + network, self._clock() if when is None else when, OWN)

    def flush(self, force: bool = True) -> None:
        """Write what has not been written; unless ``force``, only when a
        minute has passed since the last time."""
        now = self._clock()
        with self._lock:
            if not force and now - self._written < self.FLUSH_SECONDS:
                return
            batch = [(node_id, hour, how) for (node_id, hour), how in self._new.items()]
            self._new = {}
            self._written = now
        writer = getattr(self._db, 'add_node_hours', None)
        if not batch or writer is None:
            return
        try:
            writer(batch)
        except Exception as e:
            logger.error(f"Sightings could not be saved: {e}")

    def mark_read(self, days: float) -> None:
        """So many days of stored traffic have been gone through."""
        self.flush()
        marker = getattr(self._db, 'mark_node_hours_read', None)
        if marker is not None:
            try:
                marker(days)
            except Exception as e:
                logger.error(f"Could not note that sightings were read: {e}")
                return
        self.read = float(days)

    def prune(self, keep_days: float) -> None:
        """Once a day, drop sightings too old to be needed."""
        now = self._clock()
        if now - self._pruned < 86400:
            return
        self._pruned = now
        oldest = hour_of(now) - int((days_kept(keep_days) + SPARE_DAYS) * 24)
        # The in-memory index grows one entry per node ever heard (random-key
        # adverts included); drop the stale ones so it cannot grow for ever.
        with self._lock:
            self._latest = {k: v for k, v in self._latest.items() if v[0] >= oldest}
        pruner = getattr(self._db, 'prune_node_hours', None)
        if pruner is not None:
            try:
                pruner(oldest)
            except Exception as e:
                logger.debug(f"Old sightings were not dropped: {e}")

    def rows(self, keep_days: float) -> list[tuple[str, int, int]]:
        """Every sighting the survey needs, the unwritten ones included."""
        self.flush()
        loader = getattr(self._db, 'load_node_hours', None)
        if loader is None:
            return []
        return loader(hour_of(self._clock()) - int(days_kept(keep_days) * 24) - 1)
