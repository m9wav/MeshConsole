"""Where a packet's trail may be drawn.

A node says where it is and nothing checks it.  Positions arrive that are not
on the Earth, that are a joke (the middle of an ocean, the far north), or
that belong to nodes somebody made up.  Before a trail is drawn from one
position to the next, two things are asked of each:

* that it is a position at all (``usable``);
* that radio could have carried the packet between it and its neighbours on
  the trail in the hops that lie between them (``within_reach``).

Which repeater a hop was is a separate question, answered by
:mod:`meshconsole.path_solver`.  A trail places a hop only where that names
it: measured on two stations' stored traffic, the older matcher that named
every hop put nearly half of the one-byte hops it placed on nodes that had
not been heard for three months, and a fifth of the legs it drew on one of
them were longer than 150 km, where two in a hundred real legs are.
"""

from __future__ import annotations

import math

# How far apart two points on one trail may be: REACH_KM when a single hop
# separates them and MORE_KM for each further hop.  Measured between
# repeaters named by three-byte hashes (which leave no room for a chance
# match): one hop apart the 99th percentile was 233 km on one station and
# 131 km on another, and 3 legs in 10,000 were over 400 km; sixteen hops
# apart the median was still only 257 km, because a long path wanders.  At no
# number of hops did more than 3 pairs in 10,000 fall outside this allowance.
# A flat allowance of REACH_KM for every hop would let a path of fourteen
# hops, which is an ordinary one, reach 5,600 km.
REACH_KM = 400.0
MORE_KM = 100.0


def reach_km(hops: int) -> float:
    """How far apart two points ``hops`` hops apart on a trail may be."""
    return REACH_KM + MORE_KM * (max(1, hops) - 1)


def usable(lat, lon) -> bool:
    """Whether ``lat, lon`` is a place on the Earth and not the 0, 0 that
    stands for "no position"."""
    if isinstance(lat, bool) or isinstance(lon, bool):
        return False
    if not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)):
        return False
    if lat != lat or lon != lon:                                # NaN
        return False
    if abs(lat) > 90 or abs(lon) > 180:
        return False
    return not (abs(lat) < 0.01 and abs(lon) < 0.01)


def distance_km(a, b) -> float:
    """Great-circle distance between two ``(lat, lon)`` points."""
    lat1, lon1, lat2, lon2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 6371.0 * 2 * math.asin(min(1.0, math.sqrt(h)))


def within_reach(points, fixed_last: bool = False) -> list[bool]:
    """Which of a trail's positions to keep.

    ``points`` are in the order the packet travelled, one entry per hop (the
    sender first when it is known, the station last when it is), each a
    ``(lat, lon)`` or ``None`` where nothing is placed.  Two placed points
    ``n`` entries apart agree when they are no further apart than
    :func:`reach_km` allows for ``n`` hops.  The trail is cut wherever two
    neighbouring placed points disagree; the piece kept is the one that ends
    at the station when its position is known (``fixed_last``), otherwise
    the longest (the later of two as long as each other, the hops nearest
    the station being the best known).  Each other point is then kept if it
    agrees with the kept point nearest it on the trail, so one stray
    position between two good runs costs only itself.
    """
    placed = [i for i, p in enumerate(points) if p]
    keep = [False] * len(points)
    if not placed:
        return keep

    def agree(a: int, b: int) -> bool:
        return distance_km(points[a], points[b]) <= reach_km(abs(b - a))

    runs = [[placed[0]]]
    for a, b in zip(placed, placed[1:]):
        if agree(a, b):
            runs[-1].append(b)
        else:
            runs.append([b])
    if fixed_last and points[-1]:
        main = runs[-1]
    else:
        main = max(reversed(runs), key=len)
    for i in main:
        keep[i] = True

    anchor = main[0]
    for i in reversed([j for j in placed if j < main[0]]):
        if agree(i, anchor):
            keep[i], anchor = True, i
    anchor = main[-1]
    for i in (j for j in placed if j > main[-1]):
        if agree(anchor, i):
            keep[i], anchor = True, i
    return keep


def place(solver, path_hex, size: int = 1, sender_key: str = '', station=None, travelled: bool = True):
    """The hops of a path and where its sender is, for drawing.

    Returns ``(hops, sender)``.  Each hop is ``{'hash', 'name', 'node_id',
    'lat', 'lon'}``: the name and position are given only where the solver
    names the repeater, and the position only where it is within reach of
    its neighbours on the trail.  ``sender`` is the ``(lat, lon)`` of the
    node with the key ``sender_key`` under the same test, or ``None``.
    ``station`` is the station's own ``(lat, lon)`` when it is known.  A path
    that is not ``travelled`` (a direct-routed packet lists the hops still
    ahead of it) gives no hops.
    """
    keys = ()
    if path_hex and travelled:
        try:
            keys = solver.named_keys(path_hex, size) or ()
        except Exception:
            keys = ()
    sender = solver.position(sender_key) if sender_key else None
    if sender and not usable(*sender):
        sender = None
    if station and not usable(*station):
        station = None

    width = 2 * size
    hops, points = [], [sender]
    for i, key in enumerate(keys):
        node = solver.node(key) if key else None
        at = node.get('pos') if node else None
        if at and not usable(*at):
            at = None
        hops.append({
            'hash': path_hex[i * width:(i + 1) * width],
            'name': (node.get('name') or key) if node else None,
            'node_id': f'mc:{key}' if node else None,
            'lat': None, 'lon': None,
        })
        points.append(at)
    points.append(station)
    keep = within_reach(points, fixed_last=station is not None)
    for hop, point, ok in zip(hops, points[1:-1], keep[1:-1]):
        if point and ok:
            hop['lat'], hop['lon'] = point
    return hops, (sender if keep[0] else None)
