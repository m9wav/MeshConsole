"""Measure how well the path solver names repeaters, on a station's own traffic.

    python -m meshconsole.path_benchmark --db /path/to/meshconsole.db

The truth comes from paths that name every hop by two or three bytes.  Each is
cut down to one byte a hop, as older firmware sends it, and the solver is asked
who the hops were.  Two tests, because either alone flatters:

* **Newest paths held back.**  The solver learns from the older three quarters
  and is scored on the newest quarter.
* **Repeaters hidden.**  As above, with a share of the repeaters left out of
  everything it learns, as if they ran firmware that never sends a long hash.
  A hop that was really one of those can only be left unnamed or got wrong.

For each it prints the share of hops given a name and the share of those names
that were right.  Run it before and after any change to the solver: a change
is an improvement when names are right more often without fewer being given,
or the other way about.

Each test is run twice: offering every node the station has ever heard as a
hop, and offering only the nodes still about (``--days``, 30 unless given: heard
or seen relaying within that many days, as ``[Web] hide_nodes_after_days``
has it).  The second is scored as the station stood when the held-back
stretch began: who had been heard by then, and who had been seen relaying on
the paths it learned from.  Leaving out the nodes that have gone must not cost
names; if it does on your traffic, the period is too short for your mesh.

The database is opened read-only and nothing is written anywhere.
"""

from __future__ import annotations

import argparse
import random
import sqlite3
from datetime import datetime

from meshconsole.database import decode_raw_packet
from meshconsole.path_solver import PathSolver, is_travelled, path_hash_size, split_path


def read(db_file: str, rows: int = 600000) -> tuple[list[dict], list[tuple[str, int, str]]]:
    """The known MeshCore nodes, and the ``(path, bytes per hop, when heard)``
    of the newest ``rows`` packets whose paths use two or three bytes, newest
    first."""
    con = sqlite3.connect(f'file:{db_file}?mode=ro', uri=True)
    try:
        cur = con.cursor()
        cur.execute("SELECT full_key, name, lat, lon, has_gps, last_seen FROM nodes_live WHERE backend = 'meshcore'")
        nodes = [dict(zip(('full_key', 'name', 'lat', 'lon', 'has_gps', 'last_seen'), row)) for row in cur.fetchall()]
        cur.execute('SELECT MAX(rowid) FROM packets')
        top = cur.fetchone()[0] or 0
        paths, floor = [], max(0, top - int(rows))
        while top > floor:
            low = max(floor, top - 5000)
            cur.execute("SELECT raw_packet, timestamp FROM packets WHERE rowid > ? AND rowid <= ? "
                        "AND backend = 'meshcore' ORDER BY rowid DESC", (low, top))
            for stored, when in cur.fetchall():
                try:
                    raw = decode_raw_packet(stored)
                except Exception:
                    continue
                if isinstance(raw, dict) and raw.get('path') and is_travelled(raw):
                    size = path_hash_size(raw)
                    if size >= 2:
                        paths.append((raw['path'], size, when or ''))
            top = low
        return nodes, paths
    finally:
        con.close()


def heard_before(db_file: str, when: str) -> dict[str, str]:
    """``{key: when last heard}`` for the MeshCore nodes a packet had been
    heard from before ``when``: what the station knew at that moment."""
    con = sqlite3.connect(f'file:{db_file}?mode=ro', uri=True)
    try:
        cur = con.cursor()
        cur.execute("SELECT from_id, MAX(timestamp) FROM packets WHERE backend = 'meshcore' AND timestamp < ? "
                    "AND from_id LIKE 'mc:%' GROUP BY from_id", (when,))
        return {from_id[3:15].lower(): stamp for from_id, stamp in cur.fetchall() if len(from_id) >= 15 and stamp}
    finally:
        con.close()


def truths(nodes: list[dict], paths: list[tuple]) -> list[tuple]:
    """Each usable path as ``(the path cut to one byte a hop, the node key of
    every hop, when it was heard, bytes per hop)``, a key being ``None`` where
    the hash does not pick out exactly one known node.  A path is usable when
    it has two hops or more and at least two of them are known.  ``paths``
    are ``(path, bytes per hop)`` with, if known, when each was heard."""
    index = PathSolver(nodes=lambda: nodes)
    index._index()
    out = []
    for path, size, *when in paths:
        hashes = split_path(path, size)
        keys = []
        for h in hashes:
            found = index._by_prefix.get(h, ())
            keys.append(found[0]['key'] if len(found) == 1 else None)
        if len(keys) >= 2 and sum(k is not None for k in keys) >= 2:
            out.append((''.join(h[:2] for h in hashes), keys, when[0] if when else '', size))
    return out


def held_back_from(known: list[tuple]) -> str:
    """When the oldest of the paths held back for scoring was heard."""
    cut = len(known) // 4
    return known[cut - 1][2] if cut else ''


def score(nodes: list[dict], known: list[tuple], hidden_share: float = 0.0, seed: int = 1,
          keep_days: float = 0, heard: dict | None = None) -> dict:
    """Teach a fresh solver the older three quarters of ``known`` (newest
    first) and score it on the newest quarter, cut to one byte a hop.

    With ``keep_days`` only the nodes still about when the held-back stretch
    began are offered as hops: heard within that many days before it
    (``heard``, from :func:`heard_before`; without it, a node's last
    announcement if that was before then), or seen relaying within them on
    the paths learned from.

    Returns counts: ``hops`` scored, ``named``, ``right``, for the hops that
    were really a hidden repeater ``hidden`` and ``hidden_named``, and with
    ``keep_days`` the ``pool`` of nodes offered and the hops made by a
    repeater ``outside`` it."""
    cut = len(known) // 4
    test, train = known[:cut], known[cut:]
    members = sorted({k for _, keys, *_ in known for k in keys if k})
    hidden = frozenset(random.Random(seed).sample(members, int(len(members) * hidden_share)))
    start = held_back_from(known)
    if keep_days and start:
        clock = datetime.fromisoformat(start).timestamp()
        pool = []
        for node in nodes:
            key = str(node.get('full_key') or '').lower()[:12]
            announced = str(node.get('last_seen') or '')
            was = max((heard or {}).get(key, ''), announced if announced < start else '')
            pool.append(dict(node, last_seen=was))
        solver = PathSolver(nodes=lambda: pool, clock=lambda: clock, keep_days=keep_days)
    else:
        keep_days = 0
        solver = PathSolver(nodes=lambda: nodes)
    for _, keys, when, size in reversed(train):
        seen = [None if k in hidden else k for k in keys]
        solver.book.learn(seen)
        if keep_days and when:
            solver._note_relays([k for k in seen if k], when, size)
    solver.refresh()
    out = dict.fromkeys(('hops', 'named', 'right', 'hidden', 'hidden_named', 'outside', 'pool'), 0)
    for short, keys, *_ in test:
        for hop, truth in zip(solver.solve(short, 1), keys):
            if truth is None:
                continue
            named = hop['how'] != 'unknown'
            out['hops'] += 1
            out['hidden'] += truth in hidden
            out['named'] += named
            out['right'] += named and hop['node_id'] == f'mc:{truth}'
            out['hidden_named'] += named and truth in hidden
            out['outside'] += not solver.is_current(truth)
    if keep_days:
        out['pool'] = sum(1 for node in nodes if solver.is_current(str(node.get('full_key') or '').lower()[:12]))
    return out


def describe(result: dict) -> str:
    hops, named = result['hops'] or 1, result['named']
    text = f"names {100 * named / hops:5.1f}% of hops, right {100 * result['right'] / (named or 1):5.1f}% of those"
    if result['hidden']:
        text += f"; a hidden repeater was given a name {100 * result['hidden_named'] / result['hidden']:.1f}% of the time"
    if result.get('pool') or result.get('outside'):
        text += f"; {100 * result.get('outside', 0) / hops:.1f}% of hops were made by a repeater not offered"
    return text


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog='python -m meshconsole.path_benchmark', description=__doc__.split('\n')[0])
    parser.add_argument('--db', required=True, help='the MeshConsole database to read (opened read-only)')
    parser.add_argument('--rows', type=int, default=600000, help='newest packets to read (default 600000)')
    parser.add_argument('--hidden', type=float, nargs='*', default=[0.2, 0.35],
                        help='shares of the repeaters to hide (default 0.2 0.35)')
    parser.add_argument('--draws', type=int, default=2, help='random draws of hidden repeaters to add up (default 2)')
    parser.add_argument('--days', type=float, default=30,
                        help='also score with only the nodes heard or seen relaying within this many days '
                             'offered as hops (default 30; 0 to leave that out)')
    args = parser.parse_args(argv)

    nodes, paths = read(args.db, args.rows)
    known = truths(nodes, paths)
    print(f"{len(paths):,} paths with two or three bytes a hop; {len(known):,} usable, "
          f"the newest {len(known) // 4:,} held back for scoring")
    if len(known) < 400:
        print('Too few to measure anything.')
        return 1
    days = max(0.0, args.days)
    heard = heard_before(args.db, held_back_from(known)) if days else None
    pools = [('every node ever heard', 0)] + ([(f'still about ({days:g} days)', days)] if days else [])

    def total(share, keep_days):
        if not share:
            return score(nodes, known, keep_days=keep_days, heard=heard)
        added = {}
        for seed in range(1, max(1, args.draws) + 1):
            for key, value in score(nodes, known, share, seed, keep_days=keep_days, heard=heard).items():
                added[key] = added.get(key, 0) + value
        return added

    for share in [0.0, *args.hidden]:
        print(f"  {f'{share:.0%} of repeaters hidden' if share else 'newest paths held back'}")
        for label, keep_days in pools:
            result = total(share, keep_days)
            if keep_days and not share:
                label += f", {result['pool']:,} of {len(nodes):,} nodes"
            print(f"    {label:44} {describe(result)}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
