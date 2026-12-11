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

The database is opened read-only and nothing is written anywhere.
"""

from __future__ import annotations

import argparse
import random
import sqlite3

from meshconsole.database import decode_raw_packet
from meshconsole.path_solver import PathSolver, is_travelled, path_hash_size, split_path


def read(db_file: str, rows: int = 600000) -> tuple[list[dict], list[tuple[str, int]]]:
    """The known MeshCore nodes, and the ``(path, bytes per hop)`` of the
    newest ``rows`` packets whose paths use two or three bytes, newest first."""
    con = sqlite3.connect(f'file:{db_file}?mode=ro', uri=True)
    try:
        cur = con.cursor()
        cur.execute("SELECT full_key, name, lat, lon, has_gps FROM nodes_live WHERE backend = 'meshcore'")
        nodes = [dict(zip(('full_key', 'name', 'lat', 'lon', 'has_gps'), row)) for row in cur.fetchall()]
        cur.execute('SELECT MAX(rowid) FROM packets')
        top = cur.fetchone()[0] or 0
        paths, floor = [], max(0, top - int(rows))
        while top > floor:
            low = max(floor, top - 5000)
            cur.execute("SELECT raw_packet FROM packets WHERE rowid > ? AND rowid <= ? AND backend = 'meshcore' "
                        "ORDER BY rowid DESC", (low, top))
            for (stored,) in cur.fetchall():
                try:
                    raw = decode_raw_packet(stored)
                except Exception:
                    continue
                if isinstance(raw, dict) and raw.get('path') and is_travelled(raw):
                    size = path_hash_size(raw)
                    if size >= 2:
                        paths.append((raw['path'], size))
            top = low
        return nodes, paths
    finally:
        con.close()


def truths(nodes: list[dict], paths: list[tuple[str, int]]) -> list[tuple[str, list]]:
    """Each usable path as ``(the path cut to one byte a hop, the node key of
    every hop)``, a key being ``None`` where the hash does not pick out
    exactly one known node.  A path is usable when it has two hops or more
    and at least two of them are known."""
    index = PathSolver(nodes=lambda: nodes)
    index._index()
    out = []
    for path, size in paths:
        hashes = split_path(path, size)
        keys = []
        for h in hashes:
            found = index._by_prefix.get(h, ())
            keys.append(found[0]['key'] if len(found) == 1 else None)
        if len(keys) >= 2 and sum(k is not None for k in keys) >= 2:
            out.append((''.join(h[:2] for h in hashes), keys))
    return out


def score(nodes: list[dict], known: list[tuple[str, list]], hidden_share: float = 0.0, seed: int = 1) -> dict:
    """Teach a fresh solver the older three quarters of ``known`` (newest
    first) and score it on the newest quarter, cut to one byte a hop.

    Returns counts: ``hops`` scored, ``named``, ``right``, and for the hops
    that were really a hidden repeater ``hidden`` and ``hidden_named``."""
    cut = len(known) // 4
    test, train = known[:cut], known[cut:]
    members = sorted({k for _, keys in known for k in keys if k})
    hidden = frozenset(random.Random(seed).sample(members, int(len(members) * hidden_share)))
    solver = PathSolver(nodes=lambda: nodes)
    for _, keys in reversed(train):
        solver.book.learn([None if k in hidden else k for k in keys])
    out = dict.fromkeys(('hops', 'named', 'right', 'hidden', 'hidden_named'), 0)
    for short, keys in test:
        for hop, truth in zip(solver.solve(short, 1), keys):
            if truth is None:
                continue
            named = hop['how'] != 'unknown'
            out['hops'] += 1
            out['hidden'] += truth in hidden
            out['named'] += named
            out['right'] += named and hop['node_id'] == f'mc:{truth}'
            out['hidden_named'] += named and truth in hidden
    return out


def describe(result: dict) -> str:
    hops, named = result['hops'] or 1, result['named']
    text = f"names {100 * named / hops:5.1f}% of hops, right {100 * result['right'] / (named or 1):5.1f}% of those"
    if result['hidden']:
        text += f"; a hidden repeater was given a name {100 * result['hidden_named'] / result['hidden']:.1f}% of the time"
    return text


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog='python -m meshconsole.path_benchmark', description=__doc__.split('\n')[0])
    parser.add_argument('--db', required=True, help='the MeshConsole database to read (opened read-only)')
    parser.add_argument('--rows', type=int, default=600000, help='newest packets to read (default 600000)')
    parser.add_argument('--hidden', type=float, nargs='*', default=[0.2, 0.35],
                        help='shares of the repeaters to hide (default 0.2 0.35)')
    parser.add_argument('--draws', type=int, default=2, help='random draws of hidden repeaters to add up (default 2)')
    args = parser.parse_args(argv)

    nodes, paths = read(args.db, args.rows)
    known = truths(nodes, paths)
    print(f"{len(paths):,} paths with two or three bytes a hop; {len(known):,} usable, "
          f"the newest {len(known) // 4:,} held back for scoring")
    if len(known) < 400:
        print('Too few to measure anything.')
        return 1
    print(f"  {'newest paths held back':28} {describe(score(nodes, known))}")
    for share in args.hidden:
        total = dict.fromkeys(('hops', 'named', 'right', 'hidden', 'hidden_named'), 0)
        for seed in range(1, max(1, args.draws) + 1):
            for key, value in score(nodes, known, share, seed).items():
                total[key] += value
        print(f"  {f'{share:.0%} of repeaters hidden':28} {describe(total)}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
