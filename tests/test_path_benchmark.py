"""The tool that measures how well the path solver names repeaters."""

import random

from meshconsole import path_benchmark as bench
from meshconsole.database import DatabaseHandler


def _mesh(rng, count=40):
    """Repeaters whose keys collide on the first byte in pairs, and routes that
    each run down one of a few fixed chains: enough structure to learn."""
    keys = [f"{i % 20:02x}{i:02x}{'ab' * 4}" for i in range(count)]
    nodes = [{'full_key': k.ljust(64, '0'), 'name': f'R{i}', 'lat': 50 + i / 100, 'lon': -4.0, 'has_gps': 1}
             for i, k in enumerate(keys)]
    chains = [[keys[i] for i in rng.sample(range(count), 4)] for _ in range(12)]
    paths = [(''.join(k[:4] for k in rng.choice(chains)), 2) for _ in range(1600)]
    return nodes, paths


def test_a_solver_that_has_seen_the_routes_names_them_right():
    nodes, paths = _mesh(random.Random(3))
    known = bench.truths(nodes, paths)
    assert len(known) == 1600 and all(len(short) == 8 and len(keys) == 4 for short, keys in known)
    result = bench.score(nodes, known)
    assert result['hops'] == 400 * 4 and result['hidden'] == 0
    assert result['named'] >= 0.9 * result['hops'] and result['right'] >= 0.98 * result['named']
    assert 'right' in bench.describe(result)


def test_a_hidden_repeater_is_scored_as_one_that_cannot_be_named():
    nodes, paths = _mesh(random.Random(3))
    known = bench.truths(nodes, paths)
    result = bench.score(nodes, known, hidden_share=0.3, seed=2)
    assert result['hidden'] > 0 and result['named'] < result['hops']
    assert result['hidden_named'] <= 0.1 * result['hidden']             # left unnamed, not given another's name
    assert 'hidden repeater' in bench.describe(result)


def test_a_path_with_fewer_than_two_known_hops_is_no_truth():
    nodes, _ = _mesh(random.Random(3))
    key = nodes[0]['full_key']
    assert bench.truths(nodes, [(key[:4], 2), (key[:4] + 'ffff', 2), ('zz', 2)]) == []


def test_the_database_is_read_and_not_written(tmp_path, capsys):
    nodes, paths = _mesh(random.Random(5))
    db_file = str(tmp_path / 'site.db')
    db = DatabaseHandler(db_file)
    for n in nodes:
        db.upsert_node(n['full_key'], 'meshcore', n['name'], n['lat'], n['lon'])
    for i, (path, size) in enumerate(paths):
        db.log_packet({'timestamp': f'2026-01-01T10:{i // 60 % 60:02d}:{i % 60:02d}', 'from_id': 'mc:mesh', 'to_id': 'broadcast',
                       'port_name': 'GRP_TXT', 'payload': '', 'message': '', 'backend': 'meshcore',
                       'raw_packet': {'path': path, 'path_hash_size': size,
                                      'route_typename': 'DIRECT' if i % 100 == 0 else 'FLOOD'}})
    db.close()
    before = open(db_file, 'rb').read()
    read_nodes, read_paths = bench.read(db_file)
    assert len(read_nodes) == len(nodes) and len(read_paths) == 1600 - 16      # directly routed ones are left out
    assert read_paths[0][0] == paths[-1][0]                                    # newest first
    assert bench.main(['--db', db_file, '--hidden', '0.2', '--draws', '1']) == 0
    out = capsys.readouterr().out
    assert 'newest paths held back' in out and '20% of repeaters hidden' in out
    assert open(db_file, 'rb').read() == before


def test_too_little_traffic_says_so(tmp_path, capsys):
    db_file = str(tmp_path / 'empty.db')
    DatabaseHandler(db_file).close()
    assert bench.main(['--db', db_file]) == 1
    assert 'Too few' in capsys.readouterr().out
