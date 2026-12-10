"""Naming the repeaters on a MeshCore path from links seen on fully named paths."""

from meshconsole.path_solver import STATION, LinkBook, PathSolver, path_hash_size, split_path


def _node(key, name, lat=None, lon=None):
    return {'full_key': key.ljust(64, '0'), 'name': name, 'lat': lat, 'lon': lon, 'has_gps': lat is not None}


# Three repeaters in a line, and for each a stranger whose key starts with the same byte.
NODES = [
    _node('aa11', 'Tor Relay', 50.50, -4.00), _node('aa99', 'Far Away A', 57.00, -3.00),
    _node('bb22', 'Moor Top', 50.60, -3.80), _node('bb77', 'Far Away B', 56.00, -4.00),
    _node('cc33', 'Quay Node', 50.70, -3.60), _node('cc88', 'Far Away C', 55.00, -2.00),
    _node('dd44', 'No Position'),
]
A, B, C = 'aa1100000000', 'bb2200000000', 'cc3300000000'


def solver(db=None):
    return PathSolver(db, nodes=lambda: NODES)


class TestPathHashSize:
    def test_the_receive_log_gives_the_size(self):
        assert path_hash_size({'path_hash_size': 2}) == 2

    def test_a_delivered_message_gives_a_mode_one_less(self):
        assert [path_hash_size({'path_hash_mode': m}) for m in (0, 1, 2)] == [1, 2, 3]

    def test_anything_else_is_one_byte(self):
        assert [path_hash_size(r) for r in ({}, None, {'path_hash_size': 'x'}, {'path_hash_mode': 9})] == [1, 1, 1, 1]


class TestSplitPath:
    def test_by_size(self):
        assert split_path('AA11bb22', 1) == ['aa', '11', 'bb', '22']
        assert split_path('AA11bb22', 2) == ['aa11', 'bb22']

    def test_what_is_not_a_path(self):
        assert split_path('aa1', 1) == [] and split_path('aa11bb', 2) == []
        assert split_path('zz', 1) == [] and split_path(None, 1) == [] and split_path('aa' * 65, 1) == []


class TestLinkBook:
    def test_neighbours_on_a_path_are_linked_and_the_last_is_heard_directly(self):
        book = LinkBook()
        assert book.learn([A, B, C]) == 3
        assert book.linked(A, B) and book.linked(B, A) and book.linked(B, C)
        assert not book.linked(A, C)
        assert book.direct(C) and not book.direct(A)
        assert book.knows(A) and not book.knows(STATION)

    def test_a_hop_that_could_not_be_named_breaks_the_chain(self):
        book = LinkBook()
        book.learn([A, None, C])
        assert not book.linked(A, C) and book.direct(C) and not book.knows(A)

    def test_what_was_learned_survives_a_restart(self, tmp_db):
        book = LinkBook(tmp_db)
        book.learn([A, B, C])
        book.learn([A, B])
        book.flush()
        again = LinkBook(tmp_db)
        assert again.linked(A, B) and again.direct(C) and again.direct(B) and len(again) == len(book)
        assert dict(((a, b), n) for a, b, n in tmp_db.load_path_links())[(A, B)] == 2


class TestLearning:
    def test_only_a_fully_named_path_teaches(self):
        s = solver()
        assert s.learn('aabbcc', 1) == 0 and len(s.book) == 0
        assert s.learn('aa11bb22cc33', 2) == 3

    def test_a_hash_two_nodes_share_teaches_nothing(self):
        s = PathSolver(nodes=lambda: NODES + [_node('aa11ff', 'Twin Of Tor')])
        s.learn('aa11bb22', 2)
        assert not s.book.linked(A, B) and s.book.direct(B)


class TestSolving:
    def test_a_one_byte_path_is_named_by_its_links(self):
        s = solver()
        s.learn('aa11bb22cc33', 2)
        hops = s.solve('aabbcc', 1)
        assert [h['how'] for h in hops] == ['linked'] * 3
        assert [h['name'] for h in hops] == ['Tor Relay', 'Moor Top', 'Quay Node']
        assert hops[0]['node_id'] == f'mc:{A}' and (hops[0]['lat'], hops[0]['lon']) == (50.50, -4.00)
        assert hops[0]['candidates'] == 2                    # how many known nodes share the byte

    def test_nothing_is_named_without_a_link(self):
        # The nearest node that shares the byte is right about one time in three: not good enough.
        hops = solver().solve('aabbcc', 1, station=(50.7, -3.5))
        assert [h['how'] for h in hops] == ['unknown'] * 3
        assert all(h['name'] is None and h['node_id'] is None and h['lat'] is None for h in hops)

    def test_a_hop_beside_an_unknown_one_needs_its_other_neighbour(self):
        s = solver()
        s.learn('aa11bb22cc33', 2)
        hops = s.solve('aaeecc', 1)                           # nobody known starts ee
        assert [h['how'] for h in hops] == ['unknown', 'unknown', 'linked']      # cc is heard directly
        assert hops[1]['candidates'] == 0

    def test_a_hop_the_packet_names_outright_needs_no_link(self):
        hops = solver().solve('aa11dd44', 2)
        assert [h['how'] for h in hops] == ['certain', 'certain']
        assert hops[1]['name'] == 'No Position' and hops[1]['lat'] is None

    def test_an_unknown_hop_offers_the_repeaters_it_could_be_and_picks_none(self):
        s = PathSolver(nodes=lambda: NODES + [_node('bb55', 'Other Moor', 50.61, -3.81)])
        s.learn('aa11bb22', 2)
        s.learn('bb55cc33', 2)
        hop = s.solve('bb', 1)[0]                             # bb22 is heard directly; bb55 is not
        assert hop['how'] == 'linked' and hop['name'] == 'Moor Top'
        lone = s.solve('eebbee', 1)[1]
        assert lone['how'] == 'unknown' and lone['name'] is None
        assert sorted(lone['candidate_names']) == ['Moor Top', 'Other Moor']

    def test_not_a_path(self):
        assert solver().solve('xyz', 1) == [] and solver().solve('', 1) == []
