"""Naming the repeaters on a MeshCore path from steps counted on fully named paths."""

from meshconsole.path_solver import (
    STATION, SURE, LinkBook, PathSolver, is_travelled, path_hash_size, split_path)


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


class TestIsTravelled:
    def test_a_flooded_packet_carries_where_it_has_been(self):
        assert all(is_travelled(r) for r in ({'route_typename': 'FLOOD'}, {'route_typename': 'TC_FLOOD'}, {}, None))

    def test_a_directly_routed_one_carries_what_is_still_ahead(self):
        assert not is_travelled({'route_typename': 'DIRECT'}) and not is_travelled({'route_typename': 'tc_direct'})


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
        assert len(book) == 3

    def test_nothing_is_written_while_stored_history_is_being_read(self, tmp_db):
        book = LinkBook(tmp_db)
        book.holding = True
        for n in range(LinkBook._FLUSH_AT + 5):
            book.learn([f'{n:012x}', B])
        book.flush()
        assert tmp_db.load_path_steps() == [] and book.count(f'{3:012x}', B) == 1     # learned, not yet stored
        book.holding = False
        book.flush()
        assert len(tmp_db.load_path_steps()) == LinkBook._FLUSH_AT + 6                # each step, and B heard direct

    def test_a_step_is_counted_with_its_direction(self):
        book = LinkBook()
        for _ in range(3):
            book.learn([A, B, C])
        book.learn([B, A])
        assert (book.count(A, B), book.count(B, A), book.count(B, C), book.count(C, B)) == (3, 1, 3, 0)
        assert book.into(B) == 3 and book.into(STATION) == 4
        assert sorted(book.steps()) == sorted([(A, B, 3), (B, C, 3), (C, STATION, 3), (B, A, 1), (A, STATION, 1)])

    def test_a_busy_repeater_has_a_bigger_share_and_fewer_surprises(self):
        book = LinkBook()
        for _ in range(40):
            book.learn([B, C])
        book.learn([A, C])
        assert book.share(C) > book.share(B) > book.share(A) > 0
        assert book.share('never seen') > 0                    # small, never nothing
        assert book.novel(C) < book.novel('never seen')        # a well known node rarely has a new neighbour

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
        assert again.count(A, B) == 2 and again.count(B, A) == 0
        assert (again.share(A), again.novel(B)) == (book.share(A), book.novel(B))
        assert dict(((a, b), n) for a, b, n in tmp_db.load_path_steps())[(A, B)] == 2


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
        # A node that merely shares the byte, however near, is a guess.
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
        for _ in range(10):
            s.learn('aa11bb22', 2)
        s.learn('bb55cc33', 2)
        hop = s.solve('bb', 1)[0]                             # bb22 is heard directly; bb55 is not
        assert hop['how'] == 'linked' and hop['name'] == 'Moor Top'
        lone = s.solve('eebbee', 1)[1]
        assert lone['how'] == 'unknown' and lone['name'] is None
        assert sorted(lone['candidate_names']) == ['Moor Top', 'Other Moor']

    def test_two_repeaters_sharing_a_byte_are_told_apart_by_how_often_each_is_seen_there(self):
        twin = 'bb5500000000'
        s = PathSolver(nodes=lambda: NODES + [_node('bb55', 'Other Moor', 50.61, -3.81)])
        for _ in range(60):
            s.book.learn([A, B, C])                           # Moor Top carries this route
        s.book.learn([A, twin, C])                            # Other Moor did, once
        hop = s.solve('aabbcc', 1)[1]
        assert (hop['how'], hop['name']) == ('linked', 'Moor Top')

    def test_when_it_is_not_clear_which_of_two_it_was_neither_is_named(self):
        twin = 'bb5500000000'
        s = PathSolver(nodes=lambda: NODES + [_node('bb55', 'Other Moor', 50.61, -3.81)])
        for _ in range(6):
            s.book.learn([A, B, C])
            s.book.learn([A, twin, C])
        hops = s.solve('aabbcc', 1)
        assert [h['how'] for h in hops] == ['linked', 'unknown', 'linked']
        assert hops[1]['name'] is None and sorted(hops[1]['candidate_names']) == ['Moor Top', 'Other Moor']

    def test_a_link_seen_once_in_a_thousand_is_not_enough(self):
        # Quay Node is fed by Moor Top nearly always.  Tor Relay was seen
        # handing to it once: a packet through 'aa' then Quay Node is far more
        # likely to have come through somebody unseen whose key starts 'aa'.
        s = solver()
        for _ in range(1000):
            s.book.learn([B, C])
        s.book.learn([A, C])
        hops = s.solve('aacc', 1)
        assert [h['how'] for h in hops] == ['unknown', 'linked']
        assert SURE >= 0.9

    def test_a_long_hash_two_nodes_share_is_settled_the_same_way(self):
        s = PathSolver(nodes=lambda: NODES + [_node('aa11ff', 'Twin Of Tor')])
        for _ in range(20):
            s.book.learn([A, B])
        hops = s.solve('aa11bb22', 2)                         # aa11 is Tor Relay or its twin
        assert [(h['how'], h['name']) for h in hops] == [('linked', 'Tor Relay'), ('certain', 'Moor Top')]
        assert hops[0]['candidates'] == 2

    def test_not_a_path(self):
        assert solver().solve('xyz', 1) == [] and solver().solve('', 1) == []


class TestRememberedAnswers:
    """A path is worked out once however often it is drawn."""

    def _taught(self, clock):
        s = PathSolver(nodes=lambda: NODES, clock=clock)
        for _ in range(6):
            s.learn('aa11bb22cc33', 2)
        return s

    def test_the_keys_of_the_named_hops_and_none_for_the_rest(self):
        s = self._taught(lambda: 1000.0)
        assert s.named_keys('aabbcc', 1) == (A, B, C)
        assert s.named_keys('aa11dd44', 2) == (A, 'dd4400000000')
        # No known repeater answers to 'ee', so nothing stands beside 'aa' to confirm it.
        assert s.named_keys('aaeecc', 1) == (None, None, C)
        assert s.named_keys('', 1) == ()

    def test_an_answer_is_used_again_for_a_day_and_then_worked_out_afresh(self):
        now = [1000.0]
        s = self._taught(lambda: now[0])
        asked = []
        solve = s.solve
        s.solve = lambda *a, **k: (asked.append(a), solve(*a, **k))[1]
        first = s.named_keys('aabbcc', 1)
        now[0] += PathSolver.REMEMBER_SECONDS - 1
        assert s.named_keys('aabbcc', 1) is first and len(asked) == 1
        now[0] += 2
        assert s.named_keys('aabbcc', 1) == first and len(asked) == 2
        assert s.named_keys('aabbcc', 2) != first and len(asked) == 3          # another width is another path

    def test_only_so_many_are_kept_the_least_used_going_first(self):
        s = self._taught(lambda: 1000.0)
        s.REMEMBER = 3
        for path in ('aa', 'bb', 'cc'):
            s.named_keys(path, 1)
        s.named_keys('aa', 1)                                                  # used again: kept
        s.named_keys('aabb', 1)
        assert list(s._named) == [('cc', 1), ('aa', 1), ('aabb', 1)]

    def test_who_is_at_a_key_is_read_fresh(self):
        nodes = [dict(n) for n in NODES]
        s = PathSolver(nodes=lambda: nodes, clock=lambda: 1000.0)
        for _ in range(6):
            s.learn('aa11bb22cc33', 2)
        assert s.named_keys('aabbcc', 1) == (A, B, C)
        nodes[0]['name'], nodes[0]['lat'] = 'Tor Relay (moved)', 50.9
        s.refresh()
        assert s.named_keys('aabbcc', 1) == (A, B, C)
        assert s.node(A)['name'] == 'Tor Relay (moved)' and s.position(A) == (50.9, -4.0)

    def test_a_position_that_is_not_one_is_no_position(self):
        nodes = [_node('aa11', 'Tor Relay', 959.7, -4.0), _node('bb22', 'Moor Top', 0.0, 0.0),
                 _node('cc33', 'Quay Node', 50.7, -3.6)]
        s = PathSolver(nodes=lambda: nodes)
        assert s.position(A) is None and s.position(B) is None and s.position(C) == (50.7, -3.6)
