"""Where a trail may be drawn: positions that are positions, within radio's reach."""

from meshconsole.placement import REACH_KM, distance_km, place, reach_km, usable, within_reach
from meshconsole.sse import build_trail

EXETER, TAUNTON, BRISTOL, BATH = (50.72, -3.53), (51.02, -3.10), (51.45, -2.59), (51.38, -2.36)
NORTH_SEA = (61.3, -0.5)                 # open water, some 1,200 km from the others
ARCTIC = (83.6, -31.0)


class TestUsable:
    def test_a_place_on_the_earth(self):
        assert usable(50.72, -3.53) and usable(-33.9, 151.2) and usable(0.0, 12.5) and usable(61.3, -0.5)

    def test_not_a_place(self):
        assert not usable(959.7, -3.5) and not usable(51.0, 1749.2) and not usable(-741.5, 0.3)
        assert not usable(0, 0) and not usable(0.0, -0.0) and not usable(0.004, 0.003)     # "no position"
        assert not usable(None, -3.5) and not usable('50.7', '-3.5') and not usable(True, 1)
        assert not usable(float('nan'), 1.0)


class TestWithinReach:
    def test_points_a_hop_apart_within_reach_are_all_kept(self):
        assert within_reach([EXETER, TAUNTON, BRISTOL, BATH]) == [True] * 4
        assert within_reach([]) == [] and within_reach([None, None]) == [False, False]

    def test_one_stray_position_costs_only_itself(self):
        keep = within_reach([EXETER, TAUNTON, NORTH_SEA, BRISTOL, BATH])
        assert keep == [True, True, False, True, True]

    def test_the_piece_that_ends_at_the_station_is_the_one_kept(self):
        # Without the station the two far points outnumber the one near it.
        points = [NORTH_SEA, (61.2, -0.9), EXETER]
        assert within_reach(points) == [True, True, False]
        assert within_reach(points, fixed_last=True) == [False, False, True]

    def test_of_two_pieces_as_long_the_later_is_kept(self):
        assert within_reach([NORTH_SEA, EXETER]) == [False, True]

    def test_reach_grows_with_the_hops_between_but_not_by_much(self):
        assert reach_km(1) == REACH_KM == 400 and reach_km(2) == 500 and reach_km(14) == 1700
        far = (54.6, -3.1)                                   # 435 km north of Exeter
        assert distance_km(EXETER, far) > REACH_KM
        assert within_reach([far, EXETER]) == [False, True]              # one hop: too far
        assert within_reach([far, None, EXETER]) == [True, False, True]  # two hops: possible

    def test_a_sender_further_than_its_hops_allow_is_dropped(self):
        assert within_reach([ARCTIC, None, None, TAUNTON, EXETER], fixed_last=True) == [False, False, False, True, True]
        # An ordinary path of fourteen hops does not make the Arctic reachable either.
        long_way = [ARCTIC] + [None] * 12 + [TAUNTON, EXETER]
        assert within_reach(long_way, fixed_last=True)[0] is False


class _Solver:
    """Names the hops it is told to, where it is told they are."""

    def __init__(self, hops, nodes=None):
        self.hops = hops
        self.known = {key: {'key': key, 'name': f'Node {key[:2]}', 'pos': at} for key, at in (nodes or {}).items()}
        for hop in hops:
            if hop['name']:
                self.known[hop['key']] = {'key': hop['key'], 'name': hop['name'], 'pos': hop['at']}

    def named_keys(self, path_hex, size=1):
        return tuple(hop['key'] if hop['name'] else None for hop in self.hops)

    def node(self, key):
        return self.known.get(key)

    def position(self, key):
        return (self.known.get(key) or {}).get('pos')


def _hop(hash_, name=None, at=None):
    return {'key': f'{hash_}0000000000', 'name': name, 'at': at}


class TestPlace:
    def test_only_a_named_hop_is_placed(self):
        solver = _Solver([_hop('aa', 'Tor Relay', TAUNTON), _hop('bb'), _hop('cc', 'Quay Node', EXETER)])
        hops, sender = place(solver, 'aabbcc')
        assert [(h['hash'], h['name'], h['lat']) for h in hops] == [
            ('aa', 'Tor Relay', TAUNTON[0]), ('bb', None, None), ('cc', 'Quay Node', EXETER[0])]
        assert sender is None

    def test_a_named_hop_somewhere_radio_cannot_reach_keeps_its_name_and_loses_its_place(self):
        solver = _Solver([_hop('aa', 'Tor Relay', TAUNTON), _hop('bb', 'Far Flung', NORTH_SEA),
                          _hop('cc', 'Quay Node', EXETER)])
        hops, _ = place(solver, 'aabbcc', station=EXETER)
        assert [(h['name'], h['lat']) for h in hops] == [
            ('Tor Relay', TAUNTON[0]), ('Far Flung', None), ('Quay Node', EXETER[0])]

    def test_a_sender_is_placed_where_its_packet_could_have_come_from(self):
        solver = _Solver([_hop('aa', 'Tor Relay', TAUNTON)], {'111111111111': BRISTOL, '222222222222': ARCTIC,
                                                               '333333333333': (959.7, -3.5)})
        assert place(solver, 'aa', sender_key='111111111111', station=EXETER)[1] == BRISTOL
        assert place(solver, 'aa', sender_key='222222222222', station=EXETER)[1] is None
        assert place(solver, 'aa', sender_key='333333333333', station=EXETER)[1] is None
        assert place(solver, 'aa', sender_key='444444444444', station=EXETER)[1] is None      # nobody we know

    def test_hops_still_ahead_of_a_packet_are_not_a_trail(self):
        solver = _Solver([_hop('aa', 'Tor Relay', TAUNTON)], {'111111111111': BRISTOL})
        hops, sender = place(solver, 'aa', sender_key='111111111111', station=EXETER, travelled=False)
        assert hops == [] and sender == BRISTOL

    def test_a_solver_that_fails_places_nothing(self):
        class Broken(_Solver):
            def named_keys(self, path_hex, size=1):
                raise RuntimeError('no')
        assert place(Broken([]), 'aabb') == ([], None)


class TestLiveTrail:
    """What the map draws as a packet arrives."""

    def _packet(self, **raw):
        return {'backend': 'meshcore', 'from_id': 'mc:111111111111', 'raw_packet': {'path_hash_size': 1, **raw}}

    def test_sender_then_hops_with_a_place_only_where_one_is_known(self):
        solver = _Solver([_hop('aa', 'Tor Relay', TAUNTON), _hop('bb'), _hop('cc', 'Quay Node', EXETER)],
                         {'111111111111': BRISTOL})
        assert build_trail(self._packet(path='aabbcc'), solver) == [
            {'name': 'Node 11', 'lat': BRISTOL[0], 'lon': BRISTOL[1]},
            {'name': 'Tor Relay', 'lat': TAUNTON[0], 'lon': TAUNTON[1]},
            {'name': 'bb', 'lat': None, 'lon': None},
            {'name': 'Quay Node', 'lat': EXETER[0], 'lon': EXETER[1]}]

    def test_a_position_out_of_reach_is_not_drawn_to(self):
        solver = _Solver([_hop('aa', 'Tor Relay', TAUNTON), _hop('bb', 'Far Flung', NORTH_SEA),
                          _hop('cc', 'Quay Node', EXETER)], {'111111111111': ARCTIC})
        trail = build_trail(self._packet(path='aabbcc'), solver)
        assert [(p['name'], p['lat']) for p in trail] == [
            ('Tor Relay', TAUNTON[0]), ('Far Flung', None), ('Quay Node', EXETER[0])]

    def test_nothing_for_other_networks_or_a_packet_with_nothing_to_place(self):
        solver = _Solver([], {})
        assert build_trail({'backend': 'meshtastic', 'from_id': '!11112222', 'raw_packet': {}}, solver) == []
        assert build_trail({'backend': 'meshcore', 'from_id': 'Dad', 'raw_packet': {}}, solver) == []
        assert build_trail({'backend': 'meshcore', 'from_id': 'mc:mesh', 'raw_packet': 'not a dict'}, solver) == []

    def test_a_direct_routed_packet_draws_no_hops(self):
        solver = _Solver([_hop('aa', 'Tor Relay', TAUNTON)], {'111111111111': BRISTOL})
        trail = build_trail(self._packet(path='aa', route_typename='DIRECT'), solver)
        assert trail == [{'name': 'Node 11', 'lat': BRISTOL[0], 'lon': BRISTOL[1]}]
