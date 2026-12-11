"""Counting the packets each trunk between repeaters carries."""

from meshconsole.backbone import BUCKET, KEEP, Backbone
from meshconsole.path_solver import STATION, PathSolver

A, B, C = 'aa1100000000', 'bb2200000000', 'cc3300000000'
NODES = [{'full_key': k.ljust(64, '0'), 'name': n, 'lat': 50.0 + i, 'lon': -4.0, 'has_gps': True}
         for i, (k, n) in enumerate(((A, 'Tor Relay'), (B, 'Moor Top'), (C, 'Quay Node')))]


class Clock:
    def __init__(self, now=1_800_000_000.0):
        self.now = now

    def __call__(self):
        return self.now


def meter(clock=None):
    return Backbone(PathSolver(nodes=lambda: NODES), clock or Clock())


def heard(path='aa11bb22cc33', packet=None, **more):
    raw = {'path': path, 'path_hash_size': 2, **more}
    if packet is not None:
        raw['pkt_hash'] = packet
    return raw


class TestCounting:
    def test_a_packet_is_counted_on_every_trunk_it_crossed(self):
        m = meter()
        assert m.record(heard()) == [(A, B), (B, C), (C, STATION)]
        snap = m.snapshot(1)
        assert {(t['a'], t['b']): t['packets'] for t in snap['trunks']} == {(A, B): 1, (B, C): 1, (C, STATION): 1}
        assert snap['packets'] == 1 and snap['relays'][B]['packets'] == 1

    def test_a_copy_by_another_last_hop_counts_only_where_it_is_new(self):
        m = meter()
        m.record(heard('aa11bb22cc33', packet=7))
        assert m.record(heard('aa11bb22', packet=7)) == [(B, STATION)]      # A to B is the same hand-off
        snap = m.snapshot(1)
        assert snap['packets'] == 1
        assert {(t['a'], t['b']): t['packets'] for t in snap['trunks']}[(A, B)] == 1
        assert m.record(heard('aa11bb22', packet=8)) == [(A, B), (B, STATION)]

    def test_a_hop_nobody_can_name_counts_for_nothing(self):
        m = meter()
        assert m.record(heard('aa11ee99cc33')) == [(C, STATION)]             # ee99 is no known node
        assert set(m.snapshot(1)['relays']) == {A, C}

    def test_what_is_not_a_travelled_path_is_left_alone(self):
        m = meter()
        assert m.record(heard(route_typename='DIRECT')) == []
        assert m.record({'path': ''}) == [] and m.record(None) == [] and m.record({'path': 'zz'}) == []
        assert m.snapshot(24)['packets'] == 0

    def test_both_ways_are_one_trunk_named_for_the_busier(self):
        m = meter()
        for n in range(3):
            m.record(heard('aa11bb22', packet=n))
        m.record(heard('bb22aa11', packet=9))
        (trunk,) = [t for t in m.snapshot(1)['trunks'] if STATION not in (t['a'], t['b'])]
        assert (trunk['a'], trunk['b'], trunk['ab'], trunk['ba'], trunk['packets']) == (A, B, 3, 1, 4)

    def test_busiest_first(self):
        m = meter()
        for n in range(3):
            m.record(heard('bb22cc33', packet=n))
        m.record(heard('aa11cc33', packet=9))
        assert [(t['a'], t['b']) for t in m.snapshot(1)['trunks']][:2] == [(C, STATION), (B, C)]


class TestTime:
    def test_a_window_holds_only_what_fell_in_it(self):
        clock = Clock()
        m = meter(clock)
        m.record(heard(packet=1), when=clock.now - 5 * 3600)
        m.record(heard(packet=2), when=clock.now - 60)
        assert m.snapshot(1)['packets'] == 1 and m.snapshot(6)['packets'] == 2
        day = m.snapshot(24, points=24)
        assert len(day['series']) == 24 and day['point_seconds'] == 3600 and sum(day['series']) == 2
        assert all(len(t['series']) == 24 and sum(t['series']) == 2 for t in day['trunks'])
        assert day['series'][-1] == 1

    def test_a_day_is_all_that_is_kept(self):
        clock = Clock()
        m = meter(clock)
        assert m.record(heard(packet=1), when=clock.now - BUCKET * (KEEP + 2)) == []
        m.record(heard(packet=2))
        clock.now += BUCKET * (KEEP + 1)
        m.record(heard('bb22cc33', packet=3))
        snap = m.snapshot(24)
        assert snap['packets'] == 1 and (A, B) not in {(t['a'], t['b']) for t in snap['trunks']}
        assert A not in m._relays and (A, B) not in m._last

    def test_history_is_read_with_its_own_times_and_marks_the_meter_ready(self):
        clock = Clock()
        m = meter(clock)
        assert m.ready is False
        m.record(heard(packet=5))                                            # live, while history is read
        read = m.backfill([(clock.now - 7200, heard(packet=5)), (clock.now - 7100, heard('bb22cc33', packet=6)),
                           (clock.now - 7000, heard('bb22cc33', packet=6))])
        assert read == 3 and m.ready is True
        assert m.snapshot(1)['packets'] == 1 and m.snapshot(6)['packets'] == 3
