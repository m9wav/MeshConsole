"""Which nodes have gone quiet: silent for longer than is normal for them."""

import os
import shutil
import subprocess
from datetime import datetime, timedelta

import pytest

from meshconsole.database import DatabaseHandler
from meshconsole.devices import HotplugScanner
from meshconsole.core import MeshtasticTool
from meshconsole.models import BackendType, UnifiedPacket
from meshconsole.quiet import (
    BACK_HOURS, FLOOR_HOURS, LISTENING, NAMED, OWN, SOLVED, Sightings, clock_of, days_kept, hour_of, is_node,
    judge, listening, normal_at, passing_less, stamp_of, survey)
from tests.test_orchestrator import AUTO_CONFIG, add_fake, clean_env, write_config  # noqa: F401  (clean_env is a fixture)
from tests.test_path_solver import A, B, C, solver
from tests.test_web import _packet, _ts, make

NOW = 500000                                            # an hour, as the table counts them
always = clock_of(list(range(NOW - 100 * 24, NOW + 1)))  # a station that never stopped listening


def hourly(last, days=30):
    """Heard in every hour of ``days`` days, the last of them ``last``."""
    return list(range(last - days * 24 + 1, last + 1))


def daytime(last_day, days=30):
    """Heard from 08:00 to 20:00 each day, twelve hours' silence every night."""
    first = (last_day - days + 1) * 24
    return [first + d * 24 + h for d in range(days) for h in range(8, 21)]


def rows(node_id, hours, how=OWN):
    return [(node_id, h, how) for h in hours]


def marks(network, hours):
    return [(LISTENING + network, h, OWN) for h in hours]


# ── When the station was listening ────────────────────────────────

class TestListening:
    def test_the_hours_it_marked_itself(self):
        assert listening([7, 5, 6, 6], []) == [5, 6, 7]

    def test_before_any_mark_the_hours_it_heard_the_network_with_short_gaps_filled(self):
        # Two hours apart: listening throughout.  Eighteen apart: it may have been off.
        assert listening([], [10, 12, 30], fill=12) == [10, 11, 12, 30]

    def test_what_was_heard_joins_on_to_the_first_mark(self):
        assert listening([20, 21], [10, 15], fill=12) == list(range(10, 22))
        assert listening([40, 41], [10, 15], fill=12) == [10, 11, 12, 13, 14, 15, 40, 41]

    def test_once_it_marks_itself_only_the_marks_count(self):
        # Heard at 25 with no mark for that hour: the marks are the record from 20 on.
        assert listening([20], [19, 25], fill=12) == [19, 20]

    def test_time_is_the_listening_hours_between_two_hours(self):
        tick = clock_of([1, 2, 3, 50, 51])
        assert tick(51) - tick(3) == 2 and tick(40) - tick(3) == 0 and tick(0) == 0


# ── A node's normal ───────────────────────────────────────────────

class TestNormal:
    def test_a_node_heard_every_hour(self):
        hours = hourly(NOW)
        found = normal_at(hours, len(hours) - 1, always)
        assert found['longest'] == 1 and found['limit'] == FLOOR_HOURS and found['heard'] == 720
        assert found['days'] in (30, 31)

    def test_a_node_heard_by_day_only_has_its_nights_as_normal(self):
        hours = daytime(NOW // 24)
        found = normal_at(hours, len(hours) - 1, always)
        assert found['longest'] == 12 and found['limit'] == 24

    def test_heard_on_too_few_days_there_is_no_normal(self):
        hours = [NOW - 48 + h for h in range(40)]                   # forty hours, all on three days
        assert normal_at(hours, len(hours) - 1, always) is None

    def test_heard_in_too_few_hours_there_is_no_normal(self):
        hours = [NOW - d * 72 for d in range(9, -1, -1)]            # an announcement every three days and nothing else
        assert normal_at(hours, len(hours) - 1, always) is None

    def test_only_the_month_before_counts(self):
        hours = hourly(NOW - 50 * 24, days=20) + hourly(NOW)        # ten days away, well over a month ago
        found = normal_at(hours, len(hours) - 1, always)
        assert found['longest'] == 1

    def test_a_silence_while_the_station_was_off_is_not_the_nodes(self):
        hours = hourly(NOW - 100, days=20) + hourly(NOW, days=2)    # fifty-three hours between the two runs
        off = clock_of(sorted(set(range(NOW - 100 * 24, NOW + 1)) - set(range(NOW - 99, NOW - 47))))
        assert normal_at(hours, len(hours) - 1, always)['longest'] == 53
        assert normal_at(hours, len(hours) - 1, off)['longest'] == 1


# ── Quiet, and back ───────────────────────────────────────────────

class TestJudge:
    def test_quiet_after_twice_its_longest_silence_and_never_before_twelve_hours(self):
        hours = hourly(NOW - 12)
        assert judge(hours, NOW, always)['quiet'] is False
        found = judge(hours, NOW + 1, clock_of(list(range(NOW - 100 * 24, NOW + 2))))
        assert found['quiet'] is True and found['silent'] == 13 and found['last'] == NOW - 12

    def test_a_node_with_long_gaps_of_its_own_is_given_longer(self):
        hours = daytime(NOW // 24 - 1)                      # last heard at 20:00 the day before
        last = hours[-1]
        tick = clock_of(list(range(last - 100 * 24, last + 100)))
        assert judge(hours, last + 24, tick)['quiet'] is False
        assert judge(hours, last + 25, tick)['quiet'] is True

    def test_a_node_with_no_pattern_is_never_judged(self):
        assert judge([NOW - 400, NOW - 300], NOW, always) is None
        assert judge([], NOW, always) is None

    def test_a_station_that_was_off_does_not_come_back_to_find_everything_quiet(self):
        hours = hourly(NOW - 80)                            # heard until the station went off
        off = clock_of(list(range(NOW - 100 * 24, NOW - 79)) + list(range(NOW - 7, NOW + 1)))
        found = judge(hours, NOW, off)
        assert found['silent'] == 8 and found['quiet'] is False
        assert judge(hours, NOW, always)['quiet'] is True    # had it been listening, that would be quiet

    def test_heard_again_after_such_a_silence_it_is_back(self):
        hours = hourly(NOW - 45) + [NOW - 5, NOW - 4]
        found = judge(hours, NOW, always)
        assert found['quiet'] is False and found['back'] == NOW - 5 and found['away'] == 40
        assert found['since'] == NOW - 45 and found['longest'] == 1

    def test_and_is_shown_as_back_for_two_days_only(self):
        back = NOW - BACK_HOURS - 1
        hours = hourly(back - 40) + list(range(back, NOW + 1))
        assert 'back' not in judge(hours, NOW, always)

    def test_an_ordinary_gap_is_not_coming_back(self):
        hours = daytime(NOW // 24)
        assert 'back' not in judge(hours, hours[-1] + 1, always)


# ── The survey of every node ──────────────────────────────────────

class TestSurvey:
    BUSY, PART, GONE, LOCAL = 'mc:aaaa00000001', 'mc:aaaa00000002', 'mc:aaaa00000003', 'mc:aaaa00000009'

    def _mesh(self):
        """A station that listened throughout; nodes silent for forty hours."""
        last = NOW - 40
        return (marks('meshcore', range(NOW - 70 * 24, NOW + 1))
                + rows(self.BUSY, hourly(last))
                + rows(self.PART, [h for h in hourly(last) if h % 24 in (9, 10, 11)])
                + rows('!bbbb0001', hourly(NOW))
                + rows(self.LOCAL, hourly(last)))

    def test_the_nodes_heard_most_come_first(self):
        found = survey(self._mesh(), now=NOW * 3600, skip=[self.LOCAL])
        assert [e['id'] for e in found['quiet']] == [self.BUSY, self.PART]
        busy = found['quiet'][0]
        assert busy['silent_hours'] == 40 and busy['longest_hours'] == 1 and busy['limit_hours'] == 12
        assert busy['hours_a_day'] == 24.0 and busy['last_heard'] == stamp_of(NOW - 40)
        assert busy['network'] == 'meshcore' and busy['own_hours'] == 720 and busy['relay_hours'] == 0
        assert found['quiet'][1]['hours_a_day'] == 3.1       # three hours of each day, first to last
        assert found['judged'] == {'meshcore': 2, 'meshtastic': 1} and found['back'] == []

    def test_a_repeater_that_is_passing_packets_on_is_not_quiet(self):
        # Its own announcement was last heard twenty days ago; routes ran through it an hour ago.
        relay = 'mc:cccc00000001'
        mesh = (marks('meshcore', range(NOW - 70 * 24, NOW + 1))
                + rows(relay, [NOW - 20 * 24 - d * 72 for d in range(8)])
                + rows(relay, hourly(NOW - 1), SOLVED))
        found = survey(mesh, now=NOW * 3600)
        assert found['quiet'] == [] and found['judged']['meshcore'] == 1
        # The same repeater with the relaying stopped two days ago is.
        mesh = [r for r in mesh if not (r[0] == relay and r[1] > NOW - 48)]
        quiet = survey(mesh, now=NOW * 3600)['quiet']
        assert [e['id'] for e in quiet] == [relay]
        assert quiet[0]['relay_hours'] > 600 and quiet[0]['own_hours'] <= 8

    def test_a_node_silent_for_longer_than_nodes_are_kept_has_gone(self):
        mesh = marks('meshcore', range(NOW - 70 * 24, NOW + 1)) + rows(self.GONE, hourly(NOW - 31 * 24))
        assert survey(mesh, now=NOW * 3600, keep_days=30)['quiet'] == []
        assert [e['id'] for e in survey(mesh, now=NOW * 3600, keep_days=60)['quiet']] == [self.GONE]

    def test_heard_some_other_way_it_is_not_quiet(self):
        found = survey(self._mesh(), now=NOW * 3600, skip=[self.LOCAL], also={self.BUSY: NOW - 2})
        assert [e['id'] for e in found['quiet']] == [self.PART]

    def test_what_is_not_a_node_is_left_out(self):
        mesh = self._mesh() + rows('mc:1234', hourly(NOW - 40)) + rows('mc:000000000042', hourly(NOW - 40))
        assert len(survey(mesh, now=NOW * 3600, skip=[self.LOCAL])['quiet']) == 2

    def test_hours_still_to_come_are_not_read(self):
        found = survey(self._mesh(), now=(NOW - 41) * 3600, skip=[self.LOCAL])
        assert found['quiet'] == []

    def test_the_time_the_station_was_off_is_shown_apart(self):
        last = NOW - 40
        mesh = (marks('meshcore', list(range(NOW - 70 * 24, last + 1)) + list(range(NOW - 14, NOW + 1)))
                + rows(self.BUSY, hourly(last)))
        entry = survey(mesh, now=NOW * 3600)['quiet'][0]
        assert entry['silent_hours'] == 15 and entry['unheard_hours'] == 40

    def test_back_again(self):
        mesh = (marks('meshcore', range(NOW - 70 * 24, NOW + 1))
                + rows(self.BUSY, hourly(NOW - 45) + [NOW - 5, NOW - 4]))
        found = survey(mesh, now=NOW * 3600)
        assert found['quiet'] == []
        back = found['back'][0]
        assert back['id'] == self.BUSY and back['away_hours'] == 40 and back['back_at'] == stamp_of(NOW - 5)
        assert back['quiet_from'] == stamp_of(NOW - 45) and back['hours_a_day'] == 24.0

    def test_many_going_quiet_together_is_said(self):
        mesh = marks('meshcore', range(NOW - 70 * 24, NOW + 1)) + marks('meshtastic', range(NOW - 70 * 24, NOW + 1))
        for i in range(9):                                          # nine last heard within three hours
            mesh += rows(f'mc:dddd0000000{i}', hourly(NOW - 30 - i % 3))
        for i in range(3):                                          # three at other times
            mesh += rows(f'mc:eeee0000000{i}', hourly(NOW - 100 - 60 * i))
        mesh += rows('!ffff0001', hourly(NOW - 200))
        found = survey(mesh, now=NOW * 3600)
        assert len(found['quiet']) == 13
        assert found['together'] == [{'count': 9, 'from': stamp_of(NOW - 32), 'to': stamp_of(NOW - 29), 'network': 'meshcore'}]

    def test_a_few_at_once_is_not_an_event(self):
        mesh = marks('meshcore', range(NOW - 70 * 24, NOW + 1))
        for i in range(7):
            mesh += rows(f'mc:dddd0000000{i}', hourly(NOW - 30))
        assert survey(mesh, now=NOW * 3600)['together'] == []


# ── Still heard, but passing far fewer packets on ─────────────────

def passing(last_day, days=40, hours=range(24)):
    """Heard passing packets on in ``hours`` of each of ``days`` days, the last of them ``last_day`` days before NOW."""
    return sorted(NOW - (last_day + d) * 24 - h for d in range(days) for h in hours)


class TestPassingLess:
    def test_a_repeater_that_passes_packets_on_as_ever(self):
        assert passing_less(passing(0), NOW, always) is None

    def test_one_that_has_all_but_stopped(self):
        relayed = sorted(passing(1) + [NOW - 5])                     # every hour for forty days, then one hour in the last day
        assert passing_less(relayed, NOW, always) == {'days': 1, 'hours': 1, 'before': 24}

    def test_it_is_under_a_third_of_what_it_did_or_it_is_not_said(self):
        seven = sorted(passing(1) + [NOW - h for h in range(7)])
        eight = sorted(passing(1) + [NOW - h for h in range(8)])
        assert passing_less(seven, NOW, always)['hours'] == 7
        assert passing_less(eight, NOW, always) is None

    def test_how_many_days_it_has_been_so(self):
        relayed = sorted(passing(4) + [NOW - 30, NOW - 60, NOW - 80])
        assert passing_less(relayed, NOW, always) == {'days': 4, 'hours': 0, 'before': 24}

    def test_its_normal_is_the_month_before_the_fall_not_the_fall_itself(self):
        # Ten days on, the days of the fall are a third of its month; it is still held to the month before them.
        relayed = sorted(passing(10) + [NOW - d * 24 - 3 for d in range(10)])
        assert passing_less(relayed, NOW, always) == {'days': 10, 'hours': 1, 'before': 24}

    def test_after_the_stations_period_that_is_what_is_normal_for_it_now(self):
        relayed = passing(10)
        assert passing_less(relayed, NOW, always, most_days=30)['days'] == 10
        assert passing_less(relayed, NOW, always, most_days=9) is None

    def test_one_bad_day_before_is_forgiven_and_two_are_its_pattern(self):
        one = sorted(set(passing(1)) - {NOW - 10 * 24 - h for h in range(24)})
        two = sorted(set(one) - {NOW - 20 * 24 - h for h in range(24)})
        assert passing_less(one, NOW, always) == {'days': 1, 'hours': 0, 'before': 24}
        assert passing_less(two, NOW, always) is None

    def test_a_repeater_that_never_passed_much_on_has_no_such_normal(self):
        relayed = passing(1, hours=range(17))                        # seventeen hours of every day
        assert passing_less(relayed, NOW, always) is None
        assert passing_less(passing(1, hours=range(18)), NOW, always) == {'days': 1, 'hours': 0, 'before': 18}

    def test_a_repeater_not_there_through_the_month_before_has_no_normal(self):
        assert passing_less(passing(1, days=28), NOW, always) is None
        assert passing_less(passing(1, days=29), NOW, always)['before'] == 24      # the one day forgiven

    def test_a_new_station_goes_by_the_days_it_has(self):
        fortnight = clock_of(list(range(NOW - 14 * 24 + 1, NOW + 1)))
        longer = clock_of(list(range(NOW - 16 * 24 + 1, NOW + 1)))
        assert passing_less(passing(1), NOW, fortnight) is None
        assert passing_less(passing(1), NOW, longer) == {'days': 1, 'hours': 0, 'before': 24}

    def test_days_are_days_of_listening(self):
        # The station was off for the last two days by the clock: nothing has been heard to fall.
        off = clock_of(list(range(NOW - 100 * 24, NOW - 47)))
        assert passing_less(passing(2), NOW, off) is None
        assert passing_less(passing(2), NOW, always)['days'] == 2

    def test_what_is_yet_to_come_is_not_counted(self):
        assert passing_less(passing(0), NOW - 30 * 24, always) is None


class TestSurveyOfPassingLess:
    STAR, GONE, LOCAL = 'mc:5555aaaa0001', 'mc:5555aaaa0002', 'mc:5555aaaa0009'

    def _mesh(self, own_ago=2):
        """A repeater that relayed in every hour and announced itself twice a day; the relaying stopped a day and a half ago."""
        mesh = marks('meshcore', range(NOW - 70 * 24, NOW + 1))
        for node in (self.STAR, self.LOCAL):
            mesh += rows(node, hourly(NOW - 36, days=40), SOLVED)
            mesh += rows(node, [NOW - own_ago - 12 * i for i in range(80)])
        mesh += rows(self.STAR, [NOW - 20], NAMED)                   # one packet came through it since
        mesh += rows(self.LOCAL, [NOW - 20], NAMED)
        return mesh

    def test_a_repeater_still_heard_that_has_stopped_passing_packets_on(self):
        found = survey(self._mesh(), now=NOW * 3600, skip=[self.LOCAL])
        assert found['quiet'] == [] and found['back'] == []
        assert found['passing_less'] == [{
            'id': self.STAR, 'network': 'meshcore', 'passed_hours': 1, 'passed_before': 24, 'days': 1,
            'last_own': stamp_of(NOW - 2), 'last_passed': stamp_of(NOW - 20)}]

    def test_with_none_of_its_own_packets_in_the_day_it_is_not_known_to_be_there(self):
        # Silent for 26 hours but for one packet passed on: not yet quiet (its own packets were 12 hours apart), and not this either.
        found = survey(self._mesh(own_ago=26), now=NOW * 3600, skip=[self.LOCAL])
        assert found['passing_less'] == [] and found['quiet'] == []

    def test_one_that_is_quiet_is_listed_as_quiet_and_only_there(self):
        mesh = marks('meshcore', range(NOW - 70 * 24, NOW + 1)) + rows(self.GONE, hourly(NOW - 36, days=40), SOLVED | OWN)
        found = survey(mesh, now=NOW * 3600)
        assert [e['id'] for e in found['quiet']] == [self.GONE] and found['passing_less'] == []

    def test_one_just_heard_again_is_listed_as_back_and_only_there(self):
        mesh = marks('meshcore', range(NOW - 70 * 24, NOW + 1)) + rows(self.GONE, hourly(NOW - 36, days=40) + [NOW - 1], SOLVED | OWN)
        found = survey(mesh, now=NOW * 3600)
        assert [e['id'] for e in found['back']] == [self.GONE] and found['passing_less'] == []

    def test_the_one_that_passed_most_on_comes_first(self):
        lesser = 'mc:5555aaaa0003'
        mesh = self._mesh()
        mesh += rows(lesser, [h for h in hourly(NOW - 36, days=40) if h % 24 < 20], SOLVED)
        mesh += rows(lesser, [NOW - 3 - 12 * i for i in range(80)])
        found = survey(mesh, now=NOW * 3600, skip=[self.LOCAL])
        assert [(e['id'], e['passed_before']) for e in found['passing_less']] == [(self.STAR, 24), (lesser, 20)]

    def test_it_stays_listed_for_the_stations_period_and_no_longer(self):
        mesh = marks('meshcore', range(NOW - 100 * 24, NOW + 1))
        mesh += rows(self.STAR, hourly(NOW - 12 * 24, days=45), SOLVED)
        mesh += rows(self.STAR, [NOW - 2 - 12 * i for i in range(120)])
        assert survey(mesh, now=NOW * 3600, keep_days=30)['passing_less'][0]['days'] == 12
        assert survey(mesh, now=NOW * 3600, keep_days=10)['passing_less'] == []


class TestIds:
    def test_which_senders_are_nodes(self):
        assert is_node('mc:4404e7979448') and is_node('!a1b2c3d4')
        assert not is_node('mc:1234') and not is_node('mc:000000000042')        # a channel, a packet hash
        assert not is_node('^all') and not is_node('') and not is_node(None) and not is_node('Hill Top')

    def test_hours(self):
        when = datetime(2026, 12, 11, 14, 52, 22)
        assert hour_of(when.isoformat()) == int(when.timestamp() // 3600) == hour_of(when.timestamp())
        assert stamp_of(hour_of(when.isoformat())) == '2026-12-11T14:00:00'
        assert hour_of('not a time') is None and hour_of(None) is None

    def test_how_far_back_is_read(self):
        assert days_kept(30) == 60 and days_kept(90) == 120


# ── Noting the hours as packets arrive ────────────────────────────

class TestSightings:
    def test_an_hour_is_noted_once_however_many_packets(self, tmp_db):
        s = Sightings(tmp_db, clock=lambda: NOW * 3600.0)
        for _ in range(50):
            s.note_packet('mc:aaaa00000001', NOW * 3600 + 5)
        assert len(s._new) == 1
        s.flush()
        assert tmp_db.load_node_hours() == [('mc:aaaa00000001', NOW, OWN)]

    def test_every_way_it_was_heard_in_the_hour_is_kept(self, tmp_db):
        s = Sightings(tmp_db, clock=lambda: NOW * 3600.0)
        s.note_packet('mc:aaaa00000001', NOW * 3600)
        s.flush()
        s.note_relays([('aaaa00000001', True), ('bbbb00000002', False)], NOW * 3600 + 60)
        s.flush()
        assert sorted(tmp_db.load_node_hours()) == [('mc:aaaa00000001', NOW, OWN | NAMED), ('mc:bbbb00000002', NOW, SOLVED)]

    def test_what_is_not_a_node_is_not_noted(self, tmp_db):
        s = Sightings(tmp_db)
        for sender in ('mc:1234', '^all', '', None, 'Hill Top'):
            s.note_packet(sender, NOW * 3600)
        s.note_packet('mc:aaaa00000001', 'not a time')
        assert s._new == {}

    def test_it_writes_a_minute_at_a_time(self, tmp_db):
        now = [NOW * 3600.0]
        s = Sightings(tmp_db, clock=lambda: now[0])
        s.note_packet('!a1b2c3d4', now[0])
        s.flush(force=False)
        assert tmp_db.load_node_hours() == []
        now[0] += 61
        s.flush(force=False)
        assert tmp_db.load_node_hours() == [('!a1b2c3d4', NOW, OWN)]

    def test_the_survey_gets_what_has_not_been_written_too(self, tmp_db):
        s = Sightings(tmp_db, clock=lambda: NOW * 3600.0)
        s.note_packet('!a1b2c3d4', NOW * 3600)
        s.listening('meshtastic')
        assert sorted(s.rows(30)) == [('!a1b2c3d4', NOW, OWN), ('@meshtastic', NOW, OWN)]
        # ... and only as far back as a node's normal can reach.
        s.note_packet('!a1b2c3d4', (NOW - 61 * 24) * 3600)
        assert len(s.rows(30)) == 2 and len(s.rows(40)) == 3

    def test_prune_drops_stale_entries_from_the_in_memory_index(self, tmp_db):
        # _latest gains one entry per node ever heard; prune must drop the stale
        # ones so it cannot grow without limit on a busy mesh.
        s = Sightings(tmp_db, clock=lambda: NOW * 3600.0)
        s.note_packet('mc:aaaa00000001', NOW * 3600)                 # recent
        s.note_packet('mc:bbbb00000002', (NOW - 500 * 24) * 3600)    # long past
        assert set(s._latest) == {'mc:aaaa00000001', 'mc:bbbb00000002'}
        s.prune(30)
        assert set(s._latest) == {'mc:aaaa00000001'}                 # stale one dropped

    def test_how_much_stored_traffic_was_read_is_remembered(self, tmp_db):
        s = Sightings(tmp_db)
        assert s.read is None
        s.mark_read(60)
        assert s.read == 60 and Sightings(tmp_db).read == 60
        assert tmp_db.load_node_hours() == []                      # the mark is not a sighting

    def test_old_sightings_are_dropped_once_a_day(self, tmp_db):
        now = [NOW * 3600.0]
        s = Sightings(tmp_db, clock=lambda: now[0])
        s.note_packet('!a1b2c3d4', (NOW - 71 * 24) * 3600)
        s.note_packet('!a1b2c3d4', (NOW - 69 * 24) * 3600)
        s.mark_read(60)
        s.prune(30)
        assert [r[1] for r in tmp_db.load_node_hours()] == [NOW - 69 * 24]
        assert Sightings(tmp_db).read == 60
        s.note_packet('!a1b2c3d4', (NOW - 90 * 24) * 3600)
        s.flush()
        s.prune(30)                                                # not again today
        assert len(tmp_db.load_node_hours()) == 2

    def test_a_station_with_nowhere_to_keep_them_still_runs(self):
        s = Sightings(None)
        s.note_packet('!a1b2c3d4', NOW * 3600)
        s.flush()
        s.mark_read(60)
        s.prune(30)
        assert s.rows(30) == [] and s.read == 60


class TestStoredPackets:
    def test_every_row_since_with_the_path_of_a_meshcore_one(self, tmp_db):
        tmp_db.log_packet(_packet('!a1b2c3d4', '^all', 'TELEMETRY_APP', 200))
        tmp_db.log_packet(_packet('!a1b2c3d4', '^all', 'TELEMETRY_APP', 50))
        tmp_db.log_packet(_packet('mc:aaaa00000001', 'broadcast', 'NODEINFO', 40, backend='meshcore',
                                  raw={'path': 'aa11bb22', 'path_hash_size': 2}))
        upto = tmp_db.last_packet_rowid()
        tmp_db.log_packet(_packet('!a1b2c3d4', '^all', 'TELEMETRY_APP', 1))
        found = list(tmp_db.iter_packets_since(_ts(100), upto))
        assert [(backend, sender) for _, backend, sender, _ in found] == [
            ('meshtastic', '!a1b2c3d4'), ('meshcore', 'mc:aaaa00000001')]
        assert found[0][3] is None and found[1][3]['path'] == 'aa11bb22'


class TestPassedOn:
    def test_the_repeaters_a_path_names_and_how(self):
        s = solver()
        s.learn('aa11bb22cc33', 2)
        assert s.passed_on('aa11bb22', 2) == [(A, True), (B, True)]            # the packet names them itself
        assert s.passed_on('aabbcc', 1) == [(A, False), (B, False), (C, False)]  # worked out from the links

    def test_a_hop_nobody_can_be_named_for_is_nobody_heard(self):
        s = solver()
        assert s.passed_on('aabbcc', 1) == [] and s.passed_on('', 1) == [] and s.passed_on('zz', 1) == []


# ── In the station ────────────────────────────────────────────────

TOR, MOOR = 'aa11' + '0' * 60, 'bb22' + '0' * 60


def _mc(path, size, hours_ago, sender='mc:feed00000000', route='FLOOD'):
    when = (datetime.now() - timedelta(hours=hours_ago)).isoformat()
    return {'timestamp': when, 'from_id': sender, 'to_id': 'broadcast', 'from_name': '', 'to_name': '',
            'port_name': 'TEXT_MESSAGE', 'payload': '', 'message': '', 'backend': 'meshcore', 'device_id': 'mc:dev',
            'raw_packet': {'path': path, 'path_hash_size': size, 'route_typename': route}}


def _tool(tmp_path, extra='', before=None):
    config = write_config(tmp_path, AUTO_CONFIG.replace('port = 5999', 'port = 5999\n' + extra))
    if before:
        db = DatabaseHandler(db_file=str(tmp_path / 'etc' / 'data' / 'mesh.db'))
        before(db)
        db.close()
    t = MeshtasticTool(config_file=config, web_enabled=True)
    t._hotplug = HotplugScanner(list_ports=lambda: [], probe=lambda port: None)
    t.alerts._webhook_url = ''
    t._history.join(timeout=10)
    return t


def _known(db):
    for key, name in ((TOR, 'Tor Relay'), (MOOR, 'Moor Top')):
        db.upsert_node(key, 'meshcore', name=name, path_len=1, timestamp=(datetime.now() - timedelta(days=5)).isoformat())


class TestInTheStation:
    def test_a_packet_is_its_sender_heard_and_the_repeaters_that_passed_it_on(self, tmp_path):
        t = _tool(tmp_path, before=_known)
        try:
            t._handle_backend_packet(UnifiedPacket(**{**_mc('aa1100bb2200', 3, 0), 'backend': BackendType.MESHCORE}))
            hour = hour_of(datetime.now().timestamp())
            noted = {(node, how) for node, when, how in t.sightings.rows(30) if when in (hour, hour - 1)}
            assert noted == {('mc:feed00000000', OWN), (f'mc:{TOR[:12]}', NAMED), (f'mc:{MOOR[:12]}', NAMED)}
        finally:
            t.cleanup()

    def test_a_packet_still_on_its_way_names_repeaters_that_have_not_passed_it_on(self, tmp_path):
        t = _tool(tmp_path, before=_known)
        try:
            t._handle_backend_packet(UnifiedPacket(**{**_mc('aa1100bb2200', 3, 0, route='DIRECT'), 'backend': BackendType.MESHCORE}))
            assert {node for node, _, _ in t.sightings.rows(30)} == {'mc:feed00000000'}
        finally:
            t.cleanup()

    def test_stored_traffic_is_read_once_for_the_hours_each_node_was_heard_in(self, tmp_path):
        def stored(db):
            _known(db)
            db.log_packet(_mc('aa1100bb2200', 3, hours_ago=72))
            db.log_packet(_mc('aa1100', 3, hours_ago=30, sender='mc:beef00000000'))
            db.log_packet(_mc('aa1100', 3, hours_ago=61 * 24))                    # further back than is needed
            db.log_packet(_packet('!a1b2c3d4', '^all', 'TELEMETRY_APP', 600))
        t = _tool(tmp_path, before=stored)
        try:
            assert t.sightings.read == 60
            by_node = {}
            for node, _, how in t.sightings.rows(30):
                by_node[node] = by_node.get(node, 0) | how
            assert by_node == {'mc:feed00000000': OWN, 'mc:beef00000000': OWN, '!a1b2c3d4': OWN,
                               f'mc:{TOR[:12]}': NAMED, f'mc:{MOOR[:12]}': NAMED}
            assert t.quiet_nodes()['reading'] is False
        finally:
            t.cleanup()
        again = _tool(tmp_path)
        try:
            assert again.sightings.read == 60 and len(again.sightings.rows(30)) == 6
        finally:
            again.cleanup()
        # A longer period needs more of the past: it is read again, and noting an hour twice changes nothing.
        longer = _tool(tmp_path, 'hide_nodes_after_days = 45')
        try:
            assert longer.sightings.read == 75 and len(longer.sightings.rows(45)) == 8      # the packet of 61 days ago: two more
        finally:
            longer.cleanup()

    def test_until_stored_traffic_has_been_read_nothing_is_worked_out(self, tmp_path):
        t = _tool(tmp_path)
        try:
            now = hour_of(datetime.now().timestamp())
            for hour in hourly(now - 40):
                t.sightings.note('!a1b2c3d4', hour * 3600)
            for hour in range(now - 70 * 24, now + 1):
                t.sightings.listening('meshtastic', hour * 3600)
            assert [e['id'] for e in t.quiet_nodes()['quiet']] == ['!a1b2c3d4']
            t.sightings.read = None                                     # as at the first start, the reading under way
            found = t.quiet_nodes()
            assert found['reading'] is True and found['quiet'] == [] and found['judged'] == {} and found['days'] == 30
            assert found['passing_less'] == []
            t.sightings.read = 30                                       # read once, for a shorter period than now
            assert t.quiet_nodes()['reading'] is True
        finally:
            t.cleanup()

    def test_a_reading_cut_short_is_done_again_at_the_next_start(self, tmp_path):
        def stored(db):
            _known(db)
            for i in range(60):
                db.log_packet(_mc('aa1100bb2200', 3, hours_ago=72 + i))
        t = _tool(tmp_path, before=stored)
        try:
            assert t.sightings.read == 60
            t.sightings.read = None
            t._closing.set()                                            # the station is stopping
            t._backfill_sightings(t.db_handler.last_packet_rowid())
            assert t.sightings.read is None and t.db_handler.node_hours_read() == 60    # (the mark of the first reading)
        finally:
            t.cleanup()

    def test_the_reading_stops_for_breath(self, tmp_path, monkeypatch):
        def stored(db):
            _known(db)
            for i in range(60):
                db.log_packet(_mc('aa1100bb2200', 3, hours_ago=72 + i))
        t = _tool(tmp_path, before=stored)
        try:
            waits = []
            monkeypatch.setattr(t._closing, 'wait', lambda timeout=None: waits.append(timeout) or False)
            t.sightings.read = None
            t._backfill_sightings(t.db_handler.last_packet_rowid())
            assert t.sightings.read == 60
            assert len(waits) == 2 and all(w >= 0.002 for w in waits)   # sixty packets, a pause after every twenty-five
        finally:
            t.cleanup()

    def test_the_station_marks_the_hours_it_listens_to_each_network(self, tmp_path):
        t = _tool(tmp_path)
        try:
            add_fake(t, 'fake:1', BackendType.MESHTASTIC, up=True)
            add_fake(t, 'fake:2', BackendType.MESHCORE, up=False)
            t._note_listening()
            assert {node for node, _, _ in t.sightings.rows(30)} == {'@meshtastic'}
        finally:
            t.cleanup()

    def test_what_is_noted_is_written_when_the_station_stops(self, tmp_path):
        t = _tool(tmp_path)
        t.sightings.note_packet('!a1b2c3d4', datetime.now().timestamp())
        t.cleanup()
        db = DatabaseHandler(db_file=str(tmp_path / 'etc' / 'data' / 'mesh.db'))
        try:
            assert [row[0] for row in db.load_node_hours()] == ['!a1b2c3d4']
        finally:
            db.close()

    def test_the_stations_own_radios_are_never_listed(self, tmp_path):
        t = _tool(tmp_path)
        try:
            radio = add_fake(t, 'fake:1', BackendType.MESHTASTIC, up=True)       # its node id is !0000fake
            now = hour_of(datetime.now().timestamp())
            for node in (radio.local_node_id, '!a1b2c3d4'):
                for hour in hourly(now - 40):
                    t.sightings.note(node, hour * 3600)
            for hour in range(now - 70 * 24, now + 1):
                t.sightings.listening('meshtastic', hour * 3600)
            found = t.quiet_nodes()
            assert [e['id'] for e in found['quiet']] == ['!a1b2c3d4'] and found['days'] == 30
        finally:
            t.cleanup()

    def test_with_no_period_a_node_is_still_gone_after_a_month(self, tmp_path):
        t = _tool(tmp_path, 'hide_nodes_after_days = 0')
        try:
            assert t._quiet_days() == 30 and t.quiet_nodes()['days'] == 30
        finally:
            t.cleanup()


# ── Over the web ──────────────────────────────────────────────────

def _answer(**extra):
    entry = {'id': 'mc:1111aaaa2222', 'network': 'meshcore', 'last_heard': _ts(40 * 60), 'silent_hours': 40,
             'longest_hours': 2, 'limit_hours': 12.0, 'days_heard': 30, 'hours_heard': 700, 'hours_a_day': 23.4,
             'own_hours': 20, 'relay_hours': 690, 'unheard_hours': 40}
    other = dict(entry, id='!a1b2c3d4', network='meshtastic', hours_a_day=6.0)
    star = {'id': 'mc:5555aaaa0001', 'network': 'meshcore', 'passed_hours': 1, 'passed_before': 24, 'days': 2,
            'last_own': _ts(60), 'last_passed': _ts(20 * 60)}
    found = {'now': _ts(), 'days': 30, 'judged': {'meshcore': 12, 'meshtastic': 5}, 'quiet': [entry, other], 'back': [],
             'passing_less': [star],
             'together': [{'count': 9, 'from': _ts(42 * 60), 'to': _ts(39 * 60), 'network': 'meshcore'}], 'reading': False}
    found.update(extra)
    return found


class TestOverTheWeb:
    def test_a_server_that_cannot_say_says_so(self, tmp_db):
        _, _, client = make(tmp_db, security={})
        body = client.get('/api/quiet').get_json()
        assert body == {'supported': False, 'quiet': [], 'back': []}

    def test_the_quiet_nodes_with_their_names(self, tmp_db):
        orch, _, client = make(tmp_db, security={})
        orch.quiet_nodes = lambda also=None: _answer()
        orch.resolve_node_names_bulk = lambda ids, db_fallback=True: {'mc:1111aaaa2222': 'Hill Top', '!a1b2c3d4': '!a1b2c3d4'}
        body = client.get('/api/quiet').get_json()
        assert body['supported'] is True and body['reading'] is False and body['days'] == 30 and body['judged'] == 17
        assert [(e['id'], e['name']) for e in body['quiet']] == [('mc:1111aaaa2222', 'Hill Top'), ('!a1b2c3d4', '')]
        assert body['together'][0]['count'] == 9 and body['back'] == []

    def test_the_repeaters_passing_fewer_packets_on_with_their_names(self, tmp_db):
        orch, _, client = make(tmp_db, security={})
        orch.quiet_nodes = lambda also=None: _answer()
        orch.resolve_node_names_bulk = lambda ids, db_fallback=True: {'mc:5555aaaa0001': 'Dark Tor'}
        body = client.get('/api/quiet').get_json()
        assert [(e['id'], e['name'], e['passed_hours'], e['passed_before'], e['days']) for e in body['passing_less']] == [
            ('mc:5555aaaa0001', 'Dark Tor', 1, 24, 2)]
        assert client.get('/api/quiet?backend=meshcore').get_json()['passing_less'][0]['name'] == 'Dark Tor'

    def test_an_answer_without_them_is_an_answer_with_none(self, tmp_db):
        orch, _, client = make(tmp_db, security={})
        answer = _answer()
        del answer['passing_less']
        orch.quiet_nodes = lambda also=None: answer
        body = client.get('/api/quiet').get_json()
        assert body['passing_less'] == [] and len(body['quiet']) == 2

    def test_one_network_at_a_time(self, tmp_db):
        orch, _, client = make(tmp_db, security={})
        orch.quiet_nodes = lambda also=None: _answer()
        body = client.get('/api/quiet?backend=meshtastic').get_json()
        assert [e['id'] for e in body['quiet']] == ['!a1b2c3d4'] and body['judged'] == 5 and body['together'] == []
        assert body['passing_less'] == []
        assert client.get('/api/quiet?backend=nonsense').status_code == 400

    def test_it_is_worked_out_once_for_everybody_asking(self, tmp_db):
        orch, _, client = make(tmp_db, security={})
        asked = []
        orch.quiet_nodes = lambda also=None: asked.append(1) or _answer()
        for _ in range(3):
            assert client.get('/api/quiet').status_code == 200
        assert len(asked) == 1

    def test_while_stored_traffic_is_being_read_the_answer_is_not_kept(self, tmp_db):
        orch, _, client = make(tmp_db, security={})
        asked = []
        reading = {'days': 30, 'judged': {}, 'quiet': [], 'back': [], 'together': [], 'reading': True}
        orch.quiet_nodes = lambda also=None: asked.append(1) or dict(reading)
        body = client.get('/api/quiet').get_json()
        assert body['reading'] is True and body['judged'] == 0 and body['quiet'] == [] and body['days'] == 30
        assert client.get('/api/quiet?backend=meshcore').get_json()['reading'] is True
        client.get('/api/quiet')
        assert len(asked) == 3

    def test_a_channel_message_under_a_name_one_node_alone_has_is_that_node_heard(self, tmp_db):
        key = '1111aaaa2222' + '0' * 52
        tmp_db.upsert_node(key, 'meshcore', name='Hill Top', path_len=1, timestamp=_ts(60 * 24 * 20))
        tmp_db.upsert_node('3333bbbb4444' + '0' * 52, 'meshcore', name='Twin', path_len=1, timestamp=_ts(60 * 24 * 20))
        tmp_db.upsert_node('5555cccc6666' + '0' * 52, 'meshcore', name='Twin', path_len=1, timestamp=_ts(60 * 24 * 20))
        for who in ('Hill Top', 'Twin'):
            stamp = _ts(30)
            tmp_db.log_packet({**_packet(who, 'channel:Public', 'TEXT_MESSAGE', 30, backend='meshcore', text=f'{who}: morning'),
                               'timestamp': stamp, 'device_id': 'mc-1'})
            tmp_db.log_message(stamp, who, 'channel:Public', 'TEXT_MESSAGE', f'{who}: morning', backend='meshcore', device_id='mc-1')
        orch, _, client = make(tmp_db, security={})
        given = []
        orch.quiet_nodes = lambda also=None: given.append(also) or _answer()
        client.get('/api/quiet')
        assert list(given[0]) == ['mc:1111aaaa2222']                # two nodes are called Twin: nothing says which spoke
        assert given[0]['mc:1111aaaa2222'] == hour_of((datetime.now() - timedelta(minutes=30)).timestamp())

    def test_a_fault_is_reported_and_not_a_blank_page(self, tmp_db):
        orch, _, client = make(tmp_db, security={})

        def broken(also=None):
            raise RuntimeError('no')
        orch.quiet_nodes = broken
        answer = client.get('/api/quiet')
        assert answer.status_code == 500 and answer.get_json()['quiet'] == []


# ── On the page ───────────────────────────────────────────────────

NODE = shutil.which('node')
JS = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'src', 'meshconsole', 'static', 'js'))
PANEL = os.path.join(JS, 'views', 'nodes', 'quiet.js')
NODES_VIEW = os.path.join(JS, 'views', 'nodes.js')
STATS = os.path.join(JS, 'views', 'stats.js')
CSS = os.path.normpath(os.path.join(JS, '..', 'css', 'views'))

HARNESS = r"""
import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';
const m = await import(pathToFileURL(process.argv[2]).href);

assert.equal(m.fmtHours(0), '0 h');
assert.equal(m.fmtHours(36), '36 h');
assert.equal(m.fmtHours(47.6), '2 d');
assert.equal(m.fmtHours(312), '13 d');
assert.equal(m.fmtHours(317), '13 d 5 h');
assert.equal(m.fmtHours(undefined), '—');
assert.equal(m.fmtHours(-1), '—');

// how a node was usually heard
assert.deepEqual(m.usually({ hours_a_day: 23.96, days_heard: 30, own_hours: 13, relay_hours: 720 }), { often: '24 h a day', how: 'passing packets on' });
assert.deepEqual(m.usually({ hours_a_day: 3.2, days_heard: 28, own_hours: 80, relay_hours: 0 }), { often: '3.2 h a day', how: 'its own packets' });
assert.deepEqual(m.usually({ hours_a_day: 6, days_heard: 28, own_hours: 80, relay_hours: 90 }), { often: '6 h a day', how: 'its own packets and passing others on' });
assert.deepEqual(m.usually({ hours_a_day: 0.6, days_heard: 14, own_hours: 16, relay_hours: 0 }), { often: '14 days in 30', how: 'its own packets' });

// the panel itself, with a stand-in for the page's helpers
const html = (strings, ...values) => strings.reduce((out, s, i) => out + s + (i < values.length
    ? (Array.isArray(values[i]) ? values[i].join('') : (values[i] ?? '')) : ''), '');
const drawn = {};
const ctx = {
    html, icon: (name) => `<i ${name}>`, setHTML: (el, markup) => { el.markup = String(markup); },
    time: { fmtSmart: (t) => `at ${t}`, agoLong: (t) => `ago ${t}`, parseTs: (t) => new Date(t), fmtClock: (d) => `${String(d.getHours()).padStart(2, '0')}:00` },
    packets: { nodeRef: (id, name) => `<node ${id} ${name}>`, backendBadge: (net) => `<net ${net}>` },
};
const node = (i, extra = {}) => ({ id: `mc:aaaa0000000${i}`.slice(0, 15), name: `Relay ${i}`, network: 'meshcore', last_heard: '2026-12-11T14:00:00',
    silent_hours: 36, longest_hours: 2, limit_hours: 12, days_heard: 30, hours_heard: 700, hours_a_day: 24, own_hours: 10, relay_hours: 700,
    unheard_hours: 36, ...extra });
const answer = (extra = {}) => ({ supported: true, reading: false, days: 30, judged: 400, quiet: [], back: [], together: [], ...extra });

m.renderQuiet(drawn, answer({ reading: true }), ctx);
assert.match(drawn.markup, /Stored traffic is being read/);
m.renderQuiet(drawn, answer({ judged: 0 }), ctx);
assert.match(drawn.markup, /No node has a pattern/);
m.renderQuiet(drawn, answer(), ctx);
assert.match(drawn.markup, /Nothing has gone quiet/);
assert.match(drawn.markup, /0 of the 400 nodes with a pattern/);

const many = Array.from({ length: 14 }, (_, i) => node(i % 10, { name: `Relay ${i}` }));
m.renderQuiet(drawn, answer({ quiet: many, together: [{ count: 12, from: '2026-12-11T12:00:00', to: '2026-12-11T15:00:00', network: 'meshcore' }] }), ctx);
assert.equal(drawn.markup.split('<tr>').length - 1, 10 + 1);          // the ten heard most, and the heading row
assert.match(drawn.markup, /Show all 14/);
assert.match(drawn.markup, /12 of these were last heard between 12:00 and 15:00 on /);
assert.match(drawn.markup, /<net meshcore>/);                           // both networks shown: each row says which
assert.doesNotMatch(drawn.markup, /was not listening/);
m.renderQuiet(drawn, answer({ quiet: many }), ctx, { all: true, net: 'meshcore' });
assert.equal(drawn.markup.split('<tr>').length - 1, 14 + 1);
assert.match(drawn.markup, /Show the 10 heard most/);
assert.doesNotMatch(drawn.markup, /<net meshcore>/);

// the station was off for part of the silence: said, and not counted
m.renderQuiet(drawn, answer({ quiet: [node(1, { silent_hours: 15, unheard_hours: 40 })] }), ctx);
assert.match(drawn.markup, /was not listening for 25 h of the time since/);

// a repeater still heard that has all but stopped passing packets on: above the table, and in the footer's account of the rules
assert.equal(m.passedBefore(24), 'in every hour of a day');
assert.equal(m.passedBefore(19), 'in at least 19 hours of a day');
const star = { id: 'mc:5555aaaa0001', name: 'Dark Tor', network: 'meshcore', passed_hours: 1, passed_before: 24, days: 2,
    last_own: '2026-12-13T09:00:00', last_passed: '2026-12-12T14:00:00' };
m.renderQuiet(drawn, answer({ quiet: many, passing_less: [star] }), ctx);
assert.match(drawn.markup, /Still heard, but passing far fewer packets on/);
assert.match(drawn.markup, /<node mc:5555aaaa0001 Dark Tor>/);
assert.match(drawn.markup, /<b class="num">1<\/b> of the last 24 hours; before, in every hour of a day/);
assert.match(drawn.markup, /<span class="num">2<\/span> days now/);
assert.match(drawn.markup, /Its own packets still arrive, the last <span data-tip="at 2026-12-13T09:00:00">/);
assert.ok(drawn.markup.indexOf('nq-less') < drawn.markup.indexOf('nq-table'));
assert.match(drawn.markup, /A repeater is listed as passing fewer packets on when/);
m.renderQuiet(drawn, answer({ passing_less: [{ ...star, days: 1, passed_before: 19 }] }), ctx);
assert.match(drawn.markup, /before, in at least 19 hours of a day\. Its own packets/);
assert.doesNotMatch(drawn.markup, /days now/);
assert.match(drawn.markup, /Nothing has gone quiet/);
m.renderQuiet(drawn, answer({ quiet: many }), ctx);
assert.doesNotMatch(drawn.markup, /nq-less|passing fewer packets on when/);

m.renderQuiet(drawn, answer({ back: [node(2, { back_at: '2026-12-13T02:00:00', away_hours: 36 })] }), ctx);
assert.match(drawn.markup, /Heard again/);
assert.match(drawn.markup, /after\s+<span class="num">36 h<\/span> of silence/);
console.log('ok');
"""


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_the_panel(tmp_path):
    harness = tmp_path / 'harness.mjs'
    harness.write_text(HARNESS)
    done = subprocess.run([NODE, str(harness), PANEL], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr or done.stdout
    assert done.stdout.strip().endswith('ok')


def test_the_list_is_on_the_nodes_page_behind_a_switch_that_says_how_many():
    with open(NODES_VIEW, encoding='utf-8') as f:
        js = f.read()
    assert "import { renderQuiet } from './nodes/quiet.js';" in js
    # The switch, with the count on it and a mark when something wants looking at.
    assert 'data-nv-mode="quiet"' in js and 'data-quiet-count' in js and 'data-quiet-mark' in js
    assert "show: p.show === 'quiet' ? 'quiet' : ''" in js
    # Asked for apart from the node list, for the network chosen, and no more often than the server works it out.
    assert "ctx.api.get('/api/quiet', { params: { backend: net }, stream: 'nodes-quiet' })" in js
    assert 'const QUIET_FRESH = 120000;' in js and "ctx.api.cancel('nodes-quiet');" in js
    # The node list changes with every packet: the quiet list is not drawn again each time it does.
    assert 'if (quietDrawn && from.every((v, i) => v === quietDrawn[i])) return;' in js


def test_it_is_no_longer_on_the_stats_page():
    with open(STATS, encoding='utf-8') as f:
        assert 'quiet' not in f.read().lower()
    with open(os.path.join(CSS, 'stats.css'), encoding='utf-8') as f:
        assert 'quiet' not in f.read().lower()
    with open(os.path.join(CSS, 'nodes.css'), encoding='utf-8') as f:
        css = f.read()
    with open(PANEL, encoding='utf-8') as f:
        panel = f.read()
    import re
    used = set(re.findall(r'\bnq-[a-z]+', panel))
    assert used and 'sx-' not in panel
    assert not [name for name in used if f'.{name}' not in css]        # every class the list uses has its rule
