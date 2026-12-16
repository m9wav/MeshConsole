"""Room in a MeshCore radio's list of contacts: which contacts are stale,
taking them out of the radio, and when a station does it."""

import asyncio
import time

import pytest

from meshconsole import contacts as rules
from meshconsole.models import BackendType
from tests.test_regions import KEY_A, Event, Radio, _tool, held, mc, station  # noqa: F401  (mc is a fixture)

NOW = 1_797_000_000.0
DAY = 86400.0


def key(n: int) -> str:
    return f'{n:02x}' * 32


def contact(n: int, days_ago: float | None = None, name: str = '', **extra) -> dict:
    c = {'public_key': key(n), 'adv_name': name or f'Node {n}', 'type': 1, 'flags': 0,
         'out_path_len': -1, 'out_path': '', 'out_path_hash_mode': 0}
    if days_ago is not None:
        c['lastmod'] = int(NOW - days_ago * DAY)
    c.update(extra)
    return c


def listed(*cs) -> dict:
    return {c['public_key']: c for c in cs}


def keys(entries) -> list[str]:
    return [e['key'] for e in entries]


# ── Which contacts go ─────────────────────────────────────────────

class TestStale:
    def test_a_contact_silent_for_the_period_is_stale_and_one_heard_since_is_not(self):
        found = rules.choose(listed(contact(1, 31), contact(2, 29)), {}, NOW, room=350)
        assert keys(found['stale']) == [key(1)] and found['for_room'] == []
        assert found['held'] == 2 and found['free'] == 349

    def test_the_longest_silent_come_first_with_how_long(self):
        found = rules.choose(listed(contact(1, 40), contact(2, 400), contact(3, 90, name='Hill')), {}, NOW, room=350)
        assert keys(found['stale']) == [key(2), key(3), key(1)]
        assert found['stale'][1] == {'key': key(3), 'name': 'Hill', 'days': 90.0}

    def test_the_stations_record_counts_when_it_is_later_than_the_radios(self):
        # The radio last changed it 200 days ago; the station saw it passing
        # packets on yesterday.
        heard = {rules.node_id(key(1)): NOW - DAY}
        assert rules.choose(listed(contact(1, 200)), heard, NOW, room=350)['stale'] == []

    def test_the_radios_time_counts_when_it_is_later_than_the_stations(self):
        # Heard by the radio while the station was not running.
        heard = {rules.node_id(key(1)): NOW - 200 * DAY}
        assert rules.choose(listed(contact(1, 3)), heard, NOW, room=350)['stale'] == []

    def test_a_time_in_the_future_says_nothing(self):
        # A radio whose clock ran ahead: the station's record decides alone.
        ahead = contact(1, -400)
        assert keys(rules.choose(listed(ahead), {rules.node_id(key(1)): NOW - 60 * DAY}, NOW, room=350)['stale']) == [key(1)]
        assert rules.choose(listed(ahead), {rules.node_id(key(1)): NOW - 6 * DAY}, NOW, room=350)['stale'] == []

    def test_a_contact_nothing_dates_is_left_alone(self):
        found = rules.choose(listed(contact(1), contact(2, -400)), {}, NOW, room=350)
        assert found['stale'] == [] and found['undated'] == 2

    def test_a_contact_never_in_a_long_record_has_been_silent_as_long_as_the_record(self):
        # Not heard once in the 70 days the station has a record of.
        found = rules.choose(listed(contact(1)), {}, NOW, room=350, since=NOW - 70 * DAY)
        assert keys(found['stale']) == [key(1)] and found['stale'][0]['days'] == 70.0
        # A record of two days cannot call anything stale.
        assert rules.choose(listed(contact(1)), {}, NOW, room=350, since=NOW - 2 * DAY)['stale'] == []

    def test_the_period_can_be_set(self):
        some = listed(contact(1, 10), contact(2, 100))
        assert keys(rules.choose(some, {}, NOW, room=350, stale_days=7)['stale']) == [key(2), key(1)]
        assert rules.choose(some, {}, NOW, room=350, stale_days=365)['stale'] == []

    def test_a_favourite_is_never_taken_out(self):
        found = rules.choose(listed(contact(1, 900, flags=1), contact(2, 900, flags=3)), {}, NOW, room=2, keep_free=2)
        assert found['stale'] == [] and found['for_room'] == [] and found['favourites'] == 2

    def test_a_node_the_station_has_messaged_with_is_never_taken_out(self):
        found = rules.choose(listed(contact(1, 900), contact(2, 900)), {}, NOW, room=350, keep={rules.node_id(key(1))})
        assert keys(found['stale']) == [key(2)] and found['messaged'] == 1

    def test_the_key_is_matched_whatever_its_case(self):
        upper = {key(0xab).upper(): {'adv_name': 'Loud', 'lastmod': int(NOW - 90 * DAY)}}
        heard = {'mc:abababababab': NOW - DAY}
        assert rules.choose(upper, heard, NOW, room=350)['stale'] == []
        assert keys(rules.choose(upper, {}, NOW, room=350)['stale']) == [key(0xab)]


class TestRoom:
    def full(self, n=10, **each):
        """A full list of ``n``: contact ``i`` was heard ``i + 2`` days ago."""
        return listed(*(contact(i, i + 2, **each) for i in range(n)))

    def test_a_full_list_with_nothing_stale_gives_up_its_longest_silent(self):
        found = rules.choose(self.full(), {}, NOW, room=10, keep_free=3)
        assert found['stale'] == [] and keys(found['for_room']) == [key(9), key(8), key(7)]
        assert found['free'] == 3

    def test_stale_contacts_count_towards_the_room(self):
        some = listed(contact(1, 50), contact(2, 60), contact(3, 5), contact(4, 6))
        found = rules.choose(some, {}, NOW, room=4, keep_free=3)
        assert keys(found['stale']) == [key(2), key(1)] and keys(found['for_room']) == [key(4)]
        assert rules.choose(some, {}, NOW, room=4, keep_free=2)['for_room'] == []

    def test_a_contact_heard_within_the_day_is_not_taken_out_for_room(self):
        fresh = listed(contact(1, 0.1), contact(2, 0.5), contact(3, 0.9), contact(4, 3))
        found = rules.choose(fresh, {}, NOW, room=4, keep_free=3)
        assert keys(found['for_room']) == [key(4)] and found['free'] == 1

    def test_no_room_asked_for_takes_only_the_stale(self):
        assert rules.choose(self.full(), {}, NOW, room=10, keep_free=0)['for_room'] == []

    def test_a_radio_that_did_not_say_how_many_it_holds_gives_up_only_the_stale(self):
        found = rules.choose(self.full(), {}, NOW, room=None, keep_free=3, stale_days=10)
        assert keys(found['stale']) == [key(9), key(8)] and found['for_room'] == []
        assert found['room'] is None and found['free'] is None

    def test_more_room_than_the_list_has_empties_only_what_may_go(self):
        found = rules.choose(self.full(4), {}, NOW, room=4, keep_free=50)
        assert len(found['for_room']) == 4 and found['free'] == 4

    def test_a_list_with_room_already_is_left_alone(self):
        assert rules.choose(self.full(5), {}, NOW, room=350, keep_free=10)['for_room'] == []


class TestTold:
    def test_nothing_to_take_out(self):
        report = rules.choose(listed(contact(1, 2)), {}, NOW, room=350)
        assert rules.told('Roof', report, 30, 10) == 'Contacts on Roof: 1 of 350 held, none silent for 30 days; 349 places free'

    def test_what_was_taken_out_and_what_was_left(self):
        some = listed(contact(1, 400, name='Gone'), contact(2, 41, name='Away'), contact(3, 900, flags=1), contact(4, 2))
        report = rules.choose(some, {}, NOW, room=4, keep_free=3)
        report.update(taken=3, free_now=3, report_only=False)
        line = rules.told('Roof', report, 30, 3)
        assert line.startswith('Contacts on Roof: 4 of 4 held. Took out 2 not heard for 30 days and 1 more, silent longest,')
        assert 'Gone (400 days), Away (41 days)' in line and 'Left alone: 1 favourites' in line and '3 places free now' in line

    def test_a_report_says_that_nothing_was_changed(self):
        report = rules.choose(listed(contact(1, 400)), {}, NOW, room=350)
        report.update(taken=0, free_now=349, report_only=True)
        line = rules.told('Roof', report, 30, 10)
        assert 'Would take out 1 not heard for 30 days' in line and 'Nothing was changed' in line

    def test_a_radio_that_kept_some_is_said_to_have(self):
        report = rules.choose(listed(contact(1, 400), contact(2, 500)), {}, NOW, room=350)
        report.update(taken=1, free_now=349, report_only=False)
        assert '(1 of them: the radio kept the rest)' in rules.told('Roof', report, 30, 10)


# ── Taking them out of the radio ──────────────────────────────────

class ListRadio(Radio):
    """A radio that gives its list of contacts when asked, as the library's
    own copy of that list (which only ever grows) cannot be trusted to."""

    def __init__(self, held_now, library_copy=None, refuses=(), **more):
        super().__init__({}, contacts=dict(library_copy if library_copy is not None else held_now), **more)
        self.held_now = dict(held_now)
        self.refuses = set(refuses)
        self.reads = 0

    async def get_contacts(self, lastmod=0):
        self.reads += 1
        return Event('CONTACTS', {k: dict(v) for k, v in self.held_now.items()})

    async def add_contact(self, contact):
        answer = await super().add_contact(contact)
        if answer.type == 'OK':
            self.held_now[contact['public_key']] = dict(contact)
        return answer

    async def remove_contact(self, key):
        self.log.append(('take out', key))
        if key in self.refuses or key not in self.held_now:
            return Event('ERROR', {'error_code': 2})
        del self.held_now[key]
        return Event('OK', {})


def rule(**changes) -> dict:
    r = {'heard': {}, 'since': None, 'keep': set(), 'stale_days': 30, 'keep_free': 0, 'report_only': False}
    r.update(changes)
    return r


def days(n: int, ago: float, **extra) -> dict:
    return contact(n, **extra) | {'lastmod': int(time.time() - ago * DAY)}


def clear(mc, radio, room=350, **changes):
    b = station(mc, radio)
    b._radio_info = {'max_contacts': room}
    return b, asyncio.run(b._clear_contacts(rule(**changes)))


class TestHeardContactCap:
    """Contacts only ever heard over the air are bounded, so a stream of
    random-key adverts cannot grow memory (and slow every decode) for ever."""

    def test_heard_contacts_are_capped_but_radio_contacts_are_kept(self, mc):
        b = station(mc, ListRadio({}))
        b.MAX_HEARD_CONTACTS = 50
        # a contact the radio actually holds (has out_path_len): never dropped
        b._store_contact('ffffffffffff', {'adv_name': 'Mine', 'out_path_len': 0,
                                           'last_seen': '2020-01-01T00:00:00'})
        for i in range(600):                              # a flood of heard-only adverts
            b._store_contact(f'{i:012x}', {'adv_name': f'N{i}',
                                           'last_seen': f'2026-12-01T{i // 3600 % 24:02d}:{i // 60 % 60:02d}:{i % 60:02d}'})
        assert len(b._contacts) <= b.MAX_HEARD_CONTACTS   # bounded, not 600+
        assert 'ffffffffffff' in b._contacts              # the radio's own contact survived
        assert b._contacts['ffffffffffff']['adv_name'] == 'Mine'

    def test_a_contact_already_known_is_not_capped_away(self, mc):
        b = station(mc, ListRadio({}))
        b.MAX_HEARD_CONTACTS = 10
        for i in range(40):
            b._store_contact(f'{i:012x}', {'adv_name': f'N{i}', 'last_seen': f'2026-12-01T00:00:{i % 60:02d}'})
        # updating an existing contact (old is not None) does not trigger eviction churn
        before = len(b._contacts)
        last = f'{39:012x}'
        b._store_contact(last, {'adv_name': 'renamed', 'last_seen': '2026-12-01T00:01:00'})
        assert last in b._contacts and b._contacts[last]['adv_name'] == 'renamed'
        assert len(b._contacts) == before


class TestClearing:
    def test_stale_contacts_are_taken_out_of_the_radio_and_the_rest_stay(self, mc):
        radio = ListRadio(listed(days(1, 400), days(2, 3), days(3, 45)))
        b, report = clear(mc, radio)
        assert sorted(radio.held_now) == [key(2)]
        assert [s for s in radio.log if s[0] == 'take out'] == [('take out', key(1)), ('take out', key(3))]
        assert report['taken'] == 2 and report['held'] == 3 and report['free_now'] == 349 and not report['report_only']

    def test_the_librarys_copy_of_the_list_is_put_right(self, mc):
        # It still holds a node the radio wrote over long ago, and the two
        # taken out now would stay in it as well.
        now = listed(days(1, 400), days(2, 3))
        radio = ListRadio(now, library_copy={**now, key(9): days(9, 500)})
        clear(mc, radio)
        assert sorted(radio.contacts) == [key(2)]

    def test_a_node_taken_out_keeps_its_name_here_but_not_its_route(self, mc):
        radio = ListRadio(listed(days(1, 400, name='Gone')))
        b = station(mc, radio)
        b._contacts[key(1)[:12]] = {**days(1, 400, name='Gone'), '_full_pub_key': key(1), 'out_path_len': 2, 'out_path': 'aabb'}
        was = b._contacts_generation
        asyncio.run(b._clear_contacts(rule()))
        ours = b._contacts[key(1)[:12]]
        assert ours['adv_name'] == 'Gone' and 'out_path_len' not in ours and 'out_path' not in ours
        assert b._contacts_generation > was

    def test_a_report_takes_nothing_out(self, mc):
        radio = ListRadio(listed(days(1, 400), days(2, 3)))
        b, report = clear(mc, radio, report_only=True)
        assert len(radio.held_now) == 2 and not [s for s in radio.log if s[0] == 'take out']
        assert keys(report['stale']) == [key(1)] and report['taken'] == 0 and report['report_only'] is True
        assert report['free_now'] == 348

    def test_room_is_made_from_the_longest_silent(self, mc):
        radio = ListRadio(listed(days(1, 9), days(2, 3), days(3, 20), days(4, 2)))
        b, report = clear(mc, radio, room=4, keep_free=2)
        assert sorted(radio.held_now) == [key(2), key(4)] and report['free_now'] == 2

    def test_what_the_station_heard_and_whom_it_messaged_are_respected(self, mc):
        radio = ListRadio(listed(days(1, 400), days(2, 400), days(3, 400)))
        b, report = clear(mc, radio, heard={rules.node_id(key(1)): time.time() - DAY}, keep={rules.node_id(key(2))})
        assert sorted(radio.held_now) == [key(1), key(2)] and report['messaged'] == 1

    def test_a_radio_that_refuses_one_goes_on_with_the_rest(self, mc):
        radio = ListRadio(listed(days(1, 400), days(2, 300), days(3, 200)), refuses={key(2)})
        b, report = clear(mc, radio)
        assert sorted(radio.held_now) == [key(2)] and report['taken'] == 2 and report['free_now'] == 349

    def test_a_radio_that_keeps_refusing_is_left_alone(self, mc):
        every = listed(*(days(n, 400 - n) for n in range(8)))
        radio = ListRadio(every, refuses=set(every))
        b, report = clear(mc, radio)
        assert len([s for s in radio.log if s[0] == 'take out']) == mc.CONTACT_REFUSALS
        assert report['taken'] == 0 and len(radio.held_now) == 8

    def test_two_goings_through_at_once_take_turns(self, mc):
        # The second finds the first's work done: nothing is asked for twice.
        radio = ListRadio(listed(*(days(n, 400 - n) for n in range(6))))
        b = station(mc, radio)

        async def both():
            return await asyncio.gather(b._clear_contacts(rule()), b._clear_contacts(rule()))
        first, second = asyncio.run(both())
        assert first['taken'] == 6 and second['taken'] == 0 and second['held'] == 0
        assert len([s for s in radio.log if s[0] == 'take out']) == 6

    def test_a_radio_that_will_not_give_its_list_is_not_touched(self, mc):
        radio = ListRadio(listed(days(1, 400)))

        async def silent(lastmod=0):
            return None
        radio.get_contacts = silent
        with pytest.raises(RuntimeError, match='did not give its list'):
            asyncio.run(station(mc, radio)._clear_contacts(rule()))
        assert len(radio.held_now) == 1 and not [s for s in radio.log if s[0] == 'take out']

    def test_an_empty_list_is_an_empty_list(self, mc):
        b, report = clear(mc, ListRadio({}))
        assert report['held'] == 0 and report['stale'] == [] and report['free_now'] == 350

    def test_clearing_needs_a_connected_radio(self, mc):
        with pytest.raises(ConnectionError):
            station(mc, ListRadio({})).clear_contacts(rule())


class TestRoomForARepeaterToBeAsked:
    """Firmware that asks only a node among its contacts is lent the
    repeater for the question; a full list has no place to lend it to."""

    def full(self):
        return listed(*(days(n, 100 + n) | {'out_path_len': 0} for n in range(4)))

    def ask(self, mc, radio, rule_=None):
        b = station(mc, radio)
        b._radio_info = {'max_contacts': 4}
        b._contact_rule = rule_
        radio.repeaters = {KEY_A: {'regions': '*,ex'}}
        radio.needs_contact = True
        return asyncio.run(b._discover_regions(0.05, None))

    def test_a_station_that_clears_stale_contacts_makes_room_and_asks(self, mc):
        radio = ListRadio(self.full())
        found = self.ask(mc, radio, rule(keep_free=1))
        assert found[0]['answered'] and found[0]['regions'] == ['ex']
        assert ('lend', KEY_A, 0, 2) in radio.log and KEY_A not in radio.held_now and len(radio.held_now) == 0

    def test_a_station_that_does_not_is_told_the_list_is_full_as_before(self, mc):
        radio = ListRadio(self.full())
        found = self.ask(mc, radio)
        assert found[0]['answered'] is False and found[0]['note'] == mc.CONTACT_LIST_FULL
        assert len(radio.held_now) == 4 and not [s for s in radio.log if s[0] in ('lend', 'take out')]

    def test_a_station_that_only_reports_does_not_make_room(self, mc):
        radio = ListRadio(self.full())
        found = self.ask(mc, radio, rule(keep_free=1, report_only=True))
        assert found[0]['note'] == mc.CONTACT_LIST_FULL and len(radio.held_now) == 4

    def test_a_list_only_the_library_thinks_is_full_is_looked_at_again(self, mc):
        # The radio holds one contact; the library's copy has kept four.
        radio = ListRadio(listed(days(1, 2) | {'out_path_len': 0}), library_copy=self.full())
        found = self.ask(mc, radio)
        assert found[0]['answered'] and radio.reads == 1
        # Only the lent repeater went out again: no contact was given up for it.
        assert [s for s in radio.log if s[0] == 'take out'] == [('take out', KEY_A)]
        assert sorted(radio.held_now) == [key(1)]

    def test_no_room_to_be_made_is_still_a_full_list(self, mc):
        # Every contact was heard today: none may go.
        radio = ListRadio(listed(*(days(n, 0.2) | {'out_path_len': 0} for n in range(4))))
        found = self.ask(mc, radio, rule(keep_free=1))
        assert found[0]['note'] == mc.CONTACT_LIST_FULL and len(radio.held_now) == 4

    def test_the_lent_repeater_leaves_the_librarys_copy_with_the_radio(self, mc):
        radio = ListRadio({})
        found = self.ask(mc, radio)
        assert found[0]['answered'] and KEY_A not in radio.contacts and KEY_A not in radio.held_now


# ── When a station does it ────────────────────────────────────────

def _station_radio(tool, device_id='mc-1', up=True, error=None):
    from tests.test_supervisor import FakeBackend
    b = FakeBackend(device_id, BackendType.MESHCORE)
    b.up = up
    b._device_name = 'Our station'
    b._connect_time = time.time() - 600
    b.rules = []

    def clear_contacts(rule_):
        b.rules.append(rule_)
        if error:
            raise error
        return {'held': 3, 'room': 350, 'stale': [{'key': key(1), 'name': 'Gone', 'days': 99.0}], 'for_room': [],
                'favourites': 0, 'messaged': 0, 'undated': 0, 'free': 348, 'taken': 1, 'free_now': 348,
                'report_only': bool(rule_.get('report_only'))}
    b.clear_contacts = clear_contacts
    tool.backends.append(b)
    return b


def _settle(tool, radio, rounds=1, timeout=5.0):
    deadline = time.time() + timeout
    while (len(radio.rules) < rounds or tool._contacts_busy.locked()) and time.time() < deadline:
        time.sleep(0.01)
    assert len(radio.rules) == rounds


@pytest.fixture
def tool(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for var in ('MESHCONSOLE_CONFIG', 'MESHCONSOLE_DEVICE_CONFIGS', 'MESHCONSOLE_BACKEND_MODE', 'MESHCONSOLE_DATABASE_FILE'):
        monkeypatch.delenv(var, raising=False)
    made = []

    def make(extra='[Contacts]\nclear_stale = true\n'):
        t = _tool(tmp_path, '[Regions]\nask_every_hours = 0\n' + extra)
        t.sightings.read = 9999.0           # stored traffic has been read for who was heard when
        made.append(t)
        return t
    yield make
    for t in made:
        t.cleanup()


class TestWhen:
    def test_contacts_are_left_alone_unless_the_operator_asks(self, tool):
        t = tool(extra='')
        radio = _station_radio(t)
        assert t.settings.contacts_clear == 'off'
        t._clear_contacts_when_due()
        time.sleep(0.05)
        assert radio.rules == [] and t.contact_reports == {}

    def test_a_radios_list_is_gone_through_once_and_not_again_for_hours(self, tool, caplog):
        t = tool()
        radio = _station_radio(t)
        with caplog.at_level('INFO'):
            t._clear_contacts_when_due()
            _settle(t, radio)
        assert 'Contacts on Our station: 3 of 350 held. Took out 1 not heard for 30 days' in caplog.text
        assert t.contact_reports['mc-1']['taken'] == 1 and t.contact_reports['mc-1']['at']
        t._contacts_next_check = 0.0
        t._clear_contacts_when_due()
        time.sleep(0.05)
        assert len(radio.rules) == 1
        # ...and again once the hours have passed.
        t._contacts_next_check = 0.0
        t._contacts_cleared['mc-1'] -= rules.CHECK_HOURS * 3600 + 1
        t._clear_contacts_when_due()
        _settle(t, radio, rounds=2)

    def test_it_looks_once_a_minute(self, tool):
        t = tool()
        t._clear_contacts_when_due()
        radio = _station_radio(t)
        t._clear_contacts_when_due()
        time.sleep(0.05)
        assert radio.rules == []

    def test_a_radio_that_just_connected_is_left_to_settle(self, tool):
        t = tool()
        radio = _station_radio(t)
        radio._connect_time = time.time() - 30
        t._clear_contacts_when_due()
        time.sleep(0.05)
        assert radio.rules == []

    def test_nothing_is_cleared_until_stored_traffic_has_been_read(self, tool):
        # Who was heard when is not known yet: every contact would look stale.
        t = tool()
        radio = _station_radio(t)
        t.sightings.read = None
        t._clear_contacts_when_due()
        t._contacts_next_check = 0.0
        t.sightings.read = 3.0
        t._clear_contacts_when_due()
        time.sleep(0.05)
        assert radio.rules == []

    def test_only_connected_meshcore_radios_are_gone_through_one_at_a_time(self, tool):
        from tests.test_supervisor import FakeBackend
        t = tool()
        other = FakeBackend('mt-1', BackendType.MESHTASTIC)
        other.up = True
        other.clear_contacts = lambda rule_: pytest.fail('not a MeshCore radio')
        t.backends.append(other)
        down = _station_radio(t, 'mc-down', up=False)
        first, second = _station_radio(t, 'mc-1'), _station_radio(t, 'mc-2')
        t._clear_contacts_when_due()
        _settle(t, first)
        assert second.rules == [] and down.rules == []
        t._contacts_next_check = 0.0
        t._clear_contacts_when_due()
        _settle(t, second)
        assert len(first.rules) == 1 and down.rules == []

    def test_not_while_repeaters_are_being_asked_for_their_regions(self, tool):
        t = tool()
        radio = _station_radio(t)
        t._region_job = {'running': True}
        t._clear_contacts_when_due()
        time.sleep(0.05)
        assert radio.rules == []

    def test_a_radio_that_cannot_be_gone_through_is_noted_and_left(self, tool, caplog):
        t = tool()
        radio = _station_radio(t, error=RuntimeError('The radio did not give its list of contacts'))
        with caplog.at_level('WARNING'):
            t._clear_contacts_when_due()
            _settle(t, radio)
        assert 'Contacts on Our station were not gone through: The radio did not give its list' in caplog.text
        assert t.contact_reports == {}

    def test_report_only(self, tool, caplog):
        t = tool(extra='[Contacts]\nclear_stale = report\n')
        radio = _station_radio(t)
        with caplog.at_level('INFO'):
            t._clear_contacts_when_due()
            _settle(t, radio)
        assert radio.rules[0]['report_only'] is True and 'Would take out 1' in caplog.text


class TestWhatTheRadioIsTold:
    def test_when_each_node_was_last_heard_and_whom_never_to_take_out(self, tool):
        t = tool(extra='[Contacts]\nclear_stale = true\nstale_days = 45\nkeep_free = 25\n')
        radio = _station_radio(t)
        now = time.time()
        hour = int(now // 3600)
        t.db_handler.add_node_hours([
            ('mc:aaaaaaaaaaaa', hour - 100, 1), ('mc:aaaaaaaaaaaa', hour - 30, 2),      # its own, then passing on
            ('mc:bbbbbbbbbbbb', hour - 900, 4), ('!0a0b0c0d', hour - 1, 1),
            ('@meshcore', hour - 1000, 1), ('@meshcore', hour, 1),
        ])
        t.db_handler.log_message('2026-12-01T10:00:00', 'mc:cccccccccccc', radio.local_node_id,
                                 'TEXT_MESSAGE', 'hello', backend='meshcore')
        t.db_handler.log_message('2026-12-01T10:01:00', 'mc:dddddddddddd', 'channel:Public',
                                 'TEXT_MESSAGE', 'all', backend='meshcore')
        told = t._contact_rule()
        assert told['stale_days'] == 45 and told['keep_free'] == 25 and told['report_only'] is False
        assert set(told['heard']) == {'mc:aaaaaaaaaaaa', 'mc:bbbbbbbbbbbb'}
        assert told['heard']['mc:aaaaaaaaaaaa'] == (hour - 29) * 3600.0          # the end of the hour it was heard in
        assert told['since'] == (hour - 1000) * 3600.0
        assert 'mc:cccccccccccc' in told['keep'] and 'mc:dddddddddddd' not in told['keep']
        assert radio.local_node_id in told['keep']

    def test_a_node_heard_this_hour_was_not_heard_in_the_future(self, tool):
        t = tool()
        now = time.time()
        t.db_handler.add_node_hours([('mc:aaaaaaaaaaaa', int(now // 3600), 1)])
        assert t._contact_rule()['heard']['mc:aaaaaaaaaaaa'] <= time.time()

    def test_a_station_with_no_record_says_so(self, tool):
        told = tool()._contact_rule()
        assert told['heard'] == {} and told['since'] is None


class TestSettings:
    @pytest.mark.parametrize('written, mode', [
        ('', 'off'), ('clear_stale = false', 'off'), ('clear_stale = no', 'off'), ('clear_stale = perhaps', 'off'),
        ('clear_stale = true', 'on'), ('clear_stale = Yes', 'on'), ('clear_stale = on', 'on'),
        ('clear_stale = report', 'report'), ('clear_stale = dry-run', 'report'),
    ])
    def test_off_unless_switched_on(self, tool, written, mode):
        assert tool(extra=f'[Contacts]\n{written}\n').settings.contacts_clear == mode

    def test_the_period_is_the_one_after_which_the_site_stops_listing_a_node(self, tool):
        assert tool().settings.contacts_stale_days == 30
        assert tool(extra='[Web]\nhide_nodes_after_days = 14\n').settings.contacts_stale_days == 14
        assert tool(extra='[Web]\nhide_nodes_after_days = 0\n').settings.contacts_stale_days == 30
        assert tool(extra='[Web]\nhide_nodes_after_days = 14\n[Contacts]\nstale_days = 60\n').settings.contacts_stale_days == 60

    @pytest.mark.parametrize('written, days, free', [
        ('stale_days = 0.2\nkeep_free = -4', 1, 0), ('stale_days = soon\nkeep_free = lots', 30, 10),
        ('stale_days = 7\nkeep_free = 0', 7, 0), ('keep_free = 40', 30, 40),
    ])
    def test_numbers_that_make_no_sense_are_not_used(self, tool, written, days, free):
        s = tool(extra=f'[Contacts]\n{written}\n').settings
        assert (s.contacts_stale_days, s.contacts_keep_free) == (days, free)
