"""MeshCore regions: naming the region a packet was sent to, asking nearby
repeaters which regions they pass on, and showing both."""

import asyncio
import hashlib
import hmac
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timedelta

import pytest

from meshconsole import regions as rg
from meshconsole.models import BackendType
from meshconsole.regions import RegionBook, clean_name, parse_names, region_key, scope_of, transport_code

GRP_TXT = 5
KEY_A = 'a1' * 32
KEY_B = 'b2' * 32
KEY_C = 'c3' * 32


def firmware_code(region: str, payload_type: int, payload: bytes) -> str:
    """The code as a repeater makes it: the region's key is the first 16 bytes
    of sha256('#' + name); the code is the first two bytes of
    HMAC-SHA256(key, type byte + payload) read as a number, stepped off 0 and
    0xFFFF, and written low byte first."""
    key = hashlib.sha256(('#' + region).encode()).digest()[:16]
    value = int.from_bytes(hmac.new(key, bytes([payload_type]) + payload, hashlib.sha256).digest()[:2], 'little')
    if value == 0:
        value += 1
    elif value == 0xFFFF:
        value -= 1
    return value.to_bytes(2, 'little').hex()


def craft(name, text, timestamp=1796750000):
    """A group text payload as a radio builds it for a hashtag channel."""
    pytest.importorskip('Crypto')
    from Crypto.Cipher import AES
    secret = hashlib.sha256(name.encode()).digest()[:16]
    plain = timestamp.to_bytes(4, 'little') + b'\0' + text.encode()
    plain += b'\0' * (-len(plain) % 16)
    cipher = AES.new(secret, AES.MODE_ECB).encrypt(plain)
    return bytes.fromhex(hashlib.sha256(secret).hexdigest()[:2]) + hmac.digest(secret, cipher, 'sha256')[:2] + cipher


def heard_frame(payload: bytes, region: str | None, path='aabb', **extra):
    """What the radio library reports for a received group text frame."""
    frame = {'payload_typename': 'GRP_TXT', 'payload_type': GRP_TXT, 'pkt_payload': payload.hex(),
             'path': path, 'path_len': len(path) // 2, 'path_hash_size': 1, 'snr': 4.0, 'rssi': -100,
             'route_typename': 'FLOOD', 'route_type': 1}
    if region:
        frame.update(route_typename='TC_FLOOD', route_type=0,
                     transport_code=firmware_code(region, GRP_TXT, payload) + '0000')
    frame.update(extra)
    return frame


# ── Names and codes ───────────────────────────────────────────────

class TestNames:
    def test_a_name_is_kept_as_written_without_its_hash_sign(self):
        assert clean_name('ex') == 'ex' and clean_name('#ex') == 'ex' and clean_name('  uk-sw \0') == 'uk-sw'
        assert clean_name('$family') == '$family' and clean_name('Exeter') == 'Exeter'

    @pytest.mark.parametrize('bad', ['', '*', '#', 'a b', 'ex,sw', 'x' * 31, None, 12, 'ex!'])
    def test_what_cannot_be_a_region_name(self, bad):
        assert clean_name(bad) == ''

    def test_a_repeaters_answer_is_read(self):
        assert parse_names('*,ex,sw,uk') == (['ex', 'sw', 'uk'], True)
        assert parse_names(b'ex,devon\0\0') == (['ex', 'devon'], False)
        assert parse_names('*') == ([], True)
        assert parse_names('') == ([], False) and parse_names(None) == ([], False)
        assert parse_names('ex,ex,#ex, sw ,,bad name') == (['ex', 'sw'], False)


class TestCodes:
    def test_the_key_comes_from_the_name_with_a_hash_sign(self):
        want = hashlib.sha256(b'#ex').digest()[:16]
        assert region_key('ex') == want == region_key('#ex')
        assert region_key('EX') != want                       # the name is used as written

    def test_a_private_region_has_no_key_in_its_name(self):
        assert region_key('$family') is None and region_key('') is None and region_key('*') is None

    @pytest.mark.parametrize('region', ['ex', 'uk', 'uk-sw', 'devon'])
    @pytest.mark.parametrize('kind', [2, 4, 5, 6])
    def test_the_code_is_the_one_a_repeater_makes(self, region, kind):
        for payload in (b'\x11' * 20, bytes(range(60)), b'hello'):
            assert transport_code(region_key(region), kind, payload) == firmware_code(region, kind, payload)
            assert transport_code(region_key(region), kind, payload.hex()) == firmware_code(region, kind, payload)

    def test_the_two_codes_that_mean_no_region_are_stepped_off(self, monkeypatch):
        monkeypatch.setattr(rg.hmac, 'digest', lambda key, msg, alg: b'\x00\x00' + b'\x55' * 30)
        assert transport_code(b'k' * 16, GRP_TXT, b'x') == '0100'
        monkeypatch.setattr(rg.hmac, 'digest', lambda key, msg, alg: b'\xff\xff' + b'\x55' * 30)
        assert transport_code(b'k' * 16, GRP_TXT, b'x') == 'feff'

    def test_a_payload_that_is_not_bytes_makes_no_code(self):
        assert transport_code(b'k' * 16, GRP_TXT, 'not hex') == '' and transport_code(b'k' * 16, GRP_TXT, None) == ''


class TestWhichRegion:
    PAYLOAD = bytes(range(40))

    def test_a_frame_sent_to_a_region_says_so(self):
        raw = heard_frame(self.PAYLOAD, 'ex')
        scope = scope_of(raw)
        assert scope == {'code': firmware_code('ex', GRP_TXT, self.PAYLOAD), 'type': GRP_TXT, 'payload': self.PAYLOAD.hex()}

    def test_a_frame_sent_to_no_region_says_nothing(self):
        assert scope_of(heard_frame(self.PAYLOAD, None)) is None
        for code in ('00000000', 'ffff0000', '', None, 'ab'):
            assert scope_of({**heard_frame(self.PAYLOAD, 'ex'), 'transport_code': code}) is None
        assert scope_of(None) is None and scope_of({}) is None and scope_of('TC_FLOOD') is None
        assert scope_of({**heard_frame(self.PAYLOAD, 'ex'), 'payload_type': None}) is None

    def test_a_delivered_message_carries_it_under_scope(self):
        kept = {'code': firmware_code('sw', GRP_TXT, self.PAYLOAD).upper(), 'type': GRP_TXT, 'payload': self.PAYLOAD.hex()}
        scope = scope_of({'text': 'A: hello', 'scope': kept})
        assert scope['code'] == kept['code'].lower()
        assert RegionBook(['ex', 'sw']).name_for(scope) == 'sw'

    def test_the_region_is_named_only_when_its_name_is_known(self):
        book = RegionBook(['uk', '#ex', 'sw', '$family', 'bad name'])
        assert book.names() == ['ex', 'sw', 'uk'] and book.private() == ['$family'] and len(book) == 3
        assert 'ex' in book and '#ex' in book and 'devon' not in book
        assert book.describe(heard_frame(self.PAYLOAD, 'ex')) == {'scoped': True, 'region': 'ex'}
        assert book.describe(heard_frame(self.PAYLOAD, 'devon')) == {'scoped': True, 'region': ''}
        assert book.describe(heard_frame(self.PAYLOAD, None)) is None
        assert RegionBook().describe(heard_frame(self.PAYLOAD, 'ex')) == {'scoped': True, 'region': ''}

    def test_the_same_bytes_sent_as_another_kind_of_packet_do_not_match(self):
        raw = {**heard_frame(self.PAYLOAD, 'ex'), 'payload_type': 6}
        assert RegionBook(['ex']).describe(raw) == {'scoped': True, 'region': ''}

    def test_names_are_replaced_as_a_whole(self):
        book = RegionBook(['ex'])
        book.replace(['sw'])
        assert book.names() == ['sw']
        assert book.name_for(scope_of(heard_frame(self.PAYLOAD, 'ex'))) == ''


# ── Asking the repeaters in reach ─────────────────────────────────

class Event:
    def __init__(self, kind, payload):
        self.type, self.payload = kind, payload


class Radio:
    """A companion radio with the repeaters in its earshot, as the radio
    library shows it.  It sends a request the way the firmware does: straight
    for a node it does not hold, along the route it holds, as a flood (which a
    repeater does not answer) for one it holds without a route."""

    def __init__(self, repeaters, contacts=None, refuses_call=False, old_firmware=False,
                 needs_contact=False, full=False, counts=None, mute=False):
        self.repeaters = repeaters
        self.contacts = contacts or {}
        self.refuses_call, self.old_firmware = refuses_call, old_firmware
        # needs_contact: firmware that sends a request only to a node among
        # its contacts.  full: no room for another contact.  counts: what the
        # radio says it has sent and has waiting, [sent, waiting].  mute: it
        # takes a call and never transmits it.
        self.needs_contact, self.full, self.mute = needs_contact, full, mute
        self.counts = counts
        self.handlers, self.frames, self.log, self.tasks = {}, [], [], []
        self.commands = self
        if counts is not None:
            self.get_stats_packets = self._stats_packets
            self.get_stats_core = self._stats_core

    async def _stats_packets(self):
        return Event('STATS_PACKETS', {'recv': 10, 'sent': self.counts[0]})

    async def _stats_core(self):
        return Event('STATS_CORE', {'uptime_secs': 99, 'queue_len': self.counts[1]})

    async def add_contact(self, contact):
        self.log.append(('lend', contact['public_key'], contact['out_path_len'], contact['type']))
        if self.full:
            return Event('ERROR', {'error_code': 3})
        self.contacts[contact['public_key']] = dict(contact)
        return Event('OK', {})

    async def remove_contact(self, key):
        self.log.append(('take back', key))
        self.contacts.pop(key, None)
        return Event('OK', {})

    def subscribe(self, kind, fn):
        token = object()
        self.handlers.setdefault(kind, []).append((token, fn))
        return token

    def unsubscribe(self, token):
        for kind in self.handlers:
            self.handlers[kind] = [(t, f) for t, f in self.handlers[kind] if t is not token]

    def listeners(self):
        return sum(len(v) for v in self.handlers.values())

    async def _emit(self, kind, payload):
        for _, fn in list(self.handlers.get(kind, [])):
            await fn(Event(kind, payload))

    def _later(self, coro):
        self.tasks.append(asyncio.get_running_loop().create_task(coro))

    def get_contact_by_key_prefix(self, prefix):
        return self.contacts.get(prefix)

    async def ensure_contacts(self, follow=False):
        self.log.append(('contacts',))
        return True

    async def send_node_discover_req(self, filter, prefix_only=True, tag=None):
        self.log.append(('call', filter, prefix_only))
        if self.refuses_call:
            return Event('ERROR', {})
        if self.mute:
            self.counts[1] += 1                        # one more waiting, none sent
            return Event('OK', {'tag': tag})
        if self.counts is not None:
            self.counts[0] += 1
        tag_hex = tag.to_bytes(4, 'little').hex()

        async def answers():
            await self._emit('DISCOVER_RESPONSE', {'SNR': 12.0, 'SNR_in': 12.0, 'tag': 'ffffffff', 'pubkey': 'ee' * 32})
            for key, r in self.repeaters.items():
                await self._emit('DISCOVER_RESPONSE', {'SNR': r.get('snr', 5.0), 'RSSI': -80, 'path_len': 0, 'node_type': 2,
                                                       'SNR_in': r.get('snr_there', 4.0), 'tag': tag_hex, 'pubkey': key})
            await self._emit('DISCOVER_RESPONSE', {'SNR': 3.0, 'tag': tag_hex, 'pubkey': 'dd' * 8})   # a key cut short
        self._later(answers())
        return Event('OK', {'tag': tag})

    async def send(self, frame, expected=None):
        self.frames.append(bytes(frame))
        key = bytes(frame[1:33]).hex()
        held = self.contacts.get(key)
        self.log.append(('ask', key, held['out_path_len'] if held else None))
        if self.old_firmware or (self.needs_contact and not held):
            return Event('ERROR', {'error_code': 2})
        tag = len(self.frames).to_bytes(4, 'little')
        flood = bool(held) and held['out_path_len'] == -1
        said = self.repeaters.get(key, {}).get('regions')
        if said is not None and not flood:
            async def answer():
                await self._emit('BINARY_RESPONSE', {'tag': 'feedbeef', 'data': b'\x01\x02\x03\x04nope'.hex()})
                await self._emit('BINARY_RESPONSE', {'tag': tag.hex(), 'data': (b'\x10\x20\x30\x40' + said.encode()).hex()})
            self._later(answer())
        return Event('MSG_SENT', {'type': 1 if flood else 0, 'expected_ack': tag, 'suggested_timeout': 400})

    async def change_contact_path(self, contact, path, path_hash_mode=None):
        self.log.append(('route', contact['public_key'], path))
        contact.update(out_path=path, out_path_len=len(path) // 2, out_path_hash_mode=path_hash_mode or 0)
        return Event('OK', {})

    async def reset_path(self, contact):
        self.log.append(('route', contact['public_key'], None))
        contact.update(out_path='', out_path_len=-1)
        return Event('OK', {})


def held(key, hops=-1, path='', mode=0):
    return {'public_key': key, 'adv_name': 'Hill', 'out_path_len': hops, 'out_path': path, 'out_path_hash_mode': mode}


@pytest.fixture
def mc(monkeypatch):
    """The MeshCore backend module, imported against the test suite's stand-in
    for the radio library, with the event types asking needs."""
    from tests.test_meshcore_backend import FakeEventType, _install_fake_meshcore, _uninstall_fake_meshcore
    for name in ('DISCOVER_RESPONSE', 'BINARY_RESPONSE', 'MSG_SENT', 'ERROR', 'RX_LOG_DATA'):
        monkeypatch.setattr(FakeEventType, name, name, raising=False)
    _install_fake_meshcore()
    sys.modules.pop('meshconsole.backend.meshcore', None)
    try:
        import meshconsole.backend.meshcore as module
        monkeypatch.setattr(module, 'REGION_ANSWER_MIN', 0.1)
        monkeypatch.setattr(module, 'REGION_ANSWER_WAIT', 0.3)
        monkeypatch.setattr(module, 'REGION_QUEUE_WAIT', 0.05)
        yield module
    finally:
        sys.modules.pop('meshconsole.backend.meshcore', None)
        _uninstall_fake_meshcore()


def station(mc, radio):
    b = mc.MeshCoreBackend(connection_type='ble', address='AA:BB:CC:DD:EE:FF', pin='123456')
    b._meshcore = radio
    b._device_name = 'Our station'
    return b


def ask(mc, radio, progress=None):
    return asyncio.run(station(mc, radio)._discover_regions(0.05, progress))


class TestAsking:
    def test_repeaters_in_reach_say_which_regions_they_pass_on(self, mc):
        radio = Radio({KEY_A: {'regions': '*,ex,sw', 'snr': 9.5, 'snr_there': 8.0},
                       KEY_B: {'regions': 'uk', 'snr': 11.25}})
        found = ask(mc, radio)
        assert [f['key'] for f in found] == [KEY_B, KEY_A]            # the one heard best first
        assert found[1] == {'key': KEY_A, 'snr': 9.5, 'snr_there': 8.0, 'answered': True,
                            'regions': ['ex', 'sw'], 'unscoped': True, 'note': ''}
        assert found[0]['regions'] == ['uk'] and found[0]['unscoped'] is False
        # The call was for repeaters, asking for their whole key.
        assert radio.log[0] == ('call', 4, False)
        # Each request: the anonymous-request command, the repeater's key, "regions", and a way back with no hops.
        assert radio.frames == [b'\x39' + bytes.fromhex(KEY_B) + b'\x01\x00', b'\x39' + bytes.fromhex(KEY_A) + b'\x01\x00']
        assert radio.listeners() == 0                                 # nothing is left listening

    def test_a_repeater_held_without_a_route_is_asked_straight_then_put_back(self, mc):
        contact = held(KEY_A)
        radio = Radio({KEY_A: {'regions': 'ex'}}, contacts={KEY_A: contact})
        found = ask(mc, radio)
        assert found[0]['answered'] and found[0]['regions'] == ['ex']
        steps = [s for s in radio.log if s[0] in ('route', 'ask')]
        assert steps == [('route', KEY_A, ''), ('ask', KEY_A, 0), ('route', KEY_A, None)]
        assert contact['out_path_len'] == -1 and contact['out_path'] == ''
        assert ('contacts',) in radio.log                             # the radio's contacts were read first

    def test_the_route_is_put_back_even_when_sending_fails(self, mc):
        contact = held(KEY_A)
        radio = Radio({KEY_A: {'regions': 'ex'}}, contacts={KEY_A: contact})

        async def broken(frame, expected=None):
            raise OSError('serial port went away')
        radio.send = broken
        found = ask(mc, radio)
        assert found[0]['answered'] is False and found[0]['note'] == 'the request could not be sent'
        assert contact['out_path_len'] == -1 and ('route', KEY_A, None) in radio.log

    def test_a_repeater_with_a_stored_route_is_asked_along_it(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, contacts={KEY_A: held(KEY_A, hops=2, path='aa11bb22', mode=1)})
        found = ask(mc, radio)
        assert found[0]['regions'] == ['ex']
        # The way back: two hops of two bytes each, nearest the repeater first.
        assert radio.frames[0][34:] == bytes([2 | (1 << 6)]) + bytes.fromhex('bb22aa11')
        assert not [s for s in radio.log if s[0] == 'route']          # the stored route is left alone

    def test_a_stored_route_that_cannot_be_read_is_not_used(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, contacts={KEY_A: held(KEY_A, hops=3, path='aa11', mode=0)})
        found = ask(mc, radio)
        assert found[0]['answered'] is False and 'route' in found[0]['note'] and radio.frames == []

    def test_silence_is_reported_as_silence(self, mc):
        radio = Radio({KEY_A: {'regions': None}, KEY_B: {'regions': '', 'snr': 2.0}})
        found = {f['key']: f for f in ask(mc, radio)}
        assert found[KEY_A]['answered'] is False and found[KEY_A]['note'] == 'it did not answer' and found[KEY_A]['regions'] == []
        # An answer with no names in it is an answer: no region is set there.
        assert found[KEY_B] == {'key': KEY_B, 'snr': 2.0, 'snr_there': 4.0, 'answered': True, 'regions': [],
                                'unscoped': False, 'note': ''}

    def test_a_request_the_radio_sent_as_a_flood_is_not_waited_for(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, contacts={KEY_A: held(KEY_A)})
        radio.get_contact_by_key_prefix = lambda prefix: None        # the library does not know the radio holds it
        began = time.monotonic()
        found = ask(mc, radio)
        assert found[0]['answered'] is False and 'no direct route' in found[0]['note']
        assert time.monotonic() - began < 0.25

    def test_a_radio_too_old_to_ask(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, old_firmware=True)
        found = ask(mc, radio)
        assert found[0]['answered'] is False and 'firmware' in found[0]['note']
        assert radio.contacts == {}                                   # and nothing is left in its contacts
        with pytest.raises(RuntimeError, match='firmware'):
            ask(mc, Radio({KEY_A: {'regions': 'ex'}}, refuses_call=True))

    def test_older_firmware_is_lent_the_repeater_as_a_contact_for_the_question(self, mc):
        # Firmware 1.14 sends such a request only to a node among its
        # contacts, and needs it there to read the answer.
        radio = Radio({KEY_A: {'regions': '*,ex'}}, needs_contact=True)
        found = ask(mc, radio)
        assert found[0]['answered'] and found[0]['regions'] == ['ex'] and found[0]['unscoped'] is True
        steps = [s for s in radio.log if s[0] in ('ask', 'lend', 'take back')]
        # Refused, lent as a repeater with a route straight to it, asked, taken back.
        assert steps == [('ask', KEY_A, None), ('lend', KEY_A, 0, 2), ('ask', KEY_A, 0), ('take back', KEY_A)]
        assert radio.contacts == {} and radio.listeners() == 0

    def test_a_lent_contact_is_taken_back_when_the_repeater_stays_silent(self, mc):
        radio = Radio({KEY_A: {'regions': None}}, needs_contact=True)
        found = ask(mc, radio)
        assert found[0]['answered'] is False and found[0]['note'] == 'it did not answer'
        assert radio.log[-1] == ('take back', KEY_A) and radio.contacts == {}

    def test_a_lent_contact_is_taken_back_when_the_second_try_breaks(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, needs_contact=True)
        sent = radio.send

        async def breaks_once_lent(frame, expected=None):
            if radio.contacts:
                raise OSError('serial port went away')
            return await sent(frame, expected)
        radio.send = breaks_once_lent
        found = ask(mc, radio)
        assert found[0]['note'] == 'the request could not be sent' and radio.contacts == {}

    def test_a_radio_with_no_room_for_another_contact_says_so(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, needs_contact=True, full=True)
        found = ask(mc, radio)
        assert found[0]['answered'] is False and 'list may be full' in found[0]['note']
        assert len(radio.frames) == 1 and ('take back', KEY_A) not in radio.log

    def test_a_radio_whose_contact_list_is_full_is_not_made_to_drop_one(self, mc):
        others = {f'{n:02x}' * 32: held(f'{n:02x}' * 32, hops=0) for n in range(4)}
        radio = Radio({KEY_A: {'regions': 'ex'}}, contacts=others, needs_contact=True)
        b = station(mc, radio)
        b._radio_info = {'max_contacts': 4}
        found = asyncio.run(b._discover_regions(0.05, None))
        assert found[0]['answered'] is False and 'list is full' in found[0]['note']
        assert not [s for s in radio.log if s[0] == 'lend'] and len(radio.contacts) == 4

    def test_a_repeater_the_radio_holds_is_not_lent(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, contacts={KEY_A: held(KEY_A, hops=0)}, needs_contact=True)
        found = ask(mc, radio)
        assert found[0]['regions'] == ['ex'] and KEY_A in radio.contacts
        assert not [s for s in radio.log if s[0] in ('lend', 'take back')]

    def test_a_call_the_radio_never_transmitted_is_not_nobody_in_reach(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, counts=[0, 0], mute=True)
        with pytest.raises(RuntimeError, match='did not transmit'):
            ask(mc, radio)
        assert radio.listeners() == 0

    def test_a_radio_that_is_not_sending_is_not_given_another_call(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, counts=[0, 2], mute=True)
        with pytest.raises(RuntimeError, match='did not transmit'):
            ask(mc, radio)
        assert not [s for s in radio.log if s[0] == 'call']           # two are waiting already
        assert radio.counts == [0, 2]

    def test_a_radio_busy_sending_is_still_asked(self, mc):
        radio = Radio({KEY_A: {'regions': 'ex'}}, counts=[40, 1])
        ticks = radio._stats_packets

        async def sending():
            radio.counts[0] += 1                                      # it is getting packets out
            return await ticks()
        radio.get_stats_packets = sending
        assert ask(mc, radio)[0]['regions'] == ['ex']

    def test_nobody_in_reach_of_a_radio_that_did_send(self, mc):
        radio = Radio({}, counts=[7, 0])
        assert ask(mc, radio) == [] and radio.counts[0] == 8

    def test_a_radio_that_cannot_say_what_it_sent_is_asked_as_before(self, mc):
        radio = Radio({}, counts=[0, 5], mute=True)
        radio.get_stats_core = None                                   # no such question in this library
        assert ask(mc, radio) == [] and ('call', 4, False) in radio.log

    def test_a_library_too_old_to_ask_says_so(self, mc):
        radio = Radio({})
        radio.commands = object()
        with pytest.raises(RuntimeError, match='library'):
            ask(mc, radio)

    def test_nobody_in_reach_is_an_empty_answer(self, mc):
        radio = Radio({})
        assert ask(mc, radio) == [] and radio.frames == []

    def test_only_the_repeaters_heard_best_are_asked(self, mc, monkeypatch):
        monkeypatch.setattr(mc, 'REGION_MAX_ASKED', 2)
        radio = Radio({KEY_A: {'regions': 'a', 'snr': -3.0}, KEY_B: {'regions': 'b', 'snr': 7.0}, KEY_C: {'regions': 'c', 'snr': 1.5}})
        seen = []
        found = ask(mc, radio, progress=lambda done, of: seen.append((done, of)))
        assert [f['key'] for f in found] == [KEY_B, KEY_C] and len(radio.frames) == 2
        assert seen == [(0, 2), (1, 2)]

    def test_asking_needs_a_connected_radio(self, mc):
        b = station(mc, None)
        with pytest.raises(ConnectionError):
            b.discover_regions()


class TestOwnChannelMessagesKeepTheirRegion:
    """The radio delivers a message on one of its own channels without the
    region code; the frame that carried it has it."""

    def _backend(self, mc, payload):
        b = station(mc, None)
        b._channels = [{'channel_hash': payload[:1].hex(), '_resolved_name': '#exeter'}]
        self.stored = []
        b.on_packet_received(self.stored.append)
        return b

    def _frame(self, b, frame):
        asyncio.run(b._on_rx_log_data(Event('RX_LOG_DATA', frame)))

    def _message(self, b, **payload):
        asyncio.run(b._on_channel_message(Event('CHANNEL_MSG_RECV', {
            'channel_idx': 0, 'timestamp': 1796750000, 'text': 'Tester: scoped hello', **payload})))
        return self.stored[-1].raw_packet

    def test_the_frame_the_library_matched_gives_the_region(self, mc):
        payload = craft('#exeter', 'Tester: scoped hello')
        b = self._backend(mc, payload)
        self._frame(b, heard_frame(payload, 'ex', msg_hash=77))
        assert self.stored == []                                      # the frame itself is not stored twice
        self._frame(b, heard_frame(craft('#exeter', 'Other: hi'), None, msg_hash=78))
        raw = self._message(b, path_len=2, path_hash_mode=0, txt_hash=77)
        assert raw['scope'] == {'code': firmware_code('ex', GRP_TXT, payload), 'type': GRP_TXT, 'payload': payload.hex()}
        assert RegionBook(['sw', 'ex']).describe(raw) == {'scoped': True, 'region': 'ex'}
        # Said once: the next message with that hash is not the same frame.
        assert 'scope' not in self._message(b, path_len=2, path_hash_mode=0, txt_hash=77)

    def test_without_a_match_the_frame_just_before_is_taken_when_it_agrees(self, mc):
        payload = craft('#exeter', 'Tester: scoped hello')
        b = self._backend(mc, payload)
        self._frame(b, heard_frame(payload, 'ex'))
        assert self._message(b, path_len=2, path_hash_mode=0)['scope']['code'] == firmware_code('ex', GRP_TXT, payload)
        self._frame(b, heard_frame(payload, 'ex'))
        assert 'scope' not in self._message(b, path_len=5, path_hash_mode=0)      # came a different number of hops

    def test_a_message_sent_to_no_region_carries_none(self, mc):
        payload = craft('#exeter', 'Tester: scoped hello')
        b = self._backend(mc, payload)
        self._frame(b, heard_frame(payload, None, msg_hash=5))
        assert 'scope' not in self._message(b, path_len=2, path_hash_mode=0, txt_hash=5)
        self._frame(b, heard_frame(payload, None))
        assert 'scope' not in self._message(b, path_len=2, path_hash_mode=0)

    def test_a_frame_the_library_could_not_match_is_still_taken_when_it_agrees(self, mc):
        payload = craft('#exeter', 'Tester: scoped hello')
        b = self._backend(mc, payload)
        self._frame(b, heard_frame(payload, 'ex'))                    # no hash: the library did not read it
        raw = self._message(b, path_len=2, path_hash_mode=0, txt_hash=77)
        assert raw['scope']['code'] == firmware_code('ex', GRP_TXT, payload)
        self._frame(b, heard_frame(payload, 'ex', transport_code=firmware_code('ex', GRP_TXT, payload).upper() + '0000'))
        assert self._message(b, path_len=2, path_hash_mode=0, txt_hash=78)['scope']['code'] == firmware_code('ex', GRP_TXT, payload)
        self._frame(b, heard_frame(payload, 'ex', transport_code='FFFF0000'))
        assert 'scope' not in self._message(b, path_len=2, path_hash_mode=0, txt_hash=79)

    def test_the_library_looked_and_found_another_frame(self, mc):
        payload = craft('#exeter', 'Tester: scoped hello')
        b = self._backend(mc, payload)
        self._frame(b, heard_frame(payload, 'ex', msg_hash=77))
        assert 'scope' not in self._message(b, path_len=2, path_hash_mode=0, txt_hash=1234)

    def test_an_old_frame_is_not_the_messages(self, mc):
        payload = craft('#exeter', 'Tester: scoped hello')
        b = self._backend(mc, payload)
        self._frame(b, heard_frame(payload, 'ex'))
        b._last_rx_time -= 10
        assert 'scope' not in self._message(b, path_len=2, path_hash_mode=0)

    def test_a_message_on_another_channel_is_stored_with_its_code(self, mc):
        payload = craft('#exeter', 'Tester: scoped hello')
        b = self._backend(mc, payload)
        b._channels = []
        self._frame(b, heard_frame(payload, 'ex'))
        (pkt,) = self.stored
        assert pkt.port_name == 'GRP_TXT'
        assert RegionBook(['ex']).describe(pkt.raw_packet) == {'scoped': True, 'region': 'ex'}


# ── What repeaters said, kept ─────────────────────────────────────

def said(key, regions=None, answered=True, **extra):
    return {'key': key, 'snr': 9.5, 'snr_there': 8.0, 'answered': answered, 'regions': list(regions or ()),
            'unscoped': True, 'note': '' if answered else 'it did not answer', **extra}


class TestKept:
    def test_answers_are_kept_by_repeater_and_radio(self, tmp_db):
        when = datetime.now().isoformat()
        tmp_db.store_region_answers('mc-1', [said(KEY_A, ['ex', 'sw']), said(KEY_B, answered=False)], when)
        rows = {r['key']: r for r in tmp_db.load_region_carriers()}
        assert rows[KEY_A]['regions'] == ['ex', 'sw'] and rows[KEY_A]['unscoped'] is True
        assert rows[KEY_A]['asked_at'] == rows[KEY_A]['answered_at'] == when and rows[KEY_A]['snr'] == 9.5
        assert rows[KEY_B]['regions'] == [] and rows[KEY_B]['answered_at'] is None and rows[KEY_B]['note'] == 'it did not answer'
        assert tmp_db.load_region_asks() == {'mc-1': {'asked_at': when, 'found': 2, 'note': ''}}

    def test_a_repeater_that_stops_answering_keeps_what_it_said(self, tmp_db):
        first = (datetime.now() - timedelta(hours=5)).isoformat()
        again = datetime.now().isoformat()
        tmp_db.store_region_answers('mc-1', [said(KEY_A, ['ex'])], first)
        tmp_db.store_region_answers('mc-1', [said(KEY_A, answered=False)], again)
        (row,) = tmp_db.load_region_carriers()
        assert row['regions'] == ['ex'] and row['answered_at'] == first and row['asked_at'] == again
        assert row['note'] == 'it did not answer'
        tmp_db.store_region_answers('mc-1', [said(KEY_A, ['uk'])], again)
        (row,) = tmp_db.load_region_carriers()
        assert row['regions'] == ['uk'] and row['note'] == '' and row['answered_at'] == again

    def test_two_radios_keep_their_own_answers(self, tmp_db):
        when = datetime.now().isoformat()
        tmp_db.store_region_answers('mc-1', [said(KEY_A, ['ex'])], when)
        tmp_db.store_region_answers('mc-2', [said(KEY_A, ['ex', 'uk'])], when)
        assert sorted((r['device_id'], r['regions']) for r in tmp_db.load_region_carriers()) == [
            ('mc-1', ['ex']), ('mc-2', ['ex', 'uk'])]

    def test_a_repeater_not_found_for_a_month_is_forgotten(self, tmp_db):
        long_ago = (datetime.now() - timedelta(days=31)).isoformat()
        tmp_db.store_region_answers('mc-1', [said(KEY_A, ['ex'])], long_ago)
        tmp_db.store_region_answers('mc-1', [said(KEY_B, ['uk'])], datetime.now().isoformat())
        assert [r['key'] for r in tmp_db.load_region_carriers()] == [KEY_B]

    def test_a_round_that_could_not_be_made_is_noted(self, tmp_db):
        when = datetime.now().isoformat()
        tmp_db.note_region_ask('mc-1', when, 'The radio would not make the call')
        assert tmp_db.load_region_asks()['mc-1'] == {'asked_at': when, 'found': 0, 'note': 'The radio would not make the call'}
        assert tmp_db.load_region_carriers() == []


class TestNotedAsTheyArrive:
    """Packets sent to a region are noted as they are stored, so a week of
    them can be read back without reading everything else."""

    @pytest.fixture(autouse=True)
    def _need_crypto(self):
        pytest.importorskip('Crypto')

    def _row(self, payload, region, minutes_ago=2):
        from tests import test_web as tw
        return tw._packet('mc:mesh', 'broadcast', 'GRP_TXT', minutes_ago, backend='meshcore', raw=heard_frame(payload, region))

    def _since(self, days=7):
        return (datetime.now() - timedelta(days=days)).isoformat()

    def test_only_packets_sent_to_a_region_are_noted(self, tmp_db):
        from tests import test_web as tw
        scoped = self._row(craft('#exeter', 'Ann: only here'), 'ex', 3)
        first = tmp_db.log_packet(scoped)
        tmp_db.log_packet(self._row(craft('#exeter', 'Bob: everywhere'), None, 2))
        tmp_db.log_packet(tw._packet('!aaaa0001', 'broadcast', 'TEXT_MESSAGE_APP', 1, text='a Meshtastic packet'))
        (row,) = tmp_db.iter_scoped_packets(self._since())
        assert row['id'] == first and row['timestamp'] == scoped['timestamp'] and row['port_name'] == 'GRP_TXT'
        assert scope_of(row['raw'])['code'] == firmware_code('ex', GRP_TXT, craft('#exeter', 'Ann: only here'))
        assert tmp_db.scoped_generation == 1
        assert list(tmp_db.iter_scoped_packets((datetime.now() + timedelta(minutes=1)).isoformat())) == []

    def test_packets_stored_before_are_gone_through_once(self, tmp_db):
        old = [self._row(craft('#exeter', f'Ann: {n}'), 'ex' if n % 2 else None, 10 + n) for n in range(6)]
        long_ago = self._row(craft('#exeter', 'Ann: last month'), 'ex', 30 * 24 * 60)
        for row in old + [long_ago]:
            tmp_db.log_packet(row)
        with tmp_db.lock:                                             # as a database from before this was kept
            tmp_db.cursor.execute('DELETE FROM scoped_packets')
            tmp_db.conn.commit()
        assert list(tmp_db.iter_scoped_packets(self._since())) == []
        assert tmp_db.backfill_scoped_packets() == 3
        assert len(list(tmp_db.iter_scoped_packets(self._since(60)))) == 3      # the last week's, not last month's
        assert tmp_db.backfill_scoped_packets() == 0                  # done: not gone through again
        with tmp_db.lock:
            tmp_db.cursor.execute('DELETE FROM scoped_packets WHERE packet_id > 0')
            tmp_db.conn.commit()
        assert tmp_db.backfill_scoped_packets() == 0

    def test_going_through_them_can_be_stopped_and_taken_up_again(self, tmp_db):
        import threading
        for n in range(4):
            tmp_db.log_packet(self._row(craft('#exeter', f'Ann: {n}'), 'ex', 10 + n))
        with tmp_db.lock:
            tmp_db.cursor.execute('DELETE FROM scoped_packets')
            tmp_db.conn.commit()
        stop = threading.Event()
        stop.set()
        assert tmp_db.backfill_scoped_packets(stop=stop) == 0
        assert tmp_db.backfill_scoped_packets() == 4

    def test_a_note_does_not_outlive_its_packet(self, tmp_db):
        tmp_db.log_packet(self._row(craft('#exeter', 'Ann: last month'), 'ex', 40 * 24 * 60))
        kept = tmp_db.log_packet(self._row(craft('#exeter', 'Ann: today'), 'ex', 5))
        tmp_db.prune_packets(max_age_days=30, pause_s=0)
        with tmp_db._reader() as cur:
            cur.execute('SELECT packet_id FROM scoped_packets WHERE packet_id > 0')
            assert [r[0] for r in cur.fetchall()] == [kept]

    def test_rewriting_the_database_keeps_the_notes_true(self, tmp_path):
        from meshconsole.database import DatabaseHandler
        db = DatabaseHandler(db_file=str(tmp_path / 'mesh.db'))
        try:
            for n in range(5):
                db.log_packet(self._row(craft('#exeter', f'Ann: {n}'), 'ex' if n in (1, 3) else None, 10 + n))
            db.compact()
            rows = list(db.iter_scoped_packets(self._since()))
            assert len(rows) == 2 and all(scope_of(r['raw']) for r in rows)
        finally:
            db.close()


# ── The asking round ──────────────────────────────────────────────

def _tool(tmp_path, extra=''):
    from meshconsole.core import MeshtasticTool
    from meshconsole.devices import HotplugScanner
    d = tmp_path / 'etc'
    d.mkdir(exist_ok=True)
    (d / 'data').mkdir(exist_ok=True)
    (d / 'config.ini').write_text('[Backend]\nmode = auto\n[Database]\nfile = data/mesh.db\n[Logging]\nfile = logs/mc.log\n' + extra)
    t = MeshtasticTool(config_file=str(d / 'config.ini'), web_enabled=True)
    t._hotplug = HotplugScanner(list_ports=lambda: [], probe=lambda port: None)
    return t


def _radio(tool, device_id='mc-1', answers=None, error=None, up=True):
    from tests.test_supervisor import FakeBackend
    b = FakeBackend(device_id, BackendType.MESHCORE)
    b.up = up
    b._device_name = 'Our station'
    b._connect_time = time.time() - 600
    b.rounds = 0

    def discover_regions(progress=None):
        b.rounds += 1
        if progress:
            progress(0, 1)
        if error:
            raise error
        return list(answers if answers is not None else [said(KEY_A, ['ex', 'sw'])])
    b.discover_regions = discover_regions
    tool.backends.append(b)
    return b


def _finish(tool, timeout=5.0):
    deadline = time.time() + timeout
    while tool.region_job().get('running') and time.time() < deadline:
        time.sleep(0.01)
    assert not tool.region_job().get('running')


@pytest.fixture
def tool(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for var in ('MESHCONSOLE_CONFIG', 'MESHCONSOLE_DEVICE_CONFIGS', 'MESHCONSOLE_BACKEND_MODE', 'MESHCONSOLE_DATABASE_FILE'):
        monkeypatch.delenv(var, raising=False)
    made = []

    def make(extra=''):
        made.append(_tool(tmp_path, extra))
        return made[-1]
    yield make
    for t in made:
        t.cleanup()


class TestRound:
    def test_what_the_repeaters_said_becomes_the_names_the_station_knows(self, tool):
        t = tool()
        assert t.regions.names() == [] and t.region_generation == 0
        _radio(t)
        assert t.start_region_discovery() == {'success': True}
        _finish(t)
        assert t.regions.names() == ['ex', 'sw'] and t.region_generation == 1
        job = t.region_job()
        assert job['errors'] == [] and job['device_id'] == 'mc-1' and job['finished_at']
        assert [r['regions'] for r in t.db_handler.load_region_carriers()] == [['ex', 'sw']]

    def test_names_are_still_known_after_a_restart_with_the_operators_own(self, tool, tmp_path):
        t = tool()
        _radio(t)
        t.start_region_discovery()
        _finish(t)
        t.cleanup()
        again = tool('[Regions]\nnames = uk, #devon, not a name\n')
        assert again.regions.names() == ['devon', 'ex', 'sw', 'uk']

    def test_each_connected_meshcore_radio_asks_in_turn(self, tool):
        t = tool()
        one, two = _radio(t, 'mc-1'), _radio(t, 'mc-2', answers=[said(KEY_B, ['uk'])])
        down = _radio(t, 'mc-3', up=False)
        t.start_region_discovery()
        _finish(t)
        assert (one.rounds, two.rounds, down.rounds) == (1, 1, 0)
        assert t.regions.names() == ['ex', 'sw', 'uk']

    def test_one_named_radio_asks_alone(self, tool):
        from meshconsole.errors import UnknownDeviceError
        t = tool()
        one, two = _radio(t, 'mc-1'), _radio(t, 'mc-2')
        t.start_region_discovery('mc-2')
        _finish(t)
        assert (one.rounds, two.rounds) == (0, 1)
        with pytest.raises(UnknownDeviceError):
            t.start_region_discovery('nope')

    def test_a_radio_that_cannot_ask_is_reported_and_noted(self, tool):
        t = tool()
        _radio(t, error=RuntimeError('The radio would not make the call'))
        t.start_region_discovery()
        _finish(t)
        assert t.region_job()['errors'] == [{'device_id': 'mc-1', 'device_name': 'Our station',
                                            'error': 'The radio would not make the call'}]
        assert t.db_handler.load_region_asks()['mc-1']['note'] == 'The radio would not make the call'

    def test_no_radio_and_a_round_already_under_way(self, tool):
        t = tool()
        assert t.start_region_discovery() == {'success': False, 'error': 'No MeshCore radio is connected'}
        b = _radio(t)
        with t._region_lock:
            t._region_job = {'running': True}
        assert t.start_region_discovery()['busy'] is True and b.rounds == 0

    def test_a_station_asks_once_a_day_unless_told_otherwise(self, tool):
        t = tool()
        b = _radio(t)
        assert t._region_ask_hours == 24
        for _ in range(3):
            t._region_next_check = 0
            t._ask_regions_when_due()
            _finish(t)
        assert b.rounds == 1

    def test_asking_unasked_can_be_switched_off(self, tool):
        t = tool('[Regions]\nask_every_hours = 0\n')
        b = _radio(t)
        for _ in range(3):
            t._region_next_check = 0
            t._ask_regions_when_due()
        assert b.rounds == 0 and t._region_ask_hours == 0

    def test_with_a_schedule_a_radio_asks_when_it_has_not_for_that_long(self, tool):
        t = tool('[Regions]\nask_every_hours = 24\n')
        b = _radio(t)
        t._ask_regions_when_due()
        _finish(t)
        assert b.rounds == 1
        t._region_next_check = 0
        t._ask_regions_when_due()                                     # asked a moment ago
        _finish(t)
        assert b.rounds == 1
        old = (datetime.now() - timedelta(hours=25)).isoformat()
        t.db_handler.note_region_ask('mc-1', old, '')
        t._region_tried['mc-1'] -= 25 * 3600
        t._ask_regions_when_due()                                     # looks once a minute only
        assert b.rounds == 1
        t._region_next_check = 0
        t._ask_regions_when_due()
        _finish(t)
        assert b.rounds == 2

    def test_a_round_that_could_not_be_recorded_is_not_repeated_every_minute(self, tool):
        t = tool('[Regions]\nask_every_hours = 24\n')
        b = _radio(t)
        t.db_handler.store_region_answers = lambda *a, **k: (_ for _ in ()).throw(OSError('disk full'))
        for _ in range(3):
            t._region_next_check = 0
            t._ask_regions_when_due()
            _finish(t)
        assert b.rounds == 1
        assert t.region_job()['errors'][0]['error'] == 'The answers could not be saved'

    def test_a_radio_that_just_connected_is_left_to_settle(self, tool):
        t = tool('[Regions]\nask_every_hours = 1\n')
        b = _radio(t)
        b._connect_time = time.time() - 30
        t._ask_regions_when_due()
        assert b.rounds == 0 and not t.region_job().get('running')

    def _half_an_hour_on(self, t, minutes=31):
        """As if the last round had been that long ago."""
        asked = t.db_handler.load_region_asks()['mc-1']
        back = (datetime.fromisoformat(asked['asked_at']) - timedelta(minutes=minutes)).isoformat()
        if asked['found']:
            t.db_handler.store_region_answers('mc-1', [said(KEY_A, ['ex'])], back)
        else:
            t.db_handler.note_region_ask('mc-1', back, asked['note'])
        t._region_tried['mc-1'] -= minutes * 60
        t._region_next_check = 0
        t._ask_regions_when_due()
        _finish(t)

    def test_a_call_nobody_answered_is_made_again_sooner_a_few_times(self, tool):
        t = tool()
        b = _radio(t, answers=[])
        t._ask_regions_when_due()
        _finish(t)
        assert b.rounds == 1
        t._region_next_check = 0
        t._ask_regions_when_due()                                     # a minute later: too soon
        _finish(t)
        assert b.rounds == 1
        for expected in (2, 3, 4):
            self._half_an_hour_on(t)
            assert b.rounds == expected
        self._half_an_hour_on(t)                                      # three early tries, then the usual day
        assert b.rounds == 4
        self._half_an_hour_on(t, minutes=25 * 60)
        assert b.rounds == 5
        self._half_an_hour_on(t)                                      # and no early tries after that
        assert b.rounds == 5

    def test_a_call_that_was_answered_waits_out_the_interval(self, tool):
        t = tool()
        b = _radio(t)
        t._ask_regions_when_due()
        _finish(t)
        self._half_an_hour_on(t)
        assert b.rounds == 1

    def test_early_tries_start_again_once_a_repeater_has_answered(self, tool):
        t = tool()
        answers = []
        b = _radio(t, answers=answers)
        t._ask_regions_when_due()
        _finish(t)
        for _ in range(3):
            self._half_an_hour_on(t)
        assert b.rounds == 4 and t._region_retries['mc-1'] == 3
        answers.append(said(KEY_A, ['ex']))
        self._half_an_hour_on(t, minutes=25 * 60)                     # the daily round finds one
        assert b.rounds == 5
        del answers[:]
        self._half_an_hour_on(t, minutes=25 * 60)                     # the next finds none...
        assert b.rounds == 6 and t._region_retries['mc-1'] == 0
        self._half_an_hour_on(t)                                      # ...and is tried again early
        assert b.rounds == 7

    def test_a_failed_round_is_not_tried_again_until_the_next_is_due(self, tool):
        t = tool('[Regions]\nask_every_hours = 6\n')
        b = _radio(t, error=RuntimeError('too old'))
        t._ask_regions_when_due()
        _finish(t)
        t._region_next_check = 0
        t._ask_regions_when_due()
        _finish(t)
        assert b.rounds == 1

    def test_the_schedule_setting(self, tool):
        assert tool('[Regions]\nask_every_hours = 0.2\n')._region_ask_hours == 1.0     # never more often than hourly
        assert tool('[Regions]\nask_every_hours = 6\n')._region_ask_hours == 6.0
        assert tool('[Regions]\nask_every_hours = soon\n')._region_ask_hours == 24.0   # unreadable: as if not set
        assert tool('[Regions]\nask_every_hours =\n')._region_ask_hours == 24.0
        assert tool('[Regions]\nask_every_hours = -3\n')._region_ask_hours == 0.0


# ── Shown ─────────────────────────────────────────────────────────

class TestShown:
    @pytest.fixture(autouse=True)
    def _need_crypto(self):
        pytest.importorskip('Crypto')

    def _site(self, tmp_db, names=('ex',), stored=()):
        from tests import test_web as tw
        for row in stored:
            tmp_db.log_packet(row)
        orch, app, client = tw.make(tmp_db, feed=list(stored))
        orch.regions = RegionBook(names)
        orch.region_generation = 1
        orch.asked = []
        orch.region_job = lambda: {'running': False}
        orch.get_meshcore_devices = lambda: [{'device_id': 'mc-1', 'device_name': 'Our station'}]

        def start(device_id=None):
            orch.asked.append(device_id)
            return dict(orch.start_result)
        orch.start_result = {'success': True}
        orch.start_region_discovery = start
        from meshconsole.web import create_app
        app = create_app(orch)
        return orch, app.test_client(), tw

    def _overheard(self, tw, payload, region, minutes_ago=2):
        raw = heard_frame(payload, region)
        return tw._packet('mc:mesh', 'broadcast', 'GRP_TXT', minutes_ago, backend='meshcore', raw=raw)

    def test_a_message_sent_to_a_region_says_which_in_chat(self, tmp_db):
        from tests import test_web as tw
        rows = [self._overheard(tw, craft('#exeter', 'Ann: only here', int(time.time()) - 120), 'ex', 2),
                self._overheard(tw, craft('#exeter', 'Bob: everywhere', int(time.time()) - 60), None, 1),
                self._overheard(tw, craft('#exeter', 'Cat: elsewhere', int(time.time()) - 30), 'devon', 0)]
        orch, client, tw = self._site(tmp_db, stored=rows)
        msgs = {m['from_id']: m for m in client.get('/channel-messages/%23exeter').get_json()['messages']}
        assert msgs['Ann']['scoped'] is True and msgs['Ann']['region'] == 'ex'
        assert 'scoped' not in msgs['Bob'] and 'region' not in msgs['Bob']
        assert msgs['Cat']['scoped'] is True and 'region' not in msgs['Cat']       # a region this station cannot name

    def test_a_packet_sent_to_a_region_says_which(self, tmp_db):
        from tests import test_web as tw
        rows = [self._overheard(tw, craft('#exeter', 'Ann: only here', int(time.time()) - 120), 'ex')]
        orch, client, tw = self._site(tmp_db, stored=rows)
        (pkt,) = [p for p in client.get('/packets?port_filter=GRP_TXT').get_json()['packets']]
        assert pkt['scoped'] is True and pkt['region'] == 'ex'

    def test_a_message_on_the_stations_own_channel_says_which(self, tmp_db):
        from tests import test_web as tw
        payload = craft('#exeter', 'Ann: only here')
        scope = {'code': firmware_code('ex', GRP_TXT, payload), 'type': GRP_TXT, 'payload': payload.hex()}
        row = tw._packet('Ann', 'channel:exeter', 'TEXT_MESSAGE', 2, backend='meshcore', text='Ann: only here',
                         raw={'path': 'aabb', 'path_len': 2, 'scope': scope})
        plain = tw._packet('Bob', 'channel:exeter', 'TEXT_MESSAGE', 1, backend='meshcore', text='Bob: everywhere',
                           raw={'path': 'aabb', 'path_len': 2})
        for m in (row, plain):
            tmp_db.log_message(m['timestamp'], m['from_id'], m['to_id'], m['port_name'], m['message'], backend='meshcore')
        orch, client, tw = self._site(tmp_db, stored=[row, plain])
        msgs = {m['from_id']: m for m in client.get('/channel-messages/exeter').get_json()['messages']}
        assert msgs['Ann'].get('region') == 'ex' and msgs['Ann']['scoped'] is True
        assert 'scoped' not in msgs['Bob']

    def test_the_regions_page_lists_what_was_said_and_what_was_heard(self, tmp_db):
        from tests import test_web as tw
        now = datetime.now().isoformat()
        tmp_db.store_region_answers('mc-1', [said(KEY_B, answered=False, snr=-4.0), said(KEY_A, ['ex', 'sw'])], now)
        once = craft('#exeter', 'Ann: only here', int(time.time()) - 120)
        rows = [self._overheard(tw, once, 'ex', 3), self._overheard(tw, once, 'ex', 2),          # heard twice: one packet
                self._overheard(tw, craft('#exeter', 'Cat: elsewhere', int(time.time()) - 30), 'devon', 1),
                self._overheard(tw, craft('#exeter', 'Bob: everywhere', int(time.time()) - 60), None, 1)]
        orch, client, tw = self._site(tmp_db, names=('ex', 'sw', 'uk', '$family'), stored=rows)
        body = client.get('/api/regions').get_json()
        assert body['heard'] == {'hours': 168, 'scoped': 2, 'unnamed': 1}
        quiet = {'heard': 0, 'last_heard': None, 'unread': 0, 'channels': []}
        # The busiest first, then the ones more repeaters pass on.
        assert body['regions'] == [
            {'name': 'ex', 'repeaters': 1, 'private': False, 'heard': 1, 'last_heard': rows[0]['timestamp'], 'unread': 0,
             'channels': [{'name': '#exeter', 'count': 1, 'last_heard': rows[0]['timestamp']}]},
            {'name': 'sw', 'repeaters': 1, 'private': False, **quiet},
            {'name': '$family', 'repeaters': 0, 'private': True, **quiet},
            {'name': 'uk', 'repeaters': 0, 'private': False, **quiet}]
        assert body['unnamed'] == {'heard': 1, 'last_heard': rows[2]['timestamp'], 'unread': 0,
                                   'channels': [{'name': '#exeter', 'count': 1, 'last_heard': rows[2]['timestamp']}]}
        assert [(m['region'], m['channel'], m['from_id'], m['message'], m['hops']) for m in body['messages']] == [
            ('', '#exeter', 'Cat', 'Cat: elsewhere', 2), ('ex', '#exeter', 'Ann', 'Ann: only here', 2)]     # the newest first
        assert all(isinstance(m['packet_id'], int) and m['timestamp'] for m in body['messages'])
        assert [r['id'] for r in body['repeaters']] == [f'mc:{KEY_A[:12]}', f'mc:{KEY_B[:12]}']
        by_id = {r['id']: r for r in body['repeaters']}
        a, b = by_id[f'mc:{KEY_A[:12]}'], by_id[f'mc:{KEY_B[:12]}']
        assert a['regions'] == ['ex', 'sw'] and a['answered'] is True and a['unscoped'] is True and a['device_name'] == 'Our station'
        assert b['regions'] == [] and b['answered'] is False and b['answered_at'] is None and b['note'] == 'it did not answer'
        assert body['asks'] == [{'device_id': 'mc-1', 'device_name': 'Our station', 'asked_at': now, 'found': 2, 'note': ''}]
        assert body['job'] == {'running': False}

    def test_nothing_known_is_an_empty_page(self, tmp_db):
        orch, client, tw = self._site(tmp_db, names=())
        body = client.get('/api/regions').get_json()
        assert body['regions'] == [] and body['repeaters'] == [] and body['asks'] == [] and body['messages'] == []
        assert body['heard'] == {'hours': 168, 'scoped': 0, 'unnamed': 0}
        assert body['unnamed'] == {'heard': 0, 'last_heard': None, 'unread': 0, 'channels': []}

    def test_every_channel_heard_in_a_region_is_listed_with_its_messages(self, tmp_db):
        from tests import test_web as tw
        now = int(time.time())
        own = craft('Public', 'Eve: on our own channel', now - 240)
        own_row = tw._packet('Eve', 'channel:Public', 'TEXT_MESSAGE', 4, backend='meshcore', text='Eve: on our own channel',
                             raw={'path': '56', 'path_len': 1,
                                  'scope': {'code': firmware_code('ex', GRP_TXT, own), 'type': GRP_TXT, 'payload': own.hex()}})
        secret = bytes([0x99]) + os.urandom(34)                       # a channel this station holds no key for
        rows = [self._overheard(tw, craft('#exeter', 'Ann: one', now - 600), 'ex', 10),
                self._overheard(tw, craft('#exeter', 'Bob: two', now - 540), 'ex', 9),
                self._overheard(tw, craft('#devon', 'Cat: three', now - 480), 'ex', 8),
                self._overheard(tw, craft('#devon', 'Dan: four', now - 420), 'sw', 7),
                self._overheard(tw, craft('#devon', 'Old: not sent to a region', now - 400), None, 6),
                self._overheard(tw, secret, 'ex', 5),
                own_row]
        orch, client, tw = self._site(tmp_db, names=('ex', 'sw'), stored=rows)
        body = client.get('/api/regions').get_json()
        ex, sw = body['regions']
        assert (ex['name'], ex['heard'], ex['unread']) == ('ex', 5, 1) and ex['last_heard'] == own_row['timestamp']
        assert [(c['name'], c['count']) for c in ex['channels']] == [('#exeter', 2), ('#devon', 1), ('Public', 1)]
        assert (sw['name'], sw['heard'], sw['unread']) == ('sw', 1, 0)
        assert [(c['name'], c['count']) for c in sw['channels']] == [('#devon', 1)]
        assert [(m['region'], m['channel'], m['from_id']) for m in body['messages']] == [
            ('ex', 'Public', 'Eve'), ('sw', '#devon', 'Dan'), ('ex', '#devon', 'Cat'), ('ex', '#exeter', 'Bob'), ('ex', '#exeter', 'Ann')]
        assert body['heard'] == {'hours': 168, 'scoped': 6, 'unnamed': 0}

    def test_a_region_named_later_names_what_was_already_heard(self, tmp_db):
        from tests import test_web as tw
        rows = [self._overheard(tw, craft('#exeter', 'Ann: only here', int(time.time()) - 120), 'ex')]
        orch, client, tw = self._site(tmp_db, names=(), stored=rows)
        body = client.get('/api/regions').get_json()
        assert body['regions'] == [] and body['unnamed']['heard'] == 1 and body['messages'][0]['region'] == ''
        orch.regions.replace(['ex'])
        orch.region_generation += 1
        body = client.get('/api/regions').get_json()
        assert body['regions'][0]['heard'] == 1 and body['unnamed']['heard'] == 0 and body['messages'][0]['region'] == 'ex'

    def test_what_is_older_than_a_week_is_not_counted(self, tmp_db):
        from tests import test_web as tw
        rows = [self._overheard(tw, craft('#exeter', 'Ann: long ago', int(time.time()) - 8 * 86400), 'ex', 8 * 24 * 60),
                self._overheard(tw, craft('#exeter', 'Ann: today', int(time.time()) - 60), 'ex', 1)]
        orch, client, tw = self._site(tmp_db, stored=rows)
        body = client.get('/api/regions').get_json()
        assert body['regions'][0]['heard'] == 1 and [m['message'] for m in body['messages']] == ['Ann: today']

    def test_asking_is_for_the_signed_in_operator(self, tmp_db):
        orch, client, tw = self._site(tmp_db)
        assert client.post('/meshcore/discover-regions', json={}, headers=tw.CSRF).status_code in (401, 403)
        assert orch.asked == []
        tw.login(client)
        assert client.post('/meshcore/discover-regions', json={}, headers=tw.CSRF).get_json() == {'success': True}
        assert client.post('/meshcore/discover-regions', json={'device_id': 'mc-1'}, headers=tw.CSRF).status_code == 200
        assert orch.asked == [None, 'mc-1']

    def test_a_round_under_way_or_no_radio_is_said_plainly(self, tmp_db):
        orch, client, tw = self._site(tmp_db)
        tw.login(client)
        orch.start_result = {'success': False, 'busy': True, 'error': 'Nearby repeaters are already being asked'}
        assert client.post('/meshcore/discover-regions', json={}, headers=tw.CSRF).status_code == 409
        orch.start_result = {'success': False, 'error': 'No MeshCore radio is connected'}
        r = client.post('/meshcore/discover-regions', json={}, headers=tw.CSRF)
        assert r.status_code == 503 and r.get_json()['error'] == 'No MeshCore radio is connected'


# ── The panel's wording ───────────────────────────────────────────

NODE = shutil.which('node')
JS = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'src', 'meshconsole', 'static', 'js'))
PANEL = os.path.join(JS, 'views', 'tools', 'regions.js')

HARNESS = r"""
import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';
const m = await import(pathToFileURL(process.argv[2]).href);

// What a repeater said
assert.deepEqual(m.repeaterSays({ regions: ['ex', 'sw'], unscoped: true, answered: true, answered_at: 't' }), { chips: ['ex', 'sw'], note: '' });
assert.deepEqual(m.repeaterSays({ regions: [], unscoped: true, answered: true, answered_at: 't' }), { chips: [], note: 'No region set' });
assert.equal(m.repeaterSays({ regions: ['ex'], unscoped: false, answered: true, answered_at: 't' }).note, 'Does not pass on messages sent to no region');
assert.equal(m.repeaterSays({ regions: ['ex'], unscoped: true, answered: false, answered_at: 't' }).note, 'Did not answer the last time it was asked');
assert.deepEqual(m.repeaterSays({ regions: ['ex'], unscoped: true, answered: false, answered_at: 't' }).chips, ['ex']);
assert.deepEqual(m.repeaterSays({ regions: [], answered: false, answered_at: null, note: 'it did not answer' }), { chips: [], note: 'It did not answer' });
assert.deepEqual(m.repeaterSays({ answered_at: null }), { chips: [], note: 'No answer yet' });

// What was heard
assert.equal(m.heardLine({ hours: 24, scoped: 0, unnamed: 0 }), 'Nothing sent to a region was heard in the last 24 hours.');
assert.equal(m.heardLine(undefined), 'Nothing sent to a region was heard in the last 24 hours.');
assert.equal(m.heardLine({ hours: 24, scoped: 1, unnamed: 0 }), '1 packet sent to a region was heard in the last 24 hours.');
assert.equal(m.heardLine({ hours: 24, scoped: 14, unnamed: 0 }), '14 packets sent to a region were heard in the last 24 hours.');
assert.equal(m.heardLine({ hours: 24, scoped: 14, unnamed: 3 }), '14 packets sent to a region were heard in the last 24 hours, 3 of them to a region this station does not know the name of.');
assert.equal(m.heardLine({ hours: 24, scoped: 2, unnamed: 2 }), '2 packets sent to a region were heard in the last 24 hours, all to a region this station does not know the name of.');
assert.equal(m.heardLine({ hours: 24, scoped: 1, unnamed: 1 }), '1 packet sent to a region was heard in the last 24 hours, to a region this station does not know the name of.');
assert.equal(m.heardLine({ hours: 168, scoped: 0, unnamed: 0 }), 'Nothing sent to a region was heard in the last 7 days.');
assert.equal(m.heardLine({ hours: 168, scoped: 3, unnamed: 0 }), '3 packets sent to a region were heard in the last 7 days.');
assert.equal(m.spanWords(1), '1 hour');
assert.equal(m.spanWords(36), '36 hours');
assert.equal(m.spanWords(48), '2 days');

// A message is shown without the name it begins with
assert.equal(m.messageText({ from_id: 'Ann', message: 'Ann: hello: there' }), 'hello: there');
assert.equal(m.messageText({ from_id: 'channel', message: 'no name in this one' }), 'no name in this one');
assert.equal(m.messageText({ from_id: 'Ann', message: 'Annabel: hello' }), 'Annabel: hello');
assert.equal(m.messageText({}), '');

// The regions the listed messages were sent to, busiest first
assert.deepEqual(m.regionCounts([{ region: 'sw' }, { region: 'ex' }, { region: '' }, { region: 'ex' }, {}]), [['', 2], ['ex', 2], ['sw', 1]]);
assert.deepEqual(m.regionCounts([]), []);
console.log('ok');
"""


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_the_panels_wording(tmp_path):
    harness = tmp_path / 'harness.mjs'
    harness.write_text(HARNESS)
    done = subprocess.run([NODE, str(harness), PANEL], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == 'ok'


class TestPanelSource:
    def _read(self, *parts):
        with open(os.path.join(JS, *parts), encoding='utf-8') as f:
            return f.read()

    def test_tools_offers_regions(self):
        tools = self._read('views', 'tools.js')
        assert "id: 'regions'" in tools and "createRegions(ctx)" in tools

    def test_asking_needs_a_sign_in_and_station_set_up_hints_are_the_operators(self):
        panel = self._read('views', 'tools', 'regions.js')
        assert "ctx.requireAuth('Sign in to ask nearby repeaters.')" in panel
        hint = panel.index('ask_every_hours')
        assert 'ctx.isAuthed()' in panel[panel.rindex('<p class="tl-foot">', 0, hint):hint]

    def test_the_pages_rows_do_not_restyle_another_tools(self):
        # Traceroute's form lays itself out with .tl-row; the regions page has its own names.
        with open(os.path.join(JS, '..', 'css', 'views', 'tools.css'), encoding='utf-8') as f:
            css = f.read()
        assert css.count('.tl-row {') == 1 and 'display: flex' in css[css.index('.tl-row {'):css.index('.tl-row {') + 60]
        assert 'tl-row' not in self._read('views', 'tools', 'regions.js')

    def test_the_messages_sent_to_a_region_are_listed_with_ways_into_their_chat(self):
        panel = self._read('views', 'tools', 'regions.js')
        assert 'messagesCard()' in panel and "#/chat?channel=${encodeURIComponent(channel)}&backend=meshcore" in panel
        assert 'ctx.packets.senderRef(m.from_id' in panel and 'data-msg-packet' in panel

    def test_chat_and_the_packet_panel_say_the_region(self):
        chat = self._read('views', 'chat.js')
        assert 'm.region' in chat and 'm.scoped' in chat
        assert 'p.scoped' in self._read('components', 'packet-detail.js')
