"""What an overheard MeshCore packet says about its two ends."""

import asyncio

import pytest

from meshconsole.meshcore_rx import UNKNOWN_SENDER, rx_parties, sender_prefix

KEY = 'c0ffee1234567890' * 4            # a 32-byte public key, in hex
MAC_AND_CIPHER = 'beef' + '5a' * 20


def raw(kind, payload):
    return {'payload_typename': kind, 'pkt_payload': payload}


class TestParties:
    @pytest.mark.parametrize('kind', ['REQ', 'RESPONSE', 'TXT_MSG', 'PATH'])
    def test_hashed_types_give_destination_then_source(self, kind):
        assert rx_parties(raw(kind, '2F' + 'a7' + MAC_AND_CIPHER)) == {'dest_hash': '2f', 'src_hash': 'a7'}

    def test_anon_request_names_its_sender_by_key(self):
        parties = rx_parties(raw('ANON_REQ', 'd2' + KEY.upper() + MAC_AND_CIPHER))
        assert parties == {'dest_hash': 'd2', 'src_key': KEY}
        assert sender_prefix(raw('ANON_REQ', 'd2' + KEY + MAC_AND_CIPHER)) == KEY[:12]

    def test_bytes_are_read_like_hex(self):
        """The radio library gives the payload as bytes; it is hex once stored."""
        as_bytes = bytes.fromhex('d2' + KEY + MAC_AND_CIPHER)
        for payload in (as_bytes, bytearray(as_bytes), memoryview(as_bytes)):
            assert rx_parties(raw('ANON_REQ', payload)) == {'dest_hash': 'd2', 'src_key': KEY}
            assert sender_prefix(raw('ANON_REQ', payload)) == KEY[:12]
        assert rx_parties(raw('REQ', bytes.fromhex('2fa7' + MAC_AND_CIPHER))) == {'dest_hash': '2f', 'src_hash': 'a7'}
        assert rx_parties(raw('GRP_DATA', bytes.fromhex('f0' + MAC_AND_CIPHER))) == {'channel_hash': 'f0'}
        assert rx_parties(raw('REQ', b'')) == {} and rx_parties(raw('REQ', b'\x2f')) == {}

    def test_only_an_anon_request_names_a_sender_exactly(self):
        for kind in ('REQ', 'RESPONSE', 'PATH', 'GRP_DATA', 'ADVERT', 'TRACE', 'ACK'):
            assert sender_prefix(raw(kind, 'd2' + KEY + MAC_AND_CIPHER)) == ''

    @pytest.mark.parametrize('kind', ['GRP_TXT', 'GRP_DATA'])
    def test_group_types_give_a_channel(self, kind):
        assert rx_parties(raw(kind, 'F0' + MAC_AND_CIPHER)) == {'channel_hash': 'f0'}

    def test_types_with_nothing_in_the_clear(self):
        for kind in ('ADVERT', 'ACK', 'TRACE', 'CONTROL', '', None, 'SOMETHING_NEW'):
            assert rx_parties(raw(kind, 'aabbccdd' * 10)) == {}

    @pytest.mark.parametrize('entry', [
        None, 'REQ', [], {}, {'payload_typename': 'REQ'},
        {'payload_typename': 'REQ', 'pkt_payload': None},
        {'payload_typename': 'REQ', 'pkt_payload': 1234},
        {'payload_typename': 'REQ', 'pkt_payload': ''},
        {'payload_typename': 'REQ', 'pkt_payload': '2f'},            # too short for a source
        {'payload_typename': 'REQ', 'pkt_payload': 'zz11'},          # not hex
        {'payload_typename': 'REQ', 'pkt_payload': '2fzz'},
        {'payload_typename': 'GRP_DATA', 'pkt_payload': 'x'},
        {'payload_typename': 'ANON_REQ', 'pkt_payload': 'q2' + KEY},
    ])
    def test_malformed_entries_say_nothing(self, entry):
        assert rx_parties(entry) == {}
        assert sender_prefix(entry) == ''

    def test_anon_request_cut_short_still_gives_its_destination(self):
        assert rx_parties(raw('ANON_REQ', 'd2' + KEY[:40])) == {'dest_hash': 'd2'}

    def test_anon_request_with_a_blank_or_broken_key_names_nobody(self):
        assert rx_parties(raw('ANON_REQ', 'd2' + '0' * 64 + MAC_AND_CIPHER)) == {'dest_hash': 'd2'}
        assert rx_parties(raw('ANON_REQ', 'd2' + 'g' * 64 + MAC_AND_CIPHER)) == {'dest_hash': 'd2'}


# ── What the radio backend stores for them ────────────────────────

@pytest.fixture
def backend():
    import sys
    from tests.test_meshcore_backend import _install_fake_meshcore, _uninstall_fake_meshcore
    _install_fake_meshcore()
    sys.modules.pop('meshconsole.backend.meshcore', None)     # import it against the fake library
    try:
        from meshconsole.backend.meshcore import MeshCoreBackend
        b = MeshCoreBackend(connection_type='ble', address='AA:BB:CC:DD:EE:FF', pin='123456')
        b._local_node_id = 'mc:a1b2c3d4e5f6'
        b._local_pub_key = 'a1b2c3d4e5f6' + '00' * 26
        b._device_name = 'Our station'
        yield b
    finally:
        sys.modules.pop('meshconsole.backend.meshcore', None)
        _uninstall_fake_meshcore()


def overheard(backend, payload):
    from tests.test_meshcore_backend import FakeEvent, FakeEventType
    received = []
    backend.on_packet_received(received.append)
    entry = {'snr': 5.0, 'rssi': -90, 'path': 'aabb', 'path_len': 2, 'path_hash_size': 1, **payload}
    asyncio.run(backend._on_rx_log_data(FakeEvent(getattr(FakeEventType, 'RX_LOG_DATA', 'rx_log_data'), entry)))
    return received


class TestOverheardPacketsAreNotOurs:
    """The radio hears these in passing.  It sent none of them."""

    def test_anon_request_is_stored_under_its_caller(self, backend):
        (pkt,) = overheard(backend, raw('ANON_REQ', 'd2' + KEY + MAC_AND_CIPHER))
        assert pkt.port_name == 'ANON_REQ'
        assert pkt.from_id == f'mc:{KEY[:12]}'
        assert pkt.to_id == 'broadcast'

    def test_anon_request_arriving_as_bytes_is_stored_under_its_caller(self, backend):
        """What the real library delivers: pkt_payload is bytes at this point."""
        (pkt,) = overheard(backend, raw('ANON_REQ', bytes.fromhex('d2' + KEY + MAC_AND_CIPHER)))
        assert pkt.from_id == f'mc:{KEY[:12]}'
        (other,) = overheard(backend, raw('REQ', bytes.fromhex('2fa7' + MAC_AND_CIPHER)))[-1:]
        assert other.from_id == f'mc:{UNKNOWN_SENDER}'

    def test_anon_request_from_a_known_contact_carries_its_name(self, backend):
        backend._contacts[KEY[:12]] = {'adv_name': 'Hill Walker', 'pub_key_prefix': KEY[:12]}
        (pkt,) = overheard(backend, raw('ANON_REQ', 'd2' + KEY + MAC_AND_CIPHER))
        assert pkt.from_name == 'Hill Walker'

    @pytest.mark.parametrize('kind,port', [('REQ', 'ROUTING'), ('RESPONSE', 'ROUTING'), ('PATH', 'TRACEROUTE'),
                                           ('TRACE', 'TRACEROUTE'), ('GRP_DATA', 'GRP_DATA')])
    def test_packets_that_name_nobody_belong_to_the_mesh(self, backend, kind, port):
        (pkt,) = overheard(backend, raw(kind, '2fa7' + MAC_AND_CIPHER))
        assert pkt.port_name == port
        assert pkt.from_id == f'mc:{UNKNOWN_SENDER}'
        assert pkt.from_name == 'Mesh Network'

    @pytest.mark.parametrize('kind', ['REQ', 'RESPONSE', 'ANON_REQ', 'GRP_DATA', 'PATH'])
    def test_never_our_own_radio(self, backend, kind):
        (pkt,) = overheard(backend, raw(kind, 'd2' + KEY + MAC_AND_CIPHER))
        assert pkt.from_id != backend._local_node_id
        assert pkt.from_name != 'Our station'

    def test_a_request_is_not_given_its_callers_position(self, backend):
        backend._contacts[KEY[:12]] = {'adv_name': 'Hill Walker', 'pub_key_prefix': KEY[:12],
                                       'adv_lat': 50.5, 'adv_lon': -3.6}
        (pkt,) = overheard(backend, raw('ANON_REQ', 'd2' + KEY + MAC_AND_CIPHER))
        assert 'adv_lat' not in pkt.raw_packet and 'adv_lon' not in pkt.raw_packet

    def test_an_advert_without_coordinates_gets_the_last_known_ones(self, backend):
        backend._contacts[KEY[:12]] = {'adv_name': 'Ridge Repeater', 'pub_key_prefix': KEY[:12],
                                       'adv_lat': 50.5, 'adv_lon': -3.6}
        (pkt,) = overheard(backend, {**raw('ADVERT', KEY + '00' * 70), 'adv_name': 'Ridge Repeater', 'adv_key': KEY})
        assert (pkt.raw_packet['adv_lat'], pkt.raw_packet['adv_lon']) == (50.5, -3.6)

    def test_an_advert_is_still_from_its_advertiser(self, backend):
        (pkt,) = overheard(backend, {**raw('ADVERT', KEY + '00' * 70), 'adv_name': 'Ridge Repeater', 'adv_key': KEY})
        assert pkt.port_name == 'NODEINFO'
        assert pkt.from_id == f'mc:{KEY[:12]}'
        assert pkt.from_name == 'Ridge Repeater'


class TestOverheardChannelChatIsCaptured:
    """Group text on a channel we are NOT on used to be dropped; now it is kept
    (still encrypted) so the web layer can read it when the name is known."""

    def test_chat_on_an_unknown_channel_is_stored(self, backend):
        backend._channels = [{'channel_hash': 'f0', 'channel_name': 'test'}]
        (pkt,) = overheard(backend, raw('GRP_TXT', 'aa' + MAC_AND_CIPHER))
        assert pkt.port_name == 'GRP_TXT'
        assert pkt.from_id == f'mc:{UNKNOWN_SENDER}'       # group packets name no sender in the clear
        assert pkt.to_id == 'broadcast'
        assert pkt.raw_packet.get('pkt_payload') == 'aa' + MAC_AND_CIPHER

    def test_chat_on_our_own_channel_is_left_to_the_firmware(self, backend):
        # We are on channel f0; its messages arrive decrypted via CHANNEL_MSG_RECV,
        # so RX_LOG_DATA must not store a second, encrypted copy.
        backend._channels = [{'channel_hash': 'f0', 'channel_name': 'test'}]
        assert overheard(backend, raw('GRP_TXT', 'f0' + MAC_AND_CIPHER)) == []

    def test_chat_is_captured_when_we_hold_no_channels(self, backend):
        backend._channels = []
        assert len(overheard(backend, raw('GRP_TXT', 'aa' + MAC_AND_CIPHER))) == 1

    def test_bytes_payload_is_matched_against_our_channels(self, backend):
        backend._channels = [{'channel_hash': 'f0', 'channel_name': 'test'}]
        assert overheard(backend, raw('GRP_TXT', bytes.fromhex('f0' + MAC_AND_CIPHER))) == []
        assert len(overheard(backend, raw('GRP_TXT', bytes.fromhex('aa' + MAC_AND_CIPHER)))) == 1
