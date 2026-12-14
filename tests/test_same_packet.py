"""Which stored rows are the same packet."""

import hashlib

from meshconsole.same_packet import message_key, packet_key


def mc(raw):
    return {'backend': 'meshcore'}, raw


class TestMeshCore:
    def test_copies_of_one_packet_share_a_key_whatever_their_path(self):
        a = packet_key(*mc({'pkt_hash': 0x1A2B3C4D, 'payload_type': 2, 'path': '8157a0', 'snr': -2.0}))
        b = packet_key(*mc({'pkt_hash': 0x1A2B3C4D, 'payload_type': 2, 'path': '8157a044', 'snr': 11.25}))
        assert a == b == 'mc:p:2:1a2b3c4d'

    def test_another_payload_is_another_packet(self):
        a = packet_key(*mc({'pkt_hash': 1, 'payload_type': 2}))
        assert a != packet_key(*mc({'pkt_hash': 2, 'payload_type': 2}))
        assert a != packet_key(*mc({'pkt_hash': 1, 'payload_type': 5}))

    def test_a_hash_of_zero_is_a_hash(self):
        assert packet_key(*mc({'pkt_hash': 0, 'payload_type': 4})) == 'mc:p:4:00000000'

    def test_a_delivered_channel_message_goes_by_what_it_says(self):
        raw = {'type': 'CHAN', 'channel_idx': 0, 'sender_timestamp': 1797276407, 'text': 'Hill Top: net at 8'}
        assert packet_key(*mc(raw)) == message_key(1797276407, 'Hill Top: net at 8')
        # the same words sent at another time are another message
        assert packet_key(*mc(dict(raw, sender_timestamp=1797276408))) != packet_key(*mc(raw))

    def test_the_message_key_is_the_number_the_radio_library_gives(self):
        sent, text = 1797276407, 'Hill Top: tea ☕ at four'
        number = int.from_bytes(hashlib.sha256(sent.to_bytes(4, 'little') + text.encode()).digest()[:4], 'little')
        assert message_key(sent, text) == f'mc:m:{number:08x}'

    def test_a_private_message_has_no_key(self):
        raw = {'type': 'PRIV', 'pubkey_prefix': 'aabbccddeeff', 'sender_timestamp': 1797276407, 'text': 'hello'}
        assert packet_key(*mc(raw)) == ''

    def test_nothing_to_go_by(self):
        assert packet_key(*mc({})) == ''
        assert packet_key(*mc({'pkt_hash': 'abc'})) == ''
        assert packet_key({'backend': 'meshcore'}, None) == ''
        assert message_key(None, 'x') == '' and message_key(5, '') == '' and message_key(True, 'x') == ''
        assert message_key(-1, 'x') == message_key(0xFFFFFFFF, 'x')        # never raises on an odd time


class TestMeshtastic:
    def test_two_radios_hearing_one_packet(self):
        a = packet_key({'backend': 'meshtastic'}, {'from': 0xFA9DC488, 'id': 123456, 'rxSnr': 5.0})
        b = packet_key({'backend': 'meshtastic'}, {'from': 0xFA9DC488, 'id': 123456, 'rxSnr': -3.0})
        assert a == b == 'mt:fa9dc488:0001e240'

    def test_sender_and_number_both_count(self):
        a = packet_key({'backend': 'meshtastic'}, {'from': 1, 'id': 7})
        assert a != packet_key({'backend': 'meshtastic'}, {'from': 2, 'id': 7})
        assert a != packet_key({'backend': 'meshtastic'}, {'from': 1, 'id': 8})

    def test_no_number_no_key(self):
        assert packet_key({'backend': 'meshtastic'}, {'from': 1, 'id': 0}) == ''
        assert packet_key({'backend': 'meshtastic'}, {'from': 1}) == ''
        assert packet_key({'backend': 'meshtastic'}, {'id': 9}) == ''
