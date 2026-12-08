"""Recognising and reading overheard MeshCore group channels by name.

The on-air format and keying are taken from the MeshCore library the radios
run; these tests craft packets the same way the firmware would and check the
decoder recovers them, rejects wrong keys, and never decodes a channel whose
name it does not hold.
"""

from hashlib import sha256

import pytest

from meshconsole import meshcore_channels as mc

pytest.importorskip("Crypto", reason="pycryptodome is needed to decode channels")
from Crypto.Cipher import AES  # noqa: E402
from Crypto.Hash import HMAC, SHA256  # noqa: E402


def craft(name, text, timestamp=1796750000, flags=0):
    """A group packet (channel_hash | mac | AES-ECB ciphertext) the way a
    MeshCore radio builds one for a hashtag channel called ``name``."""
    secret = mc.derive_secret(name)
    plain = timestamp.to_bytes(4, "little") + bytes([flags]) + text.encode("utf-8")
    plain += b"\0" * ((-len(plain)) % 16)
    cipher = AES.new(secret, AES.MODE_ECB).encrypt(plain)
    h = HMAC.new(secret, digestmod=SHA256)
    h.update(cipher)
    return bytes.fromhex(sha256(secret).hexdigest()[:2]) + h.digest()[:2] + cipher


class TestDerivation:
    def test_key_is_sha256_of_name_truncated(self):
        assert mc.derive_secret("#Devon") == sha256(b"#Devon").digest()[:16]
        assert len(mc.derive_secret("#Devon")) == 16

    def test_hash_is_sha256_of_secret(self):
        s = mc.derive_secret("#Devon")
        assert mc.channel_hash_for("#Devon") == sha256(s).hexdigest()[:2]

    def test_names_are_case_sensitive(self):
        assert mc.channel_hash_for("#Devon") != mc.channel_hash_for("#devon")
        assert mc.derive_secret("#Devon") != mc.derive_secret("#devon")


class TestChannelBook:
    def test_curated_list_is_present_and_indexed(self):
        book = mc.ChannelBook()
        assert len(book) >= 40
        assert "#Devon" in book.names()
        cands = book.candidates(mc.channel_hash_for("#Devon"))
        assert any(name == "#Devon" for name, _ in cands)

    def test_operator_names_are_added(self):
        book = mc.ChannelBook(extra=["#MyVillageNet"])
        assert "#MyVillageNet" in book.names()
        assert book.candidates(mc.channel_hash_for("#MyVillageNet"))

    def test_blank_and_duplicate_names_are_ignored(self):
        book = mc.ChannelBook(extra=["", "  ", "#Devon"], curated=["#Devon"])
        assert book.names() == ["#Devon"]

    def test_exclude_drops_a_name_from_curated_or_extra(self):
        book = mc.ChannelBook(extra=["#Mine"], exclude=["#Devon", "#Mine"])
        assert "#Devon" not in book.names()        # removed from the curated list
        assert "#Mine" not in book.names()         # and an added name can be excluded too
        assert "#Devon" not in book and "#Mine" not in book
        # an excluded name never decodes, even with valid crypto
        assert mc.decode_group(craft("#Devon", "x"), book) is None

    def test_emergency_is_recognised_so_it_shows_when_actually_heard(self):
        # Emergency/safety chat is read only when a radio actually overhears one
        # (never fabricated), which can be useful situational awareness; an
        # operator who would rather not see it can still exclude it.
        names = mc.ChannelBook().names()
        assert "#Emergency" in names
        assert "#Emergency" not in mc.ChannelBook(exclude=["#Emergency"]).names()

    def test_membership_is_by_name(self):
        book = mc.ChannelBook()
        assert "#Devon" in book
        assert "#NotAChannelWeHold" not in book
        assert "#Devon" not in mc.ChannelBook(exclude=["#Devon"])

    def test_case_variants_are_recognised(self):
        # Seeded with one capitalisation; a radio running another is still read,
        # and the name reported back is the casing that was actually on air.
        book = mc.ChannelBook(curated=["#Devon"])
        assert mc.decode_group(craft("#devon", "lower"), book)["channel_name"] == "#devon"
        assert mc.decode_group(craft("#DEVON", "upper"), book)["channel_name"] == "#DEVON"
        assert "#devon" in book and "#DEVON" in book
        # ...but the generated variants do not pad the canonical list.
        assert book.names() == ["#Devon"]

    def test_case_variants_cover_a_missing_capitalisation(self):
        # #public is in the curated list; #PUBLIC is not written there, yet a
        # radio running it is recognised from the generated variants.
        book = mc.ChannelBook()
        assert mc.decode_group(craft("#PUBLIC", "hi"), book)["channel_name"] == "#PUBLIC"

    def test_multi_word_names_get_per_word_capitalisation(self):
        # A name written as several words is recognised title-cased, however it
        # was listed.
        book = mc.ChannelBook(extra=["#west country"])
        assert mc.decode_group(craft("#West Country", "hi"), book)["channel_name"] == "#West Country"
        assert mc.decode_group(craft("#west country", "hi"), book)["channel_name"] == "#west country"
        hyphen = mc.ChannelBook(extra=["#st-austell"])
        assert mc.decode_group(craft("#St-Austell", "hi"), hyphen)["channel_name"] == "#St-Austell"


class TestDecode:
    def test_round_trip_on_a_known_channel(self):
        book = mc.ChannelBook()
        got = mc.decode_group(craft("#Devon", "net at 8 on the hill"), book)
        assert got["channel_name"] == "#Devon"
        assert got["channel_hash"] == mc.channel_hash_for("#Devon")
        assert got["text"] == "net at 8 on the hill"
        assert got["is_text"] is True
        assert got["timestamp"] == 1796750000

    def test_accepts_a_hex_string_payload(self):
        book = mc.ChannelBook()
        assert mc.decode_group(craft("#Devon", "hi").hex(), book)["text"] == "hi"

    def test_operator_added_channel_decodes(self):
        book = mc.ChannelBook(extra=["#MyVillageNet"])
        assert mc.decode_group(craft("#MyVillageNet", "evening all"), book)["text"] == "evening all"

    def test_unknown_name_is_not_decoded_even_though_crypto_is_valid(self):
        # A real, correctly-encrypted packet, but on a channel not in the book.
        book = mc.ChannelBook(curated=["#Devon"])
        pkt = craft("#SomethingElse", "secret")
        assert mc.decode_group(pkt, book) is None
        # ...but its activity (the channel hash) is still visible.
        assert mc.group_channel_hash(pkt) == mc.channel_hash_for("#SomethingElse")

    def test_wrong_key_is_rejected_by_the_mac(self):
        # Same channel-hash byte, tampered ciphertext → MAC fails → no decode.
        book = mc.ChannelBook()
        pkt = bytearray(craft("#Devon", "tamper"))
        pkt[-1] ^= 0xFF
        assert mc.decode_group(bytes(pkt), book) is None

    def test_binary_plaintext_is_flagged_not_text(self):
        book = mc.ChannelBook(extra=["#DataChan"])
        secret = mc.derive_secret("#DataChan")
        plain = (1796750000).to_bytes(4, "little") + b"\x03" + bytes(range(16))
        plain += b"\0" * ((-len(plain)) % 16)
        cipher = AES.new(secret, AES.MODE_ECB).encrypt(plain)
        h = HMAC.new(secret, digestmod=SHA256); h.update(cipher)
        pkt = bytes.fromhex(mc.channel_hash_for("#DataChan")) + h.digest()[:2] + cipher
        got = mc.decode_group(pkt, book)
        assert got["channel_name"] == "#DataChan"
        assert got["is_text"] is False

    def test_short_or_garbage_payloads_are_safe(self):
        book = mc.ChannelBook()
        for bad in (b"", b"\x6c", b"\x6c\x00\x00", "zz", None, 123):
            assert mc.decode_group(bad, book) is None


class TestActivityHash:
    def test_hash_needs_no_key(self):
        assert mc.group_channel_hash(b"\xf0rest of packet ignored") == "f0"
        assert mc.group_channel_hash("f0aabb") == "f0"

    def test_hash_of_empty_or_bad_is_none(self):
        assert mc.group_channel_hash(b"") is None
        assert mc.group_channel_hash("zz") is None
        assert mc.group_channel_hash(None) is None
