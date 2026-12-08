"""Recognising and reading overheard MeshCore group channels by name.

The on-air format and keying are taken from the MeshCore library the radios
run; these tests craft packets the same way the firmware would and check the
decoder recovers them, rejects wrong keys, and never decodes a channel whose
name it does not hold.
"""

from hashlib import sha256

import pytest

from meshconsole import channel_names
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
        assert "#devon" in book.names()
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

    def test_exclude_covers_every_capitalisation(self):
        # Names are matched under any capitalisation, so leaving one out has to
        # work the same way: an operator lists it once.
        book = mc.ChannelBook(exclude=["#Emergency"])
        for form in ("#Emergency", "#emergency", "#EMERGENCY"):
            assert form not in book
            assert mc.decode_group(craft(form, "x"), book) is None
        assert mc.decode_group(craft("#devon", "still read"), book)["text"] == "still read"

    def test_emergency_is_recognised_so_it_shows_when_actually_heard(self):
        # Emergency/safety chat is read only when a radio actually overhears one
        # (never fabricated), which can be useful situational awareness; an
        # operator who would rather not see it can still exclude it.
        book = mc.ChannelBook()
        assert "#Emergency" in book and "#emergency" in book
        assert "#Emergency" not in mc.ChannelBook(exclude=["#Emergency"])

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

    def test_a_mac_match_alone_is_not_enough(self):
        # The MAC is two bytes, so with hundreds of names a stranger's packet
        # will now and then match one by chance.  What such a match decrypts to
        # is noise, and noise does not carry a believable send time.  Stand in
        # for that with packets whose MAC is right but whose time is not.
        book = mc.ChannelBook()
        assert mc.decode_group(craft("#devon", "hello", timestamp=0), book) is None
        assert mc.decode_group(craft("#devon", "hello", timestamp=946684800), book) is None      # 2000
        assert mc.decode_group(craft("#devon", "hello", timestamp=4102444800), book) is None     # 2100
        assert mc.decode_group(craft("#devon", "hello"), book)["text"] == "hello"

    def test_send_time_window(self):
        now = 1796750000
        assert mc.believable_send_time(now, now)
        assert mc.believable_send_time(mc.EARLIEST_SEND_TIME, now)       # a clock never set
        assert mc.believable_send_time(now + 86400, now)                 # a clock running ahead
        assert not mc.believable_send_time(mc.EARLIEST_SEND_TIME - 1, now)
        assert not mc.believable_send_time(now + mc.CLOCK_AHEAD_ALLOWED + 1, now)

    def test_text_only_refuses_what_is_not_a_chat_message(self):
        # For a group *text* packet the plaintext must read as a message too.
        book = mc.ChannelBook()
        binary = "".join(chr(c) for c in range(1, 9))
        assert mc.decode_group(craft("#devon", binary), book)["is_text"] is False
        assert mc.decode_group(craft("#devon", binary), book, text_only=True) is None
        assert mc.decode_group(craft("#devon", "hi", flags=0x40), book, text_only=True) is None  # not plain text
        assert mc.decode_group(craft("#devon", "hi", flags=1), book, text_only=True)["text"] == "hi"   # a retry

    def test_other_scripts_and_emoji_are_text(self):
        book = mc.ChannelBook()
        for said in ("Bore da pawb — sut mae'r tywydd?", "Grüße aus Köln", "👍👍👍", "👨‍👩‍👧 on the hill"):
            got = mc.decode_group(craft("#devon", said), book, text_only=True)
            assert got and got["text"] == said and got["is_text"] is True

    def test_foreign_traffic_is_never_given_a_name(self):
        # Thousands of packets from channels we know nothing about: none may
        # come back labelled with one of ours.
        import random
        rng = random.Random(20261208)
        book = mc.ChannelBook()
        for _ in range(4000):
            pkt = bytes(rng.getrandbits(8) for _ in range(1 + 2 + 32))
            assert mc.decode_group(pkt, book, text_only=True) is None


class TestBuiltinNames:
    def test_names_are_well_formed_and_unique(self):
        names = channel_names.builtin_names()
        assert len(names) == len(set(names)) and len(names) > 500
        for name in names:
            assert name.startswith("#") and len(name) > 2
            assert " " not in name and name == name.strip()

    def test_a_name_of_several_words_is_spelled_each_usual_way(self):
        assert channel_names.spellings("devon") == ["devon"]
        assert channel_names.spellings("isle of wight") == ["IsleOfWight", "IsleofWight", "isle-of-wight"]
        assert channel_names.spellings("south west") == ["SouthWest", "south-west"]

    def test_channels_are_recognised_as_they_are_really_written(self):
        # Lowercase is the norm on air; capitals, hyphens and run-together words
        # all turn up, as do an area's side channels.
        book = mc.ChannelBook()
        for name in ("#devon", "#Devon", "#cornwall", "#southwest", "#SouthWest", "#south-west",
                     "#isleofwight", "#IsleOfWight", "#isle-of-wight", "#high-wycombe",
                     "#cornwallanddevon", "#CornwallandDevon", "#StAustell", "#WestCountry",
                     "#Westcountry", "#devon-chat", "#walesandwest-chat", "#essexmesh",
                     "#yorkshire", "#scotland", "#london", "#northwest", "#greatermanchester",
                     "#weather", "#news", "#ping", "#bot", "#wardriving", "#hamradio",
                     "#MeshCore", "#meshcore", "#MeshCQ", "#meshcq", "#mc-radar", "#uk", "#UK",
                     "#public", "#Public", "#test", "#testing", "#chat", "#general"):
            assert name in book, name
            assert mc.decode_group(craft(name, "M0ABC: hello"), book, text_only=True)["channel_name"] == name

    def test_the_list_stays_a_list_of_public_names(self):
        # Subjects and places only: a few thousand spellings at most, so only a
        # handful ever share a channel-hash byte.
        book = mc.ChannelBook()
        sizes = [len(book.candidates("%02x" % b)) for b in range(256)]
        assert sum(sizes) < 4000 and max(sizes) < 40


class TestActivityHash:
    def test_hash_needs_no_key(self):
        assert mc.group_channel_hash(b"\xf0rest of packet ignored") == "f0"
        assert mc.group_channel_hash("f0aabb") == "f0"

    def test_hash_of_empty_or_bad_is_none(self):
        assert mc.group_channel_hash(b"") is None
        assert mc.group_channel_hash("zz") is None
        assert mc.group_channel_hash(None) is None
