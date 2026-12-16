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
        book = mc.ChannelBook(extra=["", "  ", "#Devon"], curated=["#Devon"], fixed=[])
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
        book = mc.ChannelBook(curated=["#Devon"], fixed=[])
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


def craft_public(text, timestamp=1796750000, flags=0):
    """A group packet on MeshCore's standing public channel, which is keyed by a
    fixed value rather than by hashing a name."""
    key = mc.PUBLIC_CHANNEL_KEY
    plain = timestamp.to_bytes(4, "little") + bytes([flags]) + text.encode("utf-8")
    plain += b"\0" * ((-len(plain)) % 16)
    cipher = AES.new(key, AES.MODE_ECB).encrypt(plain)
    h = HMAC.new(key, digestmod=SHA256)
    h.update(cipher)
    return bytes.fromhex(sha256(key).hexdigest()[:2]) + h.digest()[:2] + cipher


class TestPublicChannel:
    """MeshCore's public channel is matched by its fixed, published key, so
    overheard public chat reads like a hashtag channel without hashing a name."""

    def test_public_key_is_the_published_constant(self):
        import base64
        assert mc.PUBLIC_CHANNEL_KEY == base64.b64decode("izOH6cXN6mrJ5e26oRXNcg==")
        assert len(mc.PUBLIC_CHANNEL_KEY) == 16

    def test_public_is_indexed_under_its_keys_hash_not_its_name(self):
        book = mc.ChannelBook()
        key_hash = mc.derive_hash(mc.PUBLIC_CHANNEL_KEY)
        assert any(name == "Public" for name, _ in book.candidates(key_hash))
        # it is keyed by the fixed key, not by hashing the word "Public"
        assert key_hash != mc.channel_hash_for("Public")
        assert "Public" in book and "Public" in book.names()

    def test_overheard_public_chat_is_read(self):
        book = mc.ChannelBook()
        got = mc.decode_group(craft_public("Ana: morning all"), book, text_only=True)
        assert got["channel_name"] == "Public"
        assert got["text"] == "Ana: morning all"
        assert got["is_text"]

    def test_decode_returns_the_key_it_read_with(self):
        # The caller needs the actual key to tell whether a radio is on the
        # channel: the fixed value for Public, the name's for a hashtag channel.
        book = mc.ChannelBook()
        assert mc.decode_group(craft_public("x: hi"), book)["key"] == mc.PUBLIC_CHANNEL_KEY
        assert mc.decode_group(craft("#Devon", "net"), book)["key"] == mc.derive_secret("#Devon")

    def test_public_sits_alongside_hashtag_names_on_the_same_hash_byte(self):
        # The public key's hash byte is also reachable by hashtag names; both are
        # tried and the MAC tells them apart, so neither masks the other.
        book = mc.ChannelBook(extra=["#eastanglia"])
        key_hash = mc.derive_hash(mc.PUBLIC_CHANNEL_KEY)
        names = {name for name, _ in book.candidates(key_hash)}
        assert "Public" in names
        assert mc.decode_group(craft_public("x: hi"), book)["channel_name"] == "Public"

    def test_a_stranger_packet_is_not_labelled_public(self):
        # A random packet on the public hash byte that is not public traffic must
        # not be read as Public: the MAC and the believable-time check both guard.
        book = mc.ChannelBook()
        key_hash = mc.derive_hash(mc.PUBLIC_CHANNEL_KEY)
        junk = bytes.fromhex(key_hash) + b"\x00\x00" + b"\x11" * 32
        assert mc.decode_group(junk, book) is None

    def test_operator_can_exclude_public(self):
        book = mc.ChannelBook(exclude=["Public"])
        assert "Public" not in book
        assert "Public" not in book.names()
        assert mc.decode_group(craft_public("x: hi"), book) is None

    def test_a_book_can_be_built_with_no_fixed_channels(self):
        book = mc.ChannelBook(fixed=[])
        assert "Public" not in book
        assert mc.decode_group(craft_public("x: hi"), book) is None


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
                     "#MeshCore", "#meshcore", "#pmr446", "#echo", "#uk", "#UK",
                     "#public", "#Public", "#test", "#testing", "#chat", "#general"):
            assert name in book, name
            assert mc.decode_group(craft(name, "M0ABC: hello"), book, text_only=True)["channel_name"] == name

    def test_built_in_names_are_subjects_and_places_only(self):
        # Plain words and places on the map: no group's own channel is built
        # in.  Those are learned from the air instead.
        book = mc.ChannelBook()
        for name in ("#our-club-net", "#g4abc", "#smithfamily"):
            assert name not in book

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


class TestLearningFromChat:
    """Channel names people mention in open chat are recognised from then on."""

    def test_names_are_picked_out_of_a_message(self):
        said = "Evening all, we're on #Our-Village now (also #net2 and #sw_hams)."
        assert mc.mentioned_channels(said) == ["#Our-Village", "#net2", "#sw_hams"]

    def test_what_is_not_a_channel_is_left_alone(self):
        for said in ("I came #1 in the contest", "hop #23 was the weak one", "C#minor",
                     "see https://example.org/page#section", "https://example.org/#chat",
                     "it&#39;s fine", "##notes", "# heading", "#a", None, ""):
            assert mc.mentioned_channels(said) == [], said

    def test_a_mentioned_channel_is_read_once_heard(self):
        book = mc.ChannelBook()
        pkt = craft("#our-village", "M0ABC: anyone about?")
        assert mc.decode_group(pkt, book, text_only=True) is None
        assert book.learn("try #our-village this evening") == 1
        assert book.learned() == ["#our-village"]
        assert mc.decode_group(pkt, book, text_only=True)["channel_name"] == "#our-village"
        # ...in whatever capitalisation it is really running
        assert mc.decode_group(craft("#Our-Village", "hi"), book)["channel_name"] == "#Our-Village"

    def test_learning_the_same_or_a_known_name_adds_nothing(self):
        book = mc.ChannelBook()
        assert book.learn("join #our-village") == 1
        assert book.learn("is #our-village busy?") == 0
        assert book.learn("try #devon or #Devon") == 0          # already built in
        assert book.learned() == ["#our-village"]

    def test_an_excluded_name_is_never_learned(self):
        book = mc.ChannelBook(exclude=["#our-village"])
        assert book.learn("we are on #Our-Village") == 0
        assert "#Our-Village" not in book
        assert mc.decode_group(craft("#Our-Village", "x"), book) is None

    def test_names_remembered_from_an_earlier_run_are_read_at_once(self):
        book = mc.ChannelBook(remembered=["#our-village"])
        assert book.learned() == ["#our-village"]
        assert mc.decode_group(craft("#our-village", "hi"), book)["text"] == "hi"
        assert book.learn("is #our-village busy?") == 0          # known already

    def test_a_remembered_name_now_excluded_or_built_in_is_not_a_learned_one(self):
        book = mc.ChannelBook(remembered=["#our-village", "#devon", "not a channel", "", None],
                              exclude=["#Our-Village"])
        assert book.learned() == []
        assert "#our-village" not in book and "#devon" in book

    def test_only_so_many_remembered_names_come_back(self, monkeypatch):
        monkeypatch.setattr(mc, "MAX_LEARNED", 3)
        book = mc.ChannelBook(remembered=[f"#village{i}" for i in range(5)])      # oldest first
        assert book.learned() == ["#village2", "#village3", "#village4"]

    def test_the_names_to_store_are_handed_over_once(self):
        book = mc.ChannelBook(remembered=["#old-net"])
        assert book.take_mentioned() == []                       # nothing said yet
        book.learn("we are on #our-village")
        book.learn("is #old-net still going?")
        book.learn("try #devon")                                 # built in: nothing to store
        assert sorted(book.take_mentioned()) == ["#old-net", "#our-village"]
        assert book.take_mentioned() == []

    def test_only_so_many_names_are_kept(self, monkeypatch):
        # Chatter cannot grow the list without limit: the names longest
        # unmentioned make way, and everything else stays readable.
        monkeypatch.setattr(mc, "MAX_LEARNED", 8)
        book = mc.ChannelBook(curated=["#devon"])
        for i in range(8):
            book.learn(f"#village{i}")
        book.learn("#village0 again")                      # still being talked about
        book.learn("#newcomer")
        kept = book.learned()
        assert len(kept) <= 8 and "#newcomer" in kept and "#village0" in kept
        assert "#village1" not in book                     # the oldest went
        assert "#devon" in book and "#newcomer" in book
        assert mc.decode_group(craft("#newcomer", "hi"), book)["text"] == "hi"
        assert mc.decode_group(craft("#village1", "hi"), book) is None


class TestGroupSender:
    """A group packet names no sender; the text does, by convention."""

    def test_the_name_before_the_colon(self):
        from meshconsole.meshcore_channels import group_sender
        assert group_sender('M0ABC: evening all') == 'M0ABC'
        assert group_sender('Ridge Repeater 🗼: on air') == 'Ridge Repeater 🗼'
        assert group_sender('M0ABC: time is 20:15: late') == 'M0ABC'       # only the first colon counts

    def test_text_that_names_nobody(self):
        from meshconsole.meshcore_channels import group_sender
        for text in ('', None, 'no sender here', ': nobody', 'http://example.org', 'x' * 33 + ': too long for a name'):
            assert group_sender(text) == ''


class TestChannelDirectory:
    """Channel names pulled from a directory feed, parsed then tried like any
    other candidate: a name only makes a channel readable, its own traffic still
    has to confirm it, and an excluded name stays out."""

    def test_plain_text_feed_one_name_per_line(self):
        body = "# a comment line\n#devon\n#cornwall\n\n#devon\nnot-a-name\n#has space\n"
        assert mc.parse_directory_names(body) == ["#devon", "#cornwall"]

    def test_json_object_feed(self):
        body = ('{"confirmed":[{"name":"#devon","hash":"64"},{"name":"#kent"}],'
                '"candidates":["#surrey"],"generated":"now"}')
        assert mc.parse_directory_names(body) == ["#devon", "#kent", "#surrey"]

    def test_json_bare_list_of_strings_or_objects(self):
        assert mc.parse_directory_names('["#devon", {"name":"#kent"}, "nope", "#a b"]') == ["#devon", "#kent"]

    def test_names_are_deduped_and_capped(self):
        names = mc.parse_directory_names("\n".join(f"#ch{i}" for i in range(mc.MAX_DIRECTORY + 50)))
        assert len(names) == mc.MAX_DIRECTORY
        assert mc.parse_directory_names("#devon\n#devon\n#Devon") == ["#devon", "#Devon"]

    def test_rubbish_feeds_yield_nothing(self):
        for body in ("", "   ", "{bad json", "<html>no</html>", "[]", "{}", "just words\nmore words"):
            assert mc.parse_directory_names(body) == []

    def test_fetch_rejects_non_http_scheme(self):
        with pytest.raises(ValueError):
            mc.fetch_directory_names("file:///etc/passwd")

    def test_directory_names_recognise_a_channel(self):
        book = mc.ChannelBook(extra=(), curated=())
        assert mc.decode_group(craft("#devon", "hi"), book) is None    # not known yet
        for name in mc.parse_directory_names('{"confirmed":[{"name":"#devon"}]}'):
            book.add(name)
        assert "#devon" in book
        assert mc.decode_group(craft("#devon", "hi"), book)["text"] == "hi"

    def test_an_excluded_name_from_the_directory_stays_out(self):
        book = mc.ChannelBook(extra=(), curated=(), exclude=["#secret"])
        for name in mc.parse_directory_names("#secret\n#devon"):
            book.add(name)
        assert "#secret" not in book and "#devon" in book
        assert mc.decode_group(craft("#secret", "hi"), book) is None

    def test_a_feed_replaces_its_own_names_rather_than_piling_up(self):
        # Regression: names used to accumulate on every refresh, growing the book
        # (and every decode's cost) without limit.  Each feed now keeps only its
        # latest fetch.
        book = mc.ChannelBook(extra=(), curated=(), fixed=[])
        assert book.set_directory("u", ["#alpha", "#bravo"]) == 2
        assert book.names() == ["#alpha", "#bravo"]
        assert book.set_directory("u", ["#bravo", "#charlie"]) == 1   # only #charlie is new
        assert "#alpha" not in book and book.names() == ["#bravo", "#charlie"]
        # the same list again changes nothing and reports nothing new
        assert book.set_directory("u", ["#bravo", "#charlie"]) == 0

    def test_a_feed_stays_bounded_however_often_it_rotates(self):
        book = mc.ChannelBook(extra=(), curated=(), fixed=[])
        for run in range(24):
            book.set_directory("u", [f"#ch{run}-{i}" for i in range(mc.MAX_DIRECTORY + 50)])
        assert len(book) <= mc.MAX_DIRECTORY        # not 24 × that

    def test_feeds_are_independent(self):
        book = mc.ChannelBook(extra=(), curated=(), fixed=[])
        book.set_directory("u", ["#one"])
        book.set_directory("v", ["#two"])
        assert set(book.names()) == {"#one", "#two"}
        book.set_directory("u", ["#three"])                           # replacing u leaves v alone
        assert set(book.names()) == {"#three", "#two"}

    def test_a_directory_excludes_and_markup_still_apply_to_set_directory(self):
        book = mc.ChannelBook(extra=(), curated=(), exclude=["#secret"], fixed=[])
        book.set_directory("u", ["#secret", "#devon"])
        assert "#secret" not in book and "#devon" in book

    def test_feed_names_with_markup_or_controls_are_rejected(self):
        body = '#good\n#ba<d\n#has"quote\n#amp&ersand\n#ok-1\n#tab\tname'
        assert mc.parse_directory_names(body) == ["#good", "#ok-1"]
        assert mc.parse_directory_names('["#fine", "#b<ad", {"name":"#q\'uote"}]') == ["#fine"]

    def test_a_redirect_to_a_non_http_scheme_is_refused(self):
        import io
        import urllib.error
        import urllib.request
        handler = mc._HTTPOnlyRedirect()
        req = urllib.request.Request("https://example.com/feed")
        with pytest.raises(urllib.error.HTTPError):
            handler.redirect_request(req, io.BytesIO(b""), 302, "Found", {}, "ftp://evil/data")


class TestDirectoryRefreshInterval:
    """How often the channel directory is refreshed: minutes win over hours, a
    sensible default, never less than a minute."""

    def test_minutes_win_over_hours(self):
        assert mc.directory_refresh_seconds(minutes=15, hours=24) == 900

    def test_hours_when_no_minutes(self):
        assert mc.directory_refresh_seconds(minutes=0, hours=2) == 7200

    def test_default_when_neither(self):
        assert mc.directory_refresh_seconds() == 3600
        assert mc.directory_refresh_seconds(default_minutes=30) == 1800

    def test_never_below_a_minute(self):
        assert mc.directory_refresh_seconds(minutes=0, hours=0, default_minutes=0) == 60
