"""Recognise and read overheard MeshCore group channels by name.

A MeshCore radio overhears group messages on channels it is not a member of.
In the clear each group packet carries only a one-byte *channel hash*; the
message itself is encrypted.  For a **hashtag channel** the key is derived from
the channel's public name -- ``sha256(name)[:16]`` -- so knowing the name is all
it takes to read it.  That is not a bypass: it is exactly how a radio joins such
a channel, and the name is published openly for anyone to tune in.

This module keeps a list of candidate channel names, matches an overheard packet
by its channel-hash byte, and decrypts it.  The names come from two places: a
built-in list of everyday subjects and places (see ``channel_names``), and the
air itself -- a channel somebody mentions by name in open chat is recognised
from then on.  A name only makes a channel readable; nothing is listed until its
traffic is actually heard.  The on-air format, taken from the
MeshCore library our radios run:

    pkt_payload = channel_hash(1) | cipher_mac(2) | ciphertext (AES-128-ECB)
    channel_hash = sha256(channel_secret)[0]
    cipher_mac   = HMAC-SHA256(channel_secret, ciphertext)[:2]
    plaintext    = timestamp(4, little-endian) | flags(1) | UTF-8 text  (zero-padded)

A name is only believed when the packet agrees twice over.  The MAC has to
match, and since that is just two bytes -- one wrong name in 65,536 matches by
chance -- what comes out also has to carry a believable send time.  Without the
second check a long list of names would now and then label a stranger's packet
with a channel that is not there.

Channels secured with a random shared secret (not derived from a name) cannot be
read this way -- the secret is not guessable -- so only their *activity* (the
channel hash, timing and volume) is ever visible.  This module never attempts to
break such a channel.

One channel is keyed neither by a name nor by a secret anyone chose: MeshCore's
standing **public** channel, whose key is a fixed value shipped in every radio
and published with the protocol.  It is matched by that known key rather than by
hashing a name, so overheard public chat reads like any hashtag channel; this is
the one fixed-key channel built in (see :data:`FIXED_CHANNELS`).

Author: M9WAV
License: MIT
"""

from __future__ import annotations

import base64
import hmac
import json
import logging
import re
import threading
import time
import unicodedata
import urllib.error
import urllib.request
from hashlib import sha256
from typing import Iterable

from meshconsole.channel_names import builtin_names

logger = logging.getLogger(__name__)

try:  # rides with the meshcore backend; absent on a core-only install
    from Crypto.Cipher import AES
    _CRYPTO = True
except ImportError:  # pragma: no cover - exercised only where pycryptodome is missing
    AES = None
    _CRYPTO = False

SECRET_LEN = 16          # AES-128 key: the first 16 bytes of the channel secret
MAC_LEN = 2              # truncated HMAC in the clear header
_MIN_PAYLOAD = 1 + MAC_LEN + 16   # hash + mac + one cipher block

# A genuine packet's send time lies between the start of 2024 (before MeshCore;
# also takes in a radio whose clock was never set) and a little ahead of now.
EARLIEST_SEND_TIME = 1704067200          # 2024-01-01 00:00 UTC
CLOCK_AHEAD_ALLOWED = 366 * 86400        # a badly set clock is still a real sender

# The built-in public channels: subjects in common use and places across the UK,
# written the way channel names are (see channel_names).  Names are
# case-sensitive and the '#' is part of the name; every one is also matched
# under its other capitalisations.  Operators add their own in configuration.
CURATED_NAMES: tuple[str, ...] = builtin_names()

# MeshCore's standing public channel.  Its key is a fixed, openly published
# value (base64 "izOH6cXN6mrJ5e26oRXNcg==") that ships in every radio, not a
# secret derived from a name, so it is matched by the key itself.  Overheard
# traffic on it is public by design; reading it is no more a bypass than reading
# a hashtag channel whose name is published.  A fixed-key channel is a
# (display name, 16-byte key) pair; this is the only one built in.
PUBLIC_CHANNEL_NAME = "Public"
PUBLIC_CHANNEL_KEY = base64.b64decode("izOH6cXN6mrJ5e26oRXNcg==")
FIXED_CHANNELS: tuple[tuple[str, bytes], ...] = ((PUBLIC_CHANNEL_NAME, PUBLIC_CHANNEL_KEY),)


def derive_secret(name: str) -> bytes:
    """The 16-byte channel secret for a hashtag channel: ``sha256(name)[:16]``.

    The name is used exactly as given (case and the leading '#' both matter)."""
    return sha256(name.encode("utf-8")).digest()[:SECRET_LEN]


def derive_hash(secret: bytes) -> str:
    """The one-byte on-air channel hash for a secret, as two hex digits."""
    return sha256(secret).hexdigest()[:2]


def channel_hash_for(name: str) -> str:
    """The on-air channel hash a given channel name would carry."""
    return derive_hash(derive_secret(name))


MAX_SENDER_NAME = 32     # the longest node name a radio can hold


def group_sender(text: str) -> str:
    """Who sent a channel message, read from its text.

    A group packet names no sender in the clear.  By convention the text reads
    ``Name: message``, and that is all anyone on the channel has to go on.
    Returns ``''`` when the text does not start that way."""
    name, sep, _rest = (text or "").partition(": ")
    return name if sep and 0 < len(name) <= MAX_SENDER_NAME else ""


def _as_bytes(payload) -> bytes | None:
    if isinstance(payload, (bytes, bytearray, memoryview)):
        return bytes(payload)
    if isinstance(payload, str):
        try:
            return bytes.fromhex(payload)
        except ValueError:
            return None
    return None


def group_channel_hash(pkt_payload) -> str | None:
    """The clear channel-hash byte of a group packet, as two hex digits.

    Needs no key, so it works for every overheard group packet and is what the
    'activity on channel ##' view is built from."""
    raw = _as_bytes(pkt_payload)
    if raw is None or len(raw) < 1:
        return None
    return raw[:1].hex()


def case_variants(name: str) -> set[str]:
    """Common capitalisations of a channel name, so a channel is recognised
    however people wrote it -- ``#Devon``, ``#devon`` or ``#DEVON``.

    The leading '#' is kept; only the text after it is re-cased.  Case still
    matters to the key, so every variant is a *distinct* candidate with its own
    hash, and a casing nobody is actually using simply never MAC-confirms -- so
    this only ever broadens what we can recognise, never mis-reads anything."""
    name = (name or "").strip()
    if not name:
        return set()
    pre = "#" if name[0] == "#" else ""
    word = name[len(pre):]
    forms = {name}
    if word:
        forms.add(pre + word.lower())
        forms.add(pre + word.upper())
        forms.add(pre + word[0].upper() + word[1:].lower())        # first letter up, rest down
        forms.add(pre + word[0].upper() + word[1:])                # first letter up, rest as written
        # Capitalise the first letter of each word, for names written as
        # several words (spaces, hyphens or underscores): "west country" ->
        # "West Country", "st-austell" -> "St-Austell".  A single glued word
        # with no separators ("cornwallanddevon") has no boundaries to find.
        forms.add(pre + re.sub(r"[A-Za-z]+", lambda m: m.group()[:1].upper() + m.group()[1:], word))
        forms.add(pre + re.sub(r"[A-Za-z]+", lambda m: m.group()[:1].upper() + m.group()[1:].lower(), word))
    return forms


# A channel named in passing in open chat: '#' and then a name.  The name has to
# hold a letter ("#2" is a count, not a channel) and must stand on its own, not
# inside a longer word or a web address.
_MENTION = re.compile(r"(?<![\w#&/])#([^\W_][\w-]{1,30})(?![\w-])")
MAX_LEARNED = 400        # names kept from chat; the oldest make way for new ones


def mentioned_channels(text: str) -> list[str]:
    """The channel names mentioned in a chat message, each with its '#'."""
    found = []
    for match in _MENTION.finditer(text or ""):
        word = match.group(1).rstrip("-_")
        if len(word) >= 2 and any(c.isalpha() for c in word):
            found.append("#" + word)
    return found


MAX_DIRECTORY = 4000     # most names taken from a directory feed in one fetch


_BAD_NAME_CHARS = frozenset('<>"\'&`')


def _directory_name(value) -> str | None:
    """One channel name from a feed entry -- a string, or an object with a
    ``name`` -- kept only if it looks like a channel name.  Names carrying
    markup or control characters are rejected, so a hostile feed cannot smuggle
    anything through the name even though the front end escapes everything."""
    name = value.get("name") if isinstance(value, dict) else value
    if not isinstance(name, str):
        return None
    name = name.strip()
    if not (name.startswith("#") and " " not in name and 1 < len(name) <= 64):
        return None
    if any(c in _BAD_NAME_CHARS or not c.isprintable() for c in name):
        return None
    return name


def _dedupe(names: list[str]) -> list[str]:
    seen, out = set(), []
    for n in names:
        if n not in seen:
            seen.add(n)
            out.append(n)
    return out


def parse_directory_names(body: str) -> list[str]:
    """The channel names in a directory feed, whether JSON or plain text.

    JSON: names come from a top-level list, or from the ``confirmed``,
    ``candidates``, ``names`` or ``channels`` lists of an object; each entry is a
    name or an object with a ``name``.  Text: one name per line, ``# `` comment
    lines ignored.  Only ``#`` names are kept, deduplicated and capped.  The feed
    is data: a name only ever makes a channel readable, and its own traffic still
    has to confirm it, so a bad or hostile feed can mislabel nothing."""
    body = (body or "").strip()
    found: list[str] = []
    if body[:1] in "[{":
        try:
            data = json.loads(body)
        except ValueError:
            data = None
        if data is not None:
            lists = []
            if isinstance(data, list):
                lists.append(data)
            elif isinstance(data, dict):
                for key in ("confirmed", "candidates", "names", "channels"):
                    if isinstance(data.get(key), list):
                        lists.append(data[key])
            for items in lists:
                for item in items:
                    name = _directory_name(item)
                    if name:
                        found.append(name)
            return _dedupe(found)[:MAX_DIRECTORY]
    for line in body.splitlines():
        s = line.strip()
        if not s or s.startswith("# "):
            continue
        name = _directory_name(s)
        if name:
            found.append(name)
    return _dedupe(found)[:MAX_DIRECTORY]


def directory_refresh_seconds(minutes: int = 0, hours: int = 0, default_minutes: int = 60) -> int:
    """How often to refresh a channel directory, in seconds.  ``minutes`` wins
    over ``hours`` (so sub-hour refresh is possible); if neither is set the
    default is used.  Never less than a minute."""
    if minutes > 0:
        seconds = minutes * 60
    elif hours > 0:
        seconds = hours * 3600
    else:
        seconds = default_minutes * 60
    return max(60, int(seconds))


class _HTTPOnlyRedirect(urllib.request.HTTPRedirectHandler):
    """Follows redirects only to http(s): a feed cannot bounce the fetch to
    ``ftp://`` or any other scheme."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        from urllib.parse import urlparse
        if urlparse(newurl).scheme not in ("http", "https"):
            raise urllib.error.HTTPError(newurl, code, "redirect to a non-http(s) URL is refused",
                                         headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def fetch_directory_names(url: str, timeout: float = 15, max_bytes: int = 2_000_000,
                          overall_timeout: float = 60) -> list[str]:
    """Fetch a channel directory URL and return its channel names.  http(s) only
    (redirects included), read-only, size-capped, and bounded by an overall
    deadline so a slow-drip server cannot hold the refresh thread.  Raises on a
    bad scheme, a network error or the deadline."""
    from urllib.parse import urlparse

    if urlparse(url).scheme not in ("http", "https"):
        raise ValueError("directory URL must be http or https")
    opener = urllib.request.build_opener(_HTTPOnlyRedirect())
    req = urllib.request.Request(url, headers={"User-Agent": "MeshConsole-ChannelDirectory"})
    deadline = time.monotonic() + overall_timeout
    chunks: list[bytes] = []
    got = 0
    with opener.open(req, timeout=timeout) as response:
        while got < max_bytes:
            if time.monotonic() > deadline:
                raise TimeoutError("channel directory fetch exceeded its time budget")
            chunk = response.read(min(65536, max_bytes - got))
            if not chunk:
                break
            chunks.append(chunk)
            got += len(chunk)
    body = b"".join(chunks).decode("utf-8", "replace")
    return parse_directory_names(body)


class ChannelBook:
    """A set of candidate channel names, indexed by their on-air hash byte.

    ``extra`` names (from the operator's configuration and the radio's own
    channels) are added to the built-in ones; ``exclude`` names are left out,
    whatever their capitalisation.  Names mentioned in open chat are taken in
    with :meth:`learn`.  Each name is indexed under every common capitalisation
    (see :func:`case_variants`) so a channel is recognised whatever case it is
    actually running.  Lookup is by the one-byte hash, so only the handful of
    candidates that share a byte are ever tried.

    ``names()`` and ``len`` report the canonical names, not the generated case
    variants; membership (``in``) and lookup include the variants."""

    def __init__(self, extra: Iterable[str] = (), curated: Iterable[str] = CURATED_NAMES,
                 exclude: Iterable[str] = (), remembered: Iterable[str] = (),
                 fixed: Iterable[tuple[str, bytes]] = FIXED_CHANNELS):
        self._lock = threading.Lock()
        # Excluding a name drops it under every capitalisation.
        self._excluded: set[str] = {e.strip().lower() for e in exclude if (e or "").strip()}
        # Channels matched by a known key rather than by hashing a name, e.g.
        # MeshCore's standing public channel.  Indexed last and rebuilt with the
        # rest; an operator can still exclude one by its display name.
        self._fixed: list[tuple[str, bytes]] = [(n, bytes(k)) for n, k in fixed]
        self._given: list[str] = []                # built-in and operator names
        # Names from each directory feed, by its URL: the latest fetch replaces
        # the one before, so a feed that rotates or retracts names cannot grow
        # the book without limit (which would slow every decode).
        self._directory: dict[str, list[str]] = {}
        self._learned: dict[str, None] = {}        # names heard in chat, oldest first
        self._by_hash: dict[str, list[tuple[str, bytes]]] = {}
        self._names: set[str] = set()              # canonical names
        self._forms: set[str] = set()              # every indexed capitalisation
        self._mentioned: dict[str, None] = {}      # learned names said since last stored
        for name in list(curated) + list(extra):
            self.add(name)
        # Names learned from chat on an earlier run, the longest unmentioned
        # first.  One that has since been built in, configured or excluded is
        # no longer a learned name.
        for name in list(remembered)[-MAX_LEARNED:]:
            name = (name or "").strip()
            if (mentioned_channels(name) == [name] and name not in self._forms
                    and self._index(name, self._by_hash, self._names, self._forms)):
                self._learned[name] = None
        self._index_fixed(self._by_hash, self._names, self._forms)

    def _index(self, name: str, by_hash: dict, names: set, forms: set) -> bool:
        if not name or name in names or name.lower() in self._excluded:
            return False
        names.add(name)
        for form in case_variants(name):
            if form in forms:
                continue
            forms.add(form)
            secret = derive_secret(form)
            by_hash.setdefault(derive_hash(secret), []).append((form, secret))
        return True

    def _index_fixed(self, by_hash: dict, names: set, forms: set) -> None:
        """Index the fixed-key channels under their key's hash byte.  The key is
        used as given -- no name hashing, no case variants -- and a display name
        the operator excluded is left out."""
        for name, key in self._fixed:
            if not name or name in names or name.lower() in self._excluded:
                continue
            names.add(name)
            forms.add(name)
            by_hash.setdefault(derive_hash(key), []).append((name, key))

    def add(self, name: str) -> None:
        name = (name or "").strip()
        with self._lock:
            if self._index(name, self._by_hash, self._names, self._forms):
                self._given.append(name)

    def set_directory(self, source: str, names: Iterable[str]) -> int:
        """Replace one directory feed's names (keyed by its URL) with its latest
        fetch, and return how many canonical names are new.  Replacing rather
        than adding is what keeps the book from growing without bound when a feed
        rotates or retracts names; a name is still only ever *tried* against real
        traffic, and an excluded name stays out."""
        cleaned = _dedupe([n for n in ((x or "").strip() for x in names) if n])[:MAX_DIRECTORY]
        with self._lock:
            if self._directory.get(source) == cleaned:
                return 0
            before = set(self._names)
            self._directory[source] = cleaned
            self._rebuild()
            return len(self._names - before)

    def learn(self, text: str) -> int:
        """Take in the channel names mentioned in a message from open chat.

        Returns how many were new.  A learned name is treated like any other:
        its packets still have to confirm it, and an excluded name stays out.
        Only :data:`MAX_LEARNED` are kept, the longest unmentioned going first,
        so chatter can never grow the list without limit."""
        mentioned = mentioned_channels(text)
        if not mentioned:
            return 0
        new = 0
        with self._lock:
            for name in mentioned:
                if name in self._learned:
                    self._learned[name] = self._learned.pop(name)     # still being talked about
                    self._mentioned[name] = None
                elif name not in self._forms and self._index(
                        name, self._by_hash, self._names, self._forms):
                    self._learned[name] = None
                    self._mentioned[name] = None
                    new += 1
            if len(self._learned) > MAX_LEARNED:
                for old in list(self._learned)[:len(self._learned) - MAX_LEARNED * 3 // 4]:
                    del self._learned[old]
                self._rebuild()
        return new

    def _rebuild(self) -> None:
        by_hash: dict[str, list[tuple[str, bytes]]] = {}
        names: set[str] = set()
        forms: set[str] = set()
        directory = [n for feed in self._directory.values() for n in feed]
        for name in self._given + directory + list(self._learned):
            self._index(name, by_hash, names, forms)
        self._index_fixed(by_hash, names, forms)
        self._by_hash, self._names, self._forms = by_hash, names, forms

    def learned(self) -> list[str]:
        """The names picked up from chat, oldest first."""
        return list(self._learned)

    def take_mentioned(self) -> list[str]:
        """The learned names said since this was last asked: the ones to store."""
        with self._lock:
            names = [n for n in self._mentioned if n in self._learned]
            self._mentioned = {}
        return names

    def candidates(self, hash_hex: str) -> list[tuple[str, bytes]]:
        return self._by_hash.get((hash_hex or "").lower(), [])

    def names(self) -> list[str]:
        return sorted(self._names)

    def __len__(self) -> int:
        return len(self._names)

    def __contains__(self, name) -> bool:
        return (name or "").strip() in self._forms


def _verify(secret: bytes, cipher: bytes, mac: bytes) -> bool:
    return hmac.compare_digest(hmac.digest(secret, cipher, "sha256")[:MAC_LEN], mac)


def believable_send_time(timestamp: int, now: float | None = None) -> bool:
    """Whether a decrypted send time could be real: not before MeshCore existed,
    and not far ahead of this station's clock."""
    now = time.time() if now is None else now
    return EARLIEST_SEND_TIME <= timestamp <= now + CLOCK_AHEAD_ALLOWED


def _readable(char: str) -> bool:
    """Whether a character belongs in a typed message (any script, emoji
    included) rather than in binary data."""
    return char in "\n\t\r" or unicodedata.category(char) not in ("Cc", "Cn", "Co", "Cs")


def decode_group(pkt_payload, book: ChannelBook, now: float | None = None,
                 text_only: bool = False) -> dict | None:
    """Identify and decrypt an overheard group packet, or ``None``.

    Returns ``None`` when the bytes are unusable, the channel is not in the book,
    or no candidate name is confirmed.  A name is confirmed when the packet's MAC
    agrees *and* what it decrypts to carries a believable send time -- so a
    result is only ever returned for a channel whose name we hold and whose
    packet says so twice.  Pass ``text_only`` for a group *text* packet: its
    plaintext must then also read as a chat message, which leaves no room for a
    chance match.

    On success::

        {
          "channel_name": "#devon",     # the confirmed name
          "channel_hash": "6c",         # the clear hash byte
          "key":          b"...",       # the 16-byte key it was read with
          "timestamp":    1796750000,   # sender's time, from the plaintext
          "text":         "...",        # decoded UTF-8 (meaningful for GRP_TXT)
          "is_text":      True,         # whether the plaintext is a chat message
        }
    """
    if not _CRYPTO:
        return None
    raw = _as_bytes(pkt_payload)
    if raw is None or len(raw) < _MIN_PAYLOAD:
        return None
    hash_hex = raw[:1].hex()
    candidates = book.candidates(hash_hex)
    if not candidates:
        return None
    mac = raw[1:1 + MAC_LEN]
    cipher = raw[1 + MAC_LEN:]
    blocks = len(cipher) // 16 * 16
    if blocks < 16:
        return None
    cipher = cipher[:blocks]
    for name, secret in candidates:
        if not _verify(secret, cipher, mac):
            continue
        plain = AES.new(secret, AES.MODE_ECB).decrypt(cipher)
        timestamp = int.from_bytes(plain[0:4], "little")
        if not believable_send_time(timestamp, now):
            continue                      # a chance MAC match on the wrong name
        flags = plain[4]
        body = plain[5:].rstrip(b"\0")
        try:
            text = body.decode("utf-8")
            valid = True
        except UnicodeDecodeError:
            text = body.decode("utf-8", "replace")
            valid = False
        readable = sum(_readable(c) for c in text)
        # A chat message is plain text (message type 0 in the flags byte),
        # valid UTF-8, and made of characters a person could have typed.
        is_text = valid and bool(text) and flags >> 2 == 0 and readable / len(text) > 0.8
        if text_only and not is_text:
            continue
        return {
            "channel_name": name,
            "channel_hash": hash_hex,
            "key": secret,            # the key this channel is read with -- a fixed
                                      # value for the public channel, otherwise the
                                      # name's; use it, not derive_secret(name), to
                                      # tell whether a radio is on the channel.
            "timestamp": timestamp,
            "text": text,
            "is_text": is_text,
        }
    return None
