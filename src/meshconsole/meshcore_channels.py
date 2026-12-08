"""Recognise and read overheard MeshCore group channels by name.

A MeshCore radio overhears group messages on channels it is not a member of.
In the clear each group packet carries only a one-byte *channel hash*; the
message itself is encrypted.  For a **hashtag channel** the key is derived from
the channel's public name -- ``sha256(name)[:16]`` -- so knowing the name is all
it takes to read it.  That is not a bypass: it is exactly how a radio joins such
a channel, and the name is published openly for anyone to tune in.

This module keeps a dictionary of candidate channel names, matches an overheard
packet by its channel-hash byte, confirms the match with the packet's MAC (a
mismatch is rejected, so a wrong name never decodes to noise), and decrypts the
text.  The on-air format, taken from the MeshCore library our radios run:

    pkt_payload = channel_hash(1) | cipher_mac(2) | ciphertext (AES-128-ECB)
    channel_hash = sha256(channel_secret)[0]
    cipher_mac   = HMAC-SHA256(channel_secret, ciphertext)[:2]
    plaintext    = timestamp(4, little-endian) | flags(1) | UTF-8 text  (zero-padded)

Channels secured with a random shared secret (not derived from a name) cannot be
read this way -- the secret is not guessable -- so only their *activity* (the
channel hash, timing and volume) is ever visible.  This module never attempts to
break such a channel.

Author: M9WAV
License: MIT
"""

from __future__ import annotations

import logging
import re
from hashlib import sha256
from typing import Iterable

logger = logging.getLogger(__name__)

try:  # rides with the meshcore backend; absent on a core-only install
    from Crypto.Cipher import AES
    from Crypto.Hash import HMAC, SHA256
    _CRYPTO = True
except ImportError:  # pragma: no cover - exercised only where pycryptodome is missing
    AES = None
    _CRYPTO = False

SECRET_LEN = 16          # AES-128 key: the first 16 bytes of the channel secret
MAC_LEN = 2              # truncated HMAC in the clear header
_MIN_PAYLOAD = 1 + MAC_LEN + 16   # hash + mac + one cipher block

# A curated list of well-known public MeshCore channels, weighted to the UK and
# the South West where these stations listen.  Names are case-sensitive and the
# '#' is part of the name.  Operators add their own through configuration; this
# is only a sensible starting point, never a word-guessing list.
CURATED_NAMES: tuple[str, ...] = (
    # Defaults and the widest nets
    "#Public", "#public", "#UK", "#uk", "#England", "#GB",
    "#Meshcore", "#MeshCore", "#meshcore", "#General", "#general",
    "#Chat", "#chat", "#Test", "#test", "#testing",
    # Emergency/safety: only ever surfaced if a radio actually overhears one --
    # never fabricated -- which can be useful situational awareness. An operator
    # who would rather not see them lists them under [Channels] exclude.
    "#Emergency", "#emergency",
    # Regions
    "#SouthWest", "#Southwest", "#southwest", "#Westcountry", "#WestCountry",
    # South West counties and uplands
    "#Devon", "#Cornwall", "#CornwallandDevon", "#Dorset", "#Somerset",
    "#Wiltshire", "#Gloucestershire", "#Dartmoor", "#Exmoor", "#Bodmin",
    # Devon towns
    "#Plymouth", "#Exeter", "#Torbay", "#Torquay", "#Paignton", "#Barnstaple",
    "#Bideford", "#Tiverton", "#Okehampton", "#Tavistock", "#Totnes", "#Dawlish",
    # Cornwall towns
    "#Truro", "#Falmouth", "#Penzance", "#Newquay", "#Camborne", "#Redruth",
    "#Helston", "#Launceston", "#Bude", "#Liskeard", "#Saltash", "#StAustell",
    # Nearby cities
    "#Bristol", "#Bath", "#Taunton", "#Yeovil",
)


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


class ChannelBook:
    """A set of candidate channel names, indexed by their on-air hash byte.

    ``extra`` names (from the operator's configuration and the radio's own
    channels) are added to the curated defaults.  Each name is indexed under
    every common capitalisation (see :func:`case_variants`) so a channel is
    recognised whatever case it is actually running.  Lookup is by the one-byte
    hash, so only the handful of candidates that share a byte are ever tried.

    ``names()`` and ``len`` report the canonical names given, not the generated
    case variants; membership (``in``) and lookup include the variants."""

    def __init__(self, extra: Iterable[str] = (), curated: Iterable[str] = CURATED_NAMES,
                 exclude: Iterable[str] = ()):
        self._by_hash: dict[str, list[tuple[str, bytes]]] = {}
        self._names: set[str] = set()          # canonical names, as given
        self._forms: set[str] = set()          # every indexed capitalisation
        self._excluded: set[str] = {e.strip() for e in exclude if (e or "").strip()}
        for name in list(curated) + list(extra):
            self.add(name)

    def add(self, name: str) -> None:
        name = (name or "").strip()
        if not name or name in self._names or name in self._excluded:
            return
        self._names.add(name)
        for form in case_variants(name):
            if form in self._excluded or form in self._forms:
                continue
            self._forms.add(form)
            secret = derive_secret(form)
            self._by_hash.setdefault(derive_hash(secret), []).append((form, secret))

    def candidates(self, hash_hex: str) -> list[tuple[str, bytes]]:
        return self._by_hash.get((hash_hex or "").lower(), [])

    def names(self) -> list[str]:
        return sorted(self._names)

    def __len__(self) -> int:
        return len(self._names)

    def __contains__(self, name) -> bool:
        return (name or "").strip() in self._forms


def _verify(secret: bytes, cipher: bytes, mac: bytes) -> bool:
    h = HMAC.new(secret, digestmod=SHA256)
    h.update(cipher)
    return h.digest()[:MAC_LEN] == mac


def decode_group(pkt_payload, book: ChannelBook) -> dict | None:
    """Identify and decrypt an overheard group packet, or ``None``.

    Returns ``None`` when the bytes are unusable, the channel is not in the book,
    or (decisively) the MAC does not confirm any candidate -- so a result is only
    ever returned for a channel whose name we hold and whose own MAC agrees.

    On success::

        {
          "channel_name": "#Devon",     # the confirmed name
          "channel_hash": "6c",         # the clear hash byte
          "timestamp":    1796750000,   # sender's time, from the plaintext
          "text":         "...",        # decoded UTF-8 (meaningful for GRP_TXT)
          "is_text":      True,         # whether the plaintext looks like text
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
        body = plain[5:].rstrip(b"\0")
        text = body.decode("utf-8", "replace")
        printable = sum(c == "\n" or c == "\t" or 32 <= ord(c) < 127 for c in text)
        is_text = bool(text) and printable / len(text) > 0.8
        return {
            "channel_name": name,
            "channel_hash": hash_hex,
            "timestamp": timestamp,
            "text": text,
            "is_text": is_text,
        }
    return None
