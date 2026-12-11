"""MeshCore regions: the part of a mesh a flooded packet was sent to.

A sender can keep a flooded packet inside a region.  Such a packet carries a
two-byte code after its header, made from the region's name and the packet's
own bytes.  A repeater passes it on only when one of the regions set on it
makes the same code; a radio that merely listens hears it whatever its region.

So the name of a region is all it takes to tell, exactly, that a packet was
sent to it: make the code from the name and compare.  The names come from the
repeaters themselves, which say which regions they pass on when asked, and
from the operator.
"""

from __future__ import annotations

import hmac
import json
from hashlib import sha256

WILDCARD = '*'          # what a repeater calls "packets sent to no region"
MAX_NAME = 30           # the longest name a repeater holds
KEY_LEN = 16
# The routes that carry the codes, as the radio library names them.
SCOPED_ROUTES = ('TC_FLOOD', 'TC_DIRECT')


def clean_name(name) -> str:
    """A region's name as it is written: no leading '#', no spaces around it.

    Empty when the text cannot be the name of a region."""
    if not isinstance(name, str):
        return ''
    name = name.strip(' \t\r\n\0')
    if name.startswith('#'):
        name = name[1:]
    if not name or len(name) > MAX_NAME or name == WILDCARD:
        return ''
    # What a repeater accepts in a name: letters, digits, '-' and '$'.
    if any(not (c in '-$' or c.isdigit() or c >= 'A') for c in name):
        return ''
    return name


def parse_names(text) -> tuple[list[str], bool]:
    """What a repeater answered when asked for its regions.

    Returns the names it passes on, and whether it also passes on packets sent
    to no region (the '*' in its answer)."""
    if isinstance(text, (bytes, bytearray)):
        text = bytes(text).decode('utf-8', 'ignore')
    if not isinstance(text, str):
        return [], False
    names, unscoped = [], False
    for part in text.strip('\0').split(','):
        part = part.strip()
        if part == WILDCARD:
            unscoped = True
            continue
        name = clean_name(part)
        if name and name not in names:
            names.append(name)
    return names, unscoped


def region_key(name) -> bytes | None:
    """The key of a region known by its name alone: ``sha256('#' + name)[:16]``.

    ``None`` for a private region (its name starts with '$'): its key is set on
    the repeaters by hand and cannot be worked out from the name."""
    name = clean_name(name)
    if not name or name.startswith('$'):
        return None
    return sha256(('#' + name).encode('utf-8')).digest()[:KEY_LEN]


def _as_bytes(payload) -> bytes | None:
    if isinstance(payload, (bytes, bytearray, memoryview)):
        return bytes(payload)
    if isinstance(payload, str):
        try:
            return bytes.fromhex(payload)
        except ValueError:
            return None
    return None


def transport_code(key: bytes, payload_type: int, payload) -> str:
    """The code a packet carries when sent to the region with this key, as the
    four hex digits found on the air.  Codes 0000 and ffff are never used."""
    body = _as_bytes(payload)
    if body is None:
        return ''
    code = hmac.digest(key, bytes([int(payload_type) & 0xFF]) + body, 'sha256')[:2]
    if code == b'\x00\x00':
        code = b'\x01\x00'
    elif code == b'\xff\xff':
        code = b'\xfe\xff'
    return code.hex()


def scope_of(raw) -> dict | None:
    """What a stored packet says about its region, or ``None`` when it was sent
    to none: ``{'code': 'a1b2', 'type': 5, 'payload': <bytes or hex>}``.

    A packet from the radio's receive log carries these at the top; a channel
    message the radio delivered carries them under ``scope`` (see the MeshCore
    backend)."""
    if not isinstance(raw, dict):
        return None
    kept = raw.get('scope')
    if isinstance(kept, dict):
        code, kind, payload = kept.get('code'), kept.get('type'), kept.get('payload')
    else:
        if str(raw.get('route_typename') or '').upper() not in SCOPED_ROUTES:
            return None
        code, kind, payload = raw.get('transport_code'), raw.get('payload_type'), raw.get('pkt_payload')
    if not isinstance(code, str) or len(code) < 4:
        return None
    code = code[:4].lower()
    if code in ('0000', 'ffff'):
        return None                       # the codes that mean "no region"
    try:
        kind = int(kind)
    except (TypeError, ValueError):
        return None
    return {'code': code, 'type': kind, 'payload': payload}


class RegionBook:
    """The region names this station knows, and which of them a packet was sent to."""

    def __init__(self, names=()):
        self._keys: dict[str, bytes] = {}
        self._private: set[str] = set()
        self.replace(names)

    def replace(self, names) -> None:
        keys, private = {}, set()
        for name in names or ():
            name = clean_name(name)
            if not name:
                continue
            key = region_key(name)
            if key is None:
                private.add(name)
            else:
                keys[name] = key
        self._keys, self._private = keys, private

    def names(self) -> list[str]:
        return sorted(self._keys)

    def private(self) -> list[str]:
        """Regions known by name whose packets cannot be told apart: their key is not in the name."""
        return sorted(self._private)

    def __len__(self) -> int:
        return len(self._keys)

    def __contains__(self, name) -> bool:
        return clean_name(name) in self._keys

    def name_for(self, scope) -> str:
        """The region a scoped packet was sent to, or '' when it is none this
        station knows.  ``scope`` is what :func:`scope_of` returned."""
        if not scope:
            return ''
        for name, key in self._keys.items():
            if transport_code(key, scope['type'], scope['payload']) == scope['code']:
                return name
        return ''

    def describe(self, raw) -> dict | None:
        """For a stored packet: ``None`` when it was sent to no region, else
        ``{'scoped': True, 'region': 'ex'}`` (``region`` is '' when unknown)."""
        scope = scope_of(raw)
        if scope is None:
            return None
        return {'scoped': True, 'region': self.name_for(scope)}


def dump_names(names) -> str:
    return json.dumps(list(names or ()))


def load_names(text) -> list[str]:
    try:
        value = json.loads(text) if text else []
    except (TypeError, ValueError):
        return []
    return [n for n in (clean_name(v) for v in value) if n] if isinstance(value, list) else []
