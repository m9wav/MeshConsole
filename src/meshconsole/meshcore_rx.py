"""Who an overheard MeshCore packet is from and for, as far as its bytes say.

MeshCore encrypts almost everything, but leaves a few bytes in the clear so
that a node can tell whether a packet concerns it:

    REQ, RESPONSE, TXT_MSG, PATH    dest hash (1) | src hash (1) | MAC | ...
    ANON_REQ                        dest hash (1) | sender public key (32) | MAC | ...
    GRP_TXT, GRP_DATA               channel hash (1) | MAC | ...

A "hash" is the first byte of a node's public key: it narrows the node down
to about one in 256 and no further.  The sender key in an ANON_REQ (a login
or an information request to a repeater or room server) names its node
exactly.

These are packets our radio *heard*, relayed across the mesh.  Our radio is
neither end of them, and must not be shown or stored as their sender.
"""

from __future__ import annotations

# Payload types whose first two bytes are the destination and source hashes.
HASHED_TYPES = frozenset({'REQ', 'RESPONSE', 'TXT_MSG', 'PATH'})
# Payload types addressed to a channel rather than a node.
GROUP_TYPES = frozenset({'GRP_TXT', 'GRP_DATA'})

# Node id stored for an overheard packet whose sender the bytes do not name.
UNKNOWN_SENDER = 'mesh'

_HEX = frozenset('0123456789abcdef')
_KEY_HEX = 64          # a public key, in hex digits


def _hex(value, length: int) -> str:
    """The first ``length`` hex digits of ``value``, lower-cased, or ''."""
    if not isinstance(value, str) or len(value) < length:
        return ''
    head = value[:length].lower()
    return head if all(c in _HEX for c in head) else ''


def rx_parties(raw) -> dict:
    """The addressing bytes of one RX-log entry.

    Returns a dict holding only what this packet type carries:
    ``dest_hash`` and ``src_hash`` (two hex digits each), ``src_key`` (the
    sender's public key, 64 hex digits) and ``channel_hash``.  An entry that
    is malformed, or of a type with no addressing in the clear, gives ``{}``.
    """
    if not isinstance(raw, dict):
        return {}
    kind = raw.get('payload_typename') or ''
    payload = raw.get('pkt_payload')
    # The radio library hands the payload over as bytes; it is hex text by
    # the time it has been stored and read back.
    if isinstance(payload, (bytes, bytearray, memoryview)):
        payload = bytes(payload).hex()
    if not isinstance(payload, str):
        return {}

    if kind in HASHED_TYPES:
        dest, src = _hex(payload, 2), _hex(payload[2:], 2)
        return {'dest_hash': dest, 'src_hash': src} if dest and src else {}

    if kind == 'ANON_REQ':
        dest = _hex(payload, 2)
        if not dest:
            return {}
        parties = {'dest_hash': dest}
        key = _hex(payload[2:], _KEY_HEX)
        if key and key.strip('0'):          # an all-zero key names nobody
            parties['src_key'] = key
        return parties

    if kind in GROUP_TYPES:
        channel = _hex(payload, 2)
        return {'channel_hash': channel} if channel else {}

    return {}


def sender_prefix(raw) -> str:
    """Node-id prefix (12 hex digits) of the sender, when the packet names it
    exactly; otherwise ''."""
    key = rx_parties(raw).get('src_key', '')
    return key[:12]
