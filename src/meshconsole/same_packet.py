"""What makes two stored rows the same packet.

A station stores a row each time one of its radios hears a packet.  A packet
that two radios hear, or that comes in again from each repeater that passes it
on, is therefore several rows.  :func:`packet_key` gives every row of one
packet the same key, so a list can show the packet once and its receptions
under it.

The key says the rows carry the same thing; it does not say they were sent at
the same moment.  A node may send the same bytes again later, so a list still
has to keep rows that are far apart in time as separate packets.
"""

from __future__ import annotations

import hashlib

__all__ = ['message_key', 'packet_key']


def _int(value):
    """``value`` as a whole number, or ``None`` (a bool is not a number here)."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def message_key(sent, text) -> str:
    """Key of a MeshCore channel message: when it was sent and what it says.

    A radio that is on the channel hands the message over once, read.  A radio
    that is not on it only overhears the packet, each time a repeater passes it
    on, and this station reads it when it knows the channel.  Both carry the
    sender's time and the text, so both get the same key from here.
    """
    sent = _int(sent)
    if sent is None or not isinstance(text, str) or not text:
        return ''
    try:
        head = (sent & 0xFFFFFFFF).to_bytes(4, 'little')
        digest = hashlib.sha256(head + text.encode('utf-8')).digest()
    except (OverflowError, UnicodeError):
        return ''
    return 'mc:m:' + digest[:4][::-1].hex()


def packet_key(packet: dict, raw: dict) -> str:
    """The key the rows of one packet share, or ``''`` when nothing tells.

    * Meshtastic: the sender and the id the sender gave the packet.
    * A MeshCore channel message handed over by the radio: see
      :func:`message_key`.
    * Anything else from a MeshCore radio's receive log: the kind of packet
      and the hash of its payload.  The path a packet has travelled is not
      part of its payload, so every copy has the same hash.
    """
    if not isinstance(raw, dict):
        return ''
    if packet.get('backend') == 'meshcore':
        if raw.get('channel_idx') is not None and raw.get('sender_timestamp') is not None:
            key = message_key(raw.get('sender_timestamp'), raw.get('text'))
            if key:
                return key
        pkt_hash = _int(raw.get('pkt_hash'))
        if pkt_hash is None:
            return ''
        kind = _int(raw.get('payload_type'))
        return f"mc:p:{kind if kind is not None else 'x'}:{pkt_hash & 0xFFFFFFFF:08x}"
    sender, number = _int(raw.get('from')), _int(raw.get('id'))
    if sender is None or not number:
        return ''
    return f'mt:{sender & 0xFFFFFFFF:08x}:{number & 0xFFFFFFFF:08x}'
