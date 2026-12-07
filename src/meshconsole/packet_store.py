"""
MeshConsole Packet Store
------------------------
The in-memory window of recent packets behind the live feed, and the
hydration of stored database rows back into feed-shaped dicts.

Author: M9WAV
License: MIT
"""

import logging
import threading

from meshconsole.database import decode_raw_packet

logger = logging.getLogger(__name__)

_TEXT_PORTS = ('TEXT_MESSAGE', 'TEXT_MESSAGE_APP')
_BROADCAST_IDS = ('^all', 'broadcast', 'all')


def is_dm_packet(packet: dict) -> bool:
    """True for a text message addressed to one node (not a channel/broadcast).

    The single definition of "direct message" used by the live path, the
    start-up preload and (via the orchestrator) the web layer.
    """
    if packet.get('port_name') not in _TEXT_PORTS:
        return False
    to_id = packet.get('to_id')
    if not to_id or not isinstance(to_id, str):
        return False
    return to_id not in _BROADCAST_IDS and not to_id.startswith('channel:')


def hydrate_packet_row(row, resolve_name=lambda node_id: node_id) -> dict:
    """Turn a ``packets`` table row into the dict shape of a live packet."""
    raw_packet = decode_raw_packet(row[5])
    if not isinstance(raw_packet, dict):
        raw_packet = {}
    packet = {
        'timestamp': row[0],
        'from_id': row[1],
        'to_id': row[2],
        'from_name': resolve_name(row[1]),
        'to_name': resolve_name(row[2]),
        'port_name': row[3],
        'payload': row[4],
        'message': '',
        'latitude': None,
        'longitude': None,
        'altitude': None,
        'position_time': None,
        'hop_limit': None,
        'priority': None,
        'rssi': 'Unknown',
        'snr': 'Unknown',
        'battery_level': None,
        'voltage': None,
        'channel_util': None,
        'air_util_tx': None,
        'uptime_hours': None,
        'uptime_minutes': None,
        'raw_packet': raw_packet,
        'backend': (row[6] if len(row) > 6 else None) or 'meshtastic',
        'device_id': (row[7] if len(row) > 7 else None) or '',
    }
    if len(row) > 8 and row[8] is not None:
        packet['id'] = row[8]      # packets.rowid: stable id for this packet

    if packet['backend'] == 'meshcore':
        # MeshCore raw_packets store data at the top level
        packet['message'] = raw_packet.get('text', '')
        packet['snr'] = raw_packet.get('snr') if raw_packet.get('snr') is not None else 'N/A'
        packet['rssi'] = raw_packet.get('rssi') if raw_packet.get('rssi') is not None else 'N/A'
        packet['hop_limit'] = raw_packet.get('path_len')

        lat = raw_packet.get('adv_lat') or raw_packet.get('latitude')
        lon = raw_packet.get('adv_lon') or raw_packet.get('longitude')
        if lat and lon:
            packet['latitude'] = lat
            packet['longitude'] = lon

        voltage_mv = raw_packet.get('voltage_mv', 0)
        if voltage_mv:
            packet['voltage'] = voltage_mv / 1000.0
    else:
        # Meshtastic raw_packets use a decoded sub-structure
        decoded = raw_packet.get('decoded') or {}
        if not isinstance(decoded, dict):
            decoded = {}
        packet['message'] = decoded.get('text', '')

        position = decoded.get('position') or {}
        if position:
            packet['latitude'] = position.get('latitude')
            packet['longitude'] = position.get('longitude')
            packet['altitude'] = position.get('altitude')
            packet['position_time'] = position.get('time')

        metrics = (decoded.get('telemetry') or {}).get('deviceMetrics') or {}
        if metrics:
            packet['battery_level'] = metrics.get('batteryLevel')
            packet['voltage'] = metrics.get('voltage')
            packet['channel_util'] = metrics.get('channelUtilization')
            packet['air_util_tx'] = metrics.get('airUtilTx')
            uptime_seconds = metrics.get('uptimeSeconds')
            if uptime_seconds is not None:
                packet['uptime_hours'] = uptime_seconds // 3600
                packet['uptime_minutes'] = (uptime_seconds % 3600) // 60

        packet['hop_limit'] = raw_packet.get('hopLimit')
        packet['priority'] = raw_packet.get('priority')
        packet['rssi'] = raw_packet.get('rxRssi', 'Unknown')
        packet['snr'] = raw_packet.get('rxSnr', 'Unknown')
    return packet


class RecentPackets:
    """Bounded, lock-protected list of the most recent packet dicts.

    ``items`` and ``lock`` are exposed because the web layer and older
    integrations read ``orchestrator.latest_packets`` under
    ``orchestrator.latest_packets_lock`` directly.
    """

    def __init__(self):
        self.items: list[dict] = []
        self.lock = threading.Lock()

    def __len__(self) -> int:
        return len(self.items)

    def append(self, packet: dict, limit: int) -> None:
        with self.lock:
            self.items.append(packet)
            overflow = len(self.items) - max(1, limit)
            if overflow > 0:
                del self.items[:overflow]

    def snapshot(self, offset: int = 0, limit: int | None = None,
                 newest_first: bool = True) -> tuple[list[dict], int]:
        """Return ``(copies, total)``.

        Each element is a shallow copy, so callers may add or change
        top-level keys (coordinates, decoded route...) without touching the
        dicts other threads are serialising.
        """
        with self.lock:
            total = len(self.items)
            if newest_first:
                stop = total - max(0, offset)
                start = 0 if limit is None else max(0, stop - max(0, limit))
                chunk = self.items[start:max(0, stop)]
            else:
                start = max(0, offset)
                chunk = self.items[start:] if limit is None else self.items[start:start + max(0, limit)]
        copies = [dict(p) for p in chunk]
        if newest_first:
            copies.reverse()
        return copies, total

    def load_from_db(self, db_handler, limit: int, resolve_name, skip=None) -> int:
        """Replace the window with the newest ``limit`` rows from the database.

        ``skip`` is an optional predicate; rows for which it returns True are
        left out (used to keep direct messages out of the feed).
        """
        limit = max(1, int(limit))
        with db_handler.lock:
            db_handler.cursor.execute(
                'SELECT *, rowid FROM packets ORDER BY timestamp DESC LIMIT ?', (limit,)
            )
            rows = db_handler.cursor.fetchall()

        loaded: list[dict] = []
        bad = 0
        for row in reversed(rows):
            try:
                packet = hydrate_packet_row(row, resolve_name)
            except Exception as e:      # one bad row must not abort the preload
                bad += 1
                logger.debug(f"Skipping unreadable packet row: {e}")
                continue
            if skip is not None and skip(packet):
                continue
            loaded.append(packet)
        if bad:
            logger.warning(f"Skipped {bad} unreadable packet row(s) while preloading")

        with self.lock:
            self.items[:] = loaded[-limit:]
            return len(self.items)
