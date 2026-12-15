"""
MeshConsole Device Factory
--------------------------
Turns device configuration dicts into backend instances, and discovers USB
radios in ``auto`` mode.

A device config dict has the keys ``type`` (meshtastic|meshcore),
``connection_type`` (usb|tcp|ble), ``ip``, ``serial_port``, ``ble_address``,
``ble_pin``, ``tcp_host``, ``tcp_port``, ``device_id`` and ``label`` (what the
radio is called on screen; it does not rename the radio).  A feeder (a
MeshCore radio on another computer, see meshconsole.backend.feeder) has
``connection_type`` ``feeder`` with ``feeder_name`` and ``feeder_key``.

Author: M9WAV
License: MIT
"""

import logging
import os
import re
import time

from meshconsole.backend.base import MeshBackend
from meshconsole.models import BackendType

logger = logging.getLogger(__name__)

VALID_TYPES = ('meshtastic', 'meshcore')
VALID_CONNECTIONS = {
    'meshtastic': ('usb', 'tcp'),
    'meshcore': ('usb', 'tcp', 'ble', 'feeder'),
}
# A feeder's name is part of the id its packets are stored under.
_FEEDER_NAME = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$')


class DeviceConfigError(ValueError):
    """A device configuration entry is unusable."""


def validate_device_config(cfg: dict) -> None:
    """Raise DeviceConfigError if ``cfg`` cannot describe a device."""
    btype = (cfg.get('type') or '').lower()
    conn = (cfg.get('connection_type') or '').lower()
    if btype not in VALID_TYPES:
        raise DeviceConfigError(
            f"unknown device type {cfg.get('type')!r} (expected one of {', '.join(VALID_TYPES)})")
    if conn not in VALID_CONNECTIONS[btype]:
        raise DeviceConfigError(
            f"unsupported connection {cfg.get('connection_type')!r} for {btype} "
            f"(expected one of {', '.join(VALID_CONNECTIONS[btype])})")
    if conn == 'feeder':
        from meshconsole.backend.feeder import key_problem
        if not _FEEDER_NAME.match(str(cfg.get('feeder_name') or '')):
            raise DeviceConfigError(
                "a feeder's name is 1 to 32 letters, digits, '-' or '_' "
                "(the section is [Feeder.<name>])")
        problem = key_problem(str(cfg.get('feeder_key') or ''))
        if problem:
            raise DeviceConfigError(f"{problem} (make one with: meshconsole feeder-key)")
        return
    if btype == 'meshcore':
        if conn == 'usb' and not cfg.get('serial_port'):
            raise DeviceConfigError("meshcore usb device needs a serial_port")
        # BLE without an address is valid: the library scans for a device.
        if conn == 'tcp':
            if not cfg.get('tcp_host'):
                raise DeviceConfigError("meshcore tcp device needs a tcp_host")
            port = cfg.get('tcp_port')
            if port not in (None, ''):
                try:
                    if not 0 < int(port) < 65536:
                        raise ValueError
                except (TypeError, ValueError):
                    raise DeviceConfigError(f"invalid tcp_port {port!r}") from None
    elif conn == 'tcp' and not cfg.get('ip'):
        raise DeviceConfigError("meshtastic tcp device needs an ip")


def create_backend_from_config(cfg: dict, *, db_handler=None, sender_filter=None,
                               verbose: bool = False) -> MeshBackend:
    """Create (but do not connect) the backend described by ``cfg``.

    Raises DeviceConfigError for a bad entry and ImportError when the radio
    library for that device type is not installed.
    """
    validate_device_config(cfg)
    btype = cfg['type'].lower()
    conn = cfg['connection_type'].lower()
    device_id = cfg.get('device_id', '') or ''

    label = str(cfg.get('label') or '').strip()

    if btype == 'meshtastic':
        from meshconsole.backend.meshtastic import MeshtasticBackend
        backend = MeshtasticBackend(
            device_ip=cfg.get('ip') or '127.0.0.1',
            serial_port=cfg.get('serial_port') or None,
            connection_type=conn,
            sender_filter=sender_filter,
            db_handler=db_handler,
            verbose=verbose,
            device_id=device_id,
        )
        backend.label = label
        return backend

    if conn == 'feeder':
        from meshconsole.backend.feeder import FeederBackend
        backend = FeederBackend(key=cfg['feeder_key'], device_id=device_id or f"feeder:{cfg['feeder_name']}",
                                verbose=verbose)
        backend.label = label
        return backend

    from meshconsole.backend import create_backend
    address, port, pin = '', None, None
    if conn == 'ble':
        address = cfg.get('ble_address', '')
        pin = cfg.get('ble_pin') or None
    elif conn == 'usb':
        address = cfg.get('serial_port', '')
    else:
        address = cfg.get('tcp_host', '')
        port = int(cfg['tcp_port']) if cfg.get('tcp_port') else 4000
    backend = create_backend(
        BackendType.MESHCORE,
        connection_type=conn,
        address=address,
        port=port,
        pin=pin,
        verbose=verbose,
        device_id=device_id,
    )
    backend.label = label
    return backend


def build_backends(configs: list[dict], *, db_handler=None, sender_filter=None,
                   verbose: bool = False) -> tuple[list[MeshBackend], list[str]]:
    """Create backends for every usable config.

    Returns ``(backends, problems)``.  A bad or unsupported entry is reported
    in ``problems`` and skipped; it never prevents the other radios from
    being set up.
    """
    backends: list[MeshBackend] = []
    problems: list[str] = []
    for i, cfg in enumerate(configs):
        label = cfg.get('device_id') or f"device {i} ({cfg.get('type', '?')})"
        try:
            backends.append(create_backend_from_config(
                cfg, db_handler=db_handler, sender_filter=sender_filter, verbose=verbose))
        except DeviceConfigError as e:
            problems.append(f"{label}: {e}")
        except ImportError as e:
            problems.append(f"{label}: {e}")
    return backends, problems


def _canonical_port(path: str) -> str:
    try:
        return os.path.realpath(path) if path else ''
    except OSError:
        return path or ''


class HotplugScanner:
    """Finds newly attached USB radios in ``auto`` mode.

    Safety rules, because probing means writing bytes to a serial port:

    * a port already held by one of our backends is never probed;
    * scans happen at most every ``interval`` seconds;
    * a port that did not answer as a radio is retried with exponential
      back-off (30 s doubling to one hour) and forgotten when it disappears,
      so re-plugging a device probes it again straight away.
    """

    def __init__(self, interval: float = 30.0, list_ports=None, probe=None):
        self.interval = interval
        self._list_ports = list_ports
        self._probe = probe
        self._last_scan = 0.0
        # port -> (failures, retry_not_before)
        self._failed: dict[str, tuple[int, float]] = {}

    def due(self, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        return now - self._last_scan >= self.interval

    def scan(self, backends: list[MeshBackend], now: float | None = None) -> list:
        """Probe eligible ports; return a list of ``DetectedDevice``."""
        now = time.monotonic() if now is None else now
        self._last_scan = now

        if self._list_ports is None or self._probe is None:
            from meshconsole import autodetect
            list_ports = self._list_ports or autodetect.scan_serial_ports
            probe = self._probe or autodetect.probe_port
        else:
            list_ports, probe = self._list_ports, self._probe

        try:
            ports = list(list_ports())
        except Exception as e:
            logger.debug(f"Serial port scan failed: {e}")
            return []

        present = set(ports)
        for gone in [p for p in self._failed if p not in present]:
            del self._failed[gone]

        held = {_canonical_port(b.port_path) for b in backends if b.port_path}
        found = []
        for port in ports:
            if _canonical_port(port) in held:
                continue
            failures, not_before = self._failed.get(port, (0, 0.0))
            if now < not_before:
                continue
            try:
                device = probe(port)
            except Exception as e:
                logger.debug(f"Probe of {port} failed: {e}")
                device = None
            if device is None:
                failures += 1
                delay = min(3600.0, 30.0 * (2 ** (failures - 1)))
                self._failed[port] = (failures, now + delay)
                continue
            self._failed.pop(port, None)
            found.append(device)
        return found


def backend_for_detected(device, *, db_handler=None, verbose: bool = False) -> MeshBackend:
    """Create a backend for a ``DetectedDevice`` from auto-detection."""
    cfg = {
        'type': device.backend_type.value,
        'connection_type': 'usb',
        'serial_port': device.port,
        'device_id': '',
    }
    return create_backend_from_config(cfg, db_handler=db_handler, verbose=verbose)
