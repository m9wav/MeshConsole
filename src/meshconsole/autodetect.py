"""
MeshConsole USB Auto-Detection
-------------------------------
Scans serial ports and identifies MeshCore/Meshtastic devices.

Author: M9WAV
License: MIT
"""

import logging
from dataclasses import dataclass
from typing import Optional

import serial.tools.list_ports

from meshconsole.models import BackendType

logger = logging.getLogger(__name__)


@dataclass
class DetectedDevice:
    port: str
    backend_type: BackendType
    device_name: str = ""


def scan_serial_ports() -> list[str]:
    """Return serial port paths that likely have LoRa devices."""
    ports = []
    for port_info in serial.tools.list_ports.comports():
        description = (port_info.description or '').lower()
        device = port_info.device or ''
        # Skip Bluetooth ports and on-board UARTs/consoles that are never
        # USB radios (probing them only writes noise to something else).
        if 'bluetooth' in description or 'bluetooth' in device.lower():
            continue
        if device.startswith(('/dev/ttyS', '/dev/ttyAMA', '/dev/cu.debug', '/dev/cu.wlan')):
            continue
        ports.append(device)
    return sorted(ports)


def probe_meshcore(port: str, timeout: float = 8.0) -> Optional[DetectedDevice]:
    """Try to connect to a port as MeshCore. Returns DetectedDevice or None.

    The whole exchange (open + app-start query) shares one ``timeout`` and the
    port is always released again, including when the probe fails.
    """
    try:
        from meshconsole.backend.meshcore import MESHCORE_AVAILABLE
        if not MESHCORE_AVAILABLE:
            return None
    except ImportError:
        return None

    import asyncio
    try:
        from meshcore import MeshCore
    except ImportError:
        return None

    async def _probe():
        mc = None
        try:
            mc = await MeshCore.create_serial(port, 115200)
            if mc is None:
                return None
            info = await mc.commands.send_appstart()
            if info is None or not getattr(info, 'payload', None):
                return None
            err = getattr(getattr(info, 'type', None), 'name', '')
            if err == 'ERROR':
                return None
            payload = info.payload if isinstance(info.payload, dict) else {}
            name = payload.get('name', '') or payload.get('adv_name', '')
            return DetectedDevice(port=port, backend_type=BackendType.MESHCORE, device_name=name)
        finally:
            if mc is not None:
                try:
                    await asyncio.wait_for(mc.disconnect(), timeout=3)
                except Exception:
                    pass

    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(asyncio.wait_for(_probe(), timeout=timeout))
    except Exception as e:
        logger.debug(f"MeshCore probe failed on {port}: {e}")
        return None
    finally:
        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
        except Exception:
            pass
        loop.close()


def probe_meshtastic(port: str, timeout: float = 15.0) -> Optional[DetectedDevice]:
    """Try to connect to a port as Meshtastic. Returns DetectedDevice or None.

    The library's constructor blocks until the device has sent its config, so
    it runs in a helper thread that is abandoned (and its interface closed
    when it eventually returns) if ``timeout`` expires.
    """
    try:
        from meshconsole.backend.meshtastic import MESHTASTIC_AVAILABLE
        if not MESHTASTIC_AVAILABLE:
            return None
    except ImportError:
        return None

    try:
        import meshtastic.serial_interface
    except ImportError:
        return None

    import threading
    box: dict = {}
    abandoned = threading.Event()

    def _open():
        iface = None
        try:
            iface = meshtastic.serial_interface.SerialInterface(devPath=port)
            name = ""
            info = getattr(iface, 'myInfo', None)
            num = getattr(info, 'my_node_num', None) if info is not None else None
            if isinstance(num, int) and num:
                name = f"!{num:08x}"
            if info is not None:
                box['device'] = DetectedDevice(
                    port=port, backend_type=BackendType.MESHTASTIC, device_name=name)
        except BaseException as e:   # the library calls sys.exit() on some errors
            box['error'] = e
        finally:
            if iface is not None:
                try:
                    iface.close()
                except Exception:
                    pass

    t = threading.Thread(target=_open, name=f"probe-meshtastic-{port}", daemon=True)
    t.start()
    t.join(timeout)
    if t.is_alive():
        abandoned.set()
        logger.debug(f"Meshtastic probe timed out on {port}")
        return None
    if 'error' in box:
        logger.debug(f"Meshtastic probe failed on {port}: {box['error']}")
    return box.get('device')


def probe_port(port: str) -> Optional[DetectedDevice]:
    """Identify the radio on one port: MeshCore first (fails fast), then Meshtastic."""
    logger.info(f"Probing {port} for a mesh radio...")
    device = probe_meshcore(port)
    if device is None:
        device = probe_meshtastic(port)
    if device is not None:
        logger.info(f"  Found {device.backend_type.value} device "
                    f"{device.device_name or 'unnamed'} on {port}")
    return device


def auto_detect_devices(skip_ports=()) -> list[DetectedDevice]:
    """Scan serial ports and identify MeshCore/Meshtastic devices.

    ``skip_ports`` lists device paths that must not be touched (ports already
    held by a running backend).
    """
    import os
    skip = {os.path.realpath(p) for p in skip_ports if p}
    ports = [p for p in scan_serial_ports() if os.path.realpath(p) not in skip]
    if not ports:
        logger.info("No serial ports to scan")
        return []

    logger.info(f"Scanning {len(ports)} serial port(s): {', '.join(ports)}")
    detected = []
    for port in ports:
        device = probe_port(port)
        if device:
            detected.append(device)

    if not detected:
        logger.warning("No mesh devices detected on any serial port")

    return detected
