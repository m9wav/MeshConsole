"""
MeshConsole Backend Base Class
------------------------------
Abstract base class defining the interface all mesh backends must implement.

Author: M9WAV
License: MIT
"""

from abc import ABC, abstractmethod
from typing import Optional, Callable

from meshconsole.models import BackendType, UnifiedPacket, UnifiedNode


def contacts_snapshot(backend) -> list[tuple[str, dict]]:
    """Return a stable ``[(pubkey_prefix, contact), ...]`` list for a backend.

    A backend's contact table is mutated on its own thread; iterating the live
    dict from another thread raises ``RuntimeError: dictionary changed size
    during iteration``.  Everything outside the backend goes through here.
    Backends without contacts (Meshtastic) yield an empty list.
    """
    snap = getattr(backend, 'contacts_snapshot', None)
    if callable(snap):
        return snap()
    contacts = getattr(backend, '_contacts', None)
    if not contacts:
        return []
    for _ in range(5):
        try:
            return list(contacts.items())
        except RuntimeError:
            continue
    return []


class MeshBackend(ABC):
    """Abstract base class for mesh device backends."""

    #: Consecutive failed health checks before the supervisor reconnects.
    health_strikes_required: int = 2
    #: Lower bound between two reconnect attempts, in seconds.
    min_reconnect_interval: float = 5.0
    #: False for a radio that only listens (a feeder): it is never chosen to
    #: send a message, an advert, a traceroute or anything else.
    can_transmit: bool = True
    #: True for a radio on another computer that posts what it hears here.
    is_feeder: bool = False

    def __init__(self):
        self._device_id: str = ""
        #: What MeshConsole calls this radio on screen (``label`` in its
        #: config entry).  Empty: the radio's own name is used.  It never
        #: changes the name the radio has on the mesh.
        self.label: str = ""
        self._traceroute_callback: Callable[[dict], None] | None = None

    # ── Supervision ───────────────────────────────────────────────

    def health_check(self) -> bool:
        """Return True while the link to the device looks alive.

        Called every few seconds by the supervisor.  Must be cheap and must
        not raise.
        """
        return self.is_connected

    @property
    def port_path(self) -> str:
        """Serial device path this backend holds, or '' if not serial."""
        return ''

    def describe(self) -> str:
        """Short human-readable name for status displays."""
        return self.device_id

    # ── Traceroute results ────────────────────────────────────────

    def on_traceroute_result(self, callback: Callable[[dict], None]) -> None:
        """Register a callback receiving the result of *our own* traceroute."""
        self._traceroute_callback = callback

    def _report_traceroute(self, result: dict) -> None:
        cb = self._traceroute_callback
        if cb:
            try:
                cb(result)
            except Exception:
                pass

    @property
    def device_id(self) -> str:
        """Return a unique identifier for this backend instance.

        Format: ``{backend_type}:{local_node_id}`` by default, but can be
        overridden via the setter for user-assigned names.
        """
        if self._device_id:
            return self._device_id
        if self.local_node_id:
            return f"{self.backend_type.value}:{self.local_node_id}"
        return f"{self.backend_type.value}:{id(self)}"

    @device_id.setter
    def device_id(self, value: str):
        self._device_id = value

    @property
    @abstractmethod
    def backend_type(self) -> BackendType:
        """Return the backend type identifier."""
        ...

    @property
    @abstractmethod
    def is_connected(self) -> bool:
        """Return True if the backend is currently connected to a device."""
        ...

    @property
    @abstractmethod
    def local_node_id(self) -> Optional[str]:
        """Return the canonical node ID of the connected device, or None."""
        ...

    @abstractmethod
    def connect(self) -> None:
        """Establish connection to the device. May start background threads."""
        ...

    @abstractmethod
    def disconnect(self) -> None:
        """Cleanly disconnect from the device."""
        ...

    def reconnect(self) -> None:
        """Disconnect and reconnect to the same device."""
        self.disconnect()
        self.connect()

    @abstractmethod
    def get_nodes(self) -> dict[str, UnifiedNode]:
        """Return all known nodes, keyed by canonical node_id."""
        ...

    @abstractmethod
    def resolve_node_name(self, node_id: str) -> str:
        """Resolve a node ID to a human-readable name."""
        ...

    @abstractmethod
    def send_message(self, destination: str, message: str) -> None:
        """Send a text message to the specified destination."""
        ...

    @abstractmethod
    def send_traceroute(self, destination: str, hop_limit: int = 10) -> None:
        """Initiate a traceroute/path discovery to the destination."""
        ...

    @abstractmethod
    def on_packet_received(self, callback: Callable[[UnifiedPacket], None]) -> None:
        """Register a callback for incoming packets."""
        ...

    @abstractmethod
    def on_connection_established(self, callback: Callable[[], None]) -> None:
        """Register a callback for connection establishment."""
        ...

    @abstractmethod
    def on_connection_lost(self, callback: Callable[[], None]) -> None:
        """Register a callback for connection loss."""
        ...
