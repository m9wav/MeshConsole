"""MeshtasticBackend basics against a fake interface (no radio, no network)."""

import threading

import pytest

pytest.importorskip("meshtastic")

from meshconsole.backend.meshtastic import MeshtasticBackend
from meshconsole.models import BackendType


class FakeInterface:
    def __init__(self):
        self.isConnected = threading.Event()
        self.isConnected.set()
        self._rxThread = threading.Thread(target=lambda: None)
        self.sent_text = []
        self.sent_data = []
        self.closed = False
        self.nodes = {}

    def sendText(self, text, destinationId=None, **kw):
        self.sent_text.append((destinationId, text))

    def sendData(self, data, destinationId=None, **kw):
        self.sent_data.append((destinationId, kw))

    def close(self):
        self.closed = True


class AliveThread:
    def __init__(self, alive=True):
        self.alive = alive

    def is_alive(self):
        return self.alive


@pytest.fixture
def backend():
    b = MeshtasticBackend(device_ip='192.0.2.1', connection_type='tcp', device_id='mt:test')
    iface = FakeInterface()
    iface._rxThread = AliveThread()
    b._interface = iface
    b._connected = True
    return b


def test_identity(backend):
    assert backend.backend_type == BackendType.MESHTASTIC
    assert backend.device_id == 'mt:test'
    assert backend.port_path == ''                      # TCP link holds no serial port


def test_usb_backend_reports_its_port():
    b = MeshtasticBackend(serial_port='/dev/ttyACM9', connection_type='usb')
    assert b.port_path == '/dev/ttyACM9'


def test_health_ok_when_link_alive(backend):
    assert backend.health_check() is True


def test_health_fails_when_reader_thread_died(backend):
    backend._interface._rxThread.alive = False
    assert backend.health_check() is False


def test_health_fails_when_library_flag_cleared(backend):
    backend._interface.isConnected.clear()
    assert backend.health_check() is False


def test_health_fails_without_interface():
    b = MeshtasticBackend(connection_type='tcp')
    assert b.health_check() is False


def test_connection_lost_event_marks_backend_down(backend):
    lost = []
    backend.on_connection_lost(lambda: lost.append(1))
    backend._on_connection_lost(object())               # someone else's interface
    assert backend.is_connected and lost == []
    backend._on_connection_lost(backend._interface)
    assert not backend._connected and lost == [1]
    assert backend.health_check() is False


def test_send_message(backend):
    backend.send_message('!11223344', 'hello')
    assert backend._interface.sent_text == [('!11223344', 'hello')]


def test_send_requires_connection(backend):
    backend._connected = False
    with pytest.raises(ConnectionError):
        backend.send_message('!11223344', 'hello')
    with pytest.raises(ConnectionError):
        backend.send_traceroute('!11223344')


def test_send_failure_propagates(backend):
    def boom(*a, **k):
        raise OSError("broken pipe")
    backend._interface.sendText = boom
    with pytest.raises(OSError):
        backend.send_message('!11223344', 'hello')


def test_traceroute_tracks_pending_request_and_reports_error(backend):
    results = []
    backend.on_traceroute_result(results.append)
    backend.send_traceroute('!11223344', hop_limit=4)
    assert backend._pending_traceroute[0] == '!11223344'
    assert len(backend._interface.sent_data) == 1
    # A routing error (no payload) completes the request as a failure.
    backend._process_traceroute_response(
        {'decoded': {'routing': {'errorReason': 'NO_RESPONSE'}}})
    assert backend._pending_traceroute is None
    assert len(results) == 1 and results[0]['success'] is False
    assert 'NO_RESPONSE' in results[0]['error']


def test_traceroute_send_failure_clears_pending(backend):
    def boom(*a, **k):
        raise OSError("gone")
    backend._interface.sendData = boom
    with pytest.raises(OSError):
        backend.send_traceroute('!11223344')
    assert backend._pending_traceroute is None


def test_disconnect_closes_interface(backend):
    iface = backend._interface
    backend.disconnect()
    assert iface.closed and backend._interface is None and not backend.is_connected


def test_unknown_node_name_lookup_is_negative_cached():
    class DB:
        calls = 0

        def lookup_node_name(self, node_id):
            DB.calls += 1
            return node_id

    b = MeshtasticBackend(connection_type='tcp', db_handler=DB())
    for _ in range(5):
        assert b.resolve_node_name('!deadbeef') == '!deadbeef'
    assert DB.calls == 1
