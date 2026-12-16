"""Orchestrator tests: zero-device start, packet worker, sends, traceroute
state, hot-plug, health, SSE cap, config/CLI plumbing."""

from datetime import datetime, timedelta
import os
import threading
import time

import pytest

from meshconsole import cli
from meshconsole.config import MeshConsoleConfig, resolve_config_path
from meshconsole.core import (
    MeshtasticTool,
    MeshtasticToolError,
    TracerouteBusyError,
    UnknownDeviceError,
)
from meshconsole.database import DatabaseHandler
from meshconsole.devices import HotplugScanner, validate_device_config, DeviceConfigError
from meshconsole.models import BackendType, UnifiedPacket
from meshconsole.sse import SSEBroker

from tests.test_supervisor import FakeBackend

ENV_VARS = [
    'MESHCONSOLE_CONFIG', 'MESHCONSOLE_DEVICE_CONFIGS', 'MESHCONSOLE_BACKEND_MODE',
    'MESHCONSOLE_DATABASE_FILE', 'MESHCONSOLE_WEB_HOST', 'MESHCONSOLE_WEB_PORT',
    'MESHTASTIC_WEB_ENABLED', 'MESHCORE_CONNECTION_TYPE', 'MESHCORE_SERIAL_PORT',
    'MESHCORE_BLE_ADDRESS', 'MESHCORE_TCP_HOST', 'MESHCORE_TCP_PORT',
]

AUTO_CONFIG = """
[Backend]
mode = auto
[Database]
file = data/mesh.db
max_packets_memory = 5
[Logging]
file = logs/mc.log
[Web]
host = 127.0.0.1
port = 5999
[Alerts]
enabled = true
keywords = mayday
webhook_url = https://example.org/secret-hook
"""


@pytest.fixture(autouse=True)
def clean_env(monkeypatch, tmp_path):
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.chdir(tmp_path)


def write_config(tmp_path, text=AUTO_CONFIG, name='config.ini', subdir='etc'):
    d = tmp_path / subdir
    d.mkdir(exist_ok=True)
    (d / 'data').mkdir(exist_ok=True)
    path = d / name
    path.write_text(text)
    return str(path)


@pytest.fixture
def tool(tmp_path):
    t = MeshtasticTool(config_file=write_config(tmp_path), web_enabled=True)
    # Never touch real serial ports from the test-suite.
    t._hotplug = HotplugScanner(list_ports=lambda: [], probe=lambda port: None)
    t.alerts._webhook_url = ''
    yield t
    t.cleanup()


def add_fake(tool, device_id='fake:1', kind=BackendType.MESHTASTIC, up=True):
    b = FakeBackend(device_id, kind)
    b.up = up
    tool._wire_backend(b)
    tool.backends.append(b)
    return b


def packet(text='hello', to_id='channel:Public', port='TEXT_MESSAGE_APP',
           kind=BackendType.MESHTASTIC, from_id='!aabbccdd', **kw):
    return UnifiedPacket(
        timestamp='2026-01-01T10:00:00', from_id=from_id, to_id=to_id,
        from_name='Alice', to_name='', port_name=port, backend=kind,
        message=text, raw_packet=kw.pop('raw_packet', {'decoded': {'text': text}}), **kw)


# ── Zero-device operation ─────────────────────────────────────────

class TestZeroDevices:

    def test_starts_with_no_radios_when_web_enabled(self, tool):
        assert tool.backends == []
        assert tool._connect_interface() == 0
        assert tool.is_connected is False
        health = tool.get_health()
        assert health['status'] == 'no_devices'
        assert health['backends'] == []
        assert health['auto_detect'] is True
        assert health['time']['utc'].endswith('Z')
        assert isinstance(health['time']['utc_offset_minutes'], int)
        assert tool.get_backend_status() == {} and tool.get_backend_status_list() == []
        assert tool.get_mesh_graph_data()['nodes'] == []
        assert tool.snapshot_packets() == ([], 0)

    def test_cli_commands_still_require_a_radio(self, tool):
        with pytest.raises(MeshtasticToolError):
            tool._connect_interface(require_connection=True)

    def test_sends_fail_cleanly_without_radios(self, tool):
        with pytest.raises(ConnectionError):
            tool.send_message('!11223344', 'hi')
        with pytest.raises(ConnectionError):
            tool.send_traceroute('mc:aabbccddeeff')
        assert tool.get_channels() == []
        assert tool.send_flood_advertisement()['success'] is False

    def test_start_background_is_non_blocking_and_idempotent(self, tool):
        tool.start_background()
        tool.start_background()
        deadline = time.time() + 5
        while not tool.supervisor.running and time.time() < deadline:
            time.sleep(0.01)
        assert tool.supervisor.running

    def test_web_app_serves_with_no_radios(self, tool):
        from meshconsole.web import create_app
        client = create_app(tool).test_client()
        assert client.get('/').status_code in (200, 302)


# ── Boot with a broken radio ──────────────────────────────────────

class TestBootFailures:

    def test_one_dead_radio_does_not_abort_startup(self, tool):
        good = add_fake(tool, 'good', up=False)
        bad = add_fake(tool, 'bad', up=False)
        bad.fail_connect = True
        assert tool._connect_interface() == 1
        assert good.is_connected and not bad.is_connected
        assert tool.supervisor.state_of(bad)['down'] is True
        assert tool.supervisor.state_of(bad)['attempts'] == 1
        health = tool.get_health()
        assert health['status'] == 'degraded'
        entry = next(e for e in health['backends'] if e['device_id'] == 'bad')
        assert entry['connected'] is False and 'last_error' in entry
        # The failure raised a device alert.
        assert any(e['kind'] == 'device_down' for e in tool.get_alert_events())

    def test_system_exit_from_radio_library_is_contained(self, tool):
        b = add_fake(tool, 'exits', up=False)
        b.connect = lambda: (_ for _ in ()).throw(SystemExit(1))
        assert tool._connect_interface() == 0

    def test_all_radios_dead_is_fatal_only_without_web(self, tool):
        add_fake(tool, 'bad', up=False).fail_connect = True
        assert tool._connect_interface() == 0
        with pytest.raises(MeshtasticToolError):
            tool._connect_interface(require_connection=True)

    def test_invalid_device_config_is_skipped(self, tmp_path):
        cfg = AUTO_CONFIG.replace('mode = auto', 'mode = dual') + """
[Devices]
count = 2
[Device.1]
type = meshcore
connection_type = usb
[Device.2]
type = warpdrive
connection_type = usb
"""
        t = MeshtasticTool(config_file=write_config(tmp_path, cfg), web_enabled=True)
        try:
            assert t.backends == []          # both unusable, neither fatal
            assert t._auto_mode is False
        finally:
            t.cleanup()


# ── Packet pipeline ───────────────────────────────────────────────

class TestPacketWorker:

    def test_backend_callback_only_enqueues(self, tool):
        b = add_fake(tool)
        seen = []
        real = tool._handle_backend_packet
        tool._handle_backend_packet = lambda p: (seen.append(threading.current_thread().name), real(p))
        b._packet_cb(packet())
        assert tool.drain_packets()
        assert seen == ['packet-worker']
        packets, total = tool.snapshot_packets()
        assert total == 1 and packets[0]['device_id'] == 'fake:1'
        assert packets[0]['backend'] == 'meshtastic'

    def test_listeners_see_each_packet_and_one_failing_stops_nothing(self, tool):
        b = add_fake(tool)
        seen = []

        def broken(p):
            raise RuntimeError("listener bug")

        tool.packet_listeners += [broken, lambda p: seen.append((p['to_id'], p.get('id')))]
        b._packet_cb(packet())
        assert tool.drain_packets()
        assert len(seen) == 1 and seen[0][0] == 'channel:Public' and seen[0][1]     # stored first
        assert tool.snapshot_packets()[1] == 1                                      # and still in the feed

    def test_handler_error_does_not_kill_worker(self, tool):
        b = add_fake(tool)
        calls = []

        def boom(p):
            calls.append(p)
            raise RuntimeError("bad packet")

        tool._handle_backend_packet = boom
        b._packet_cb(packet())
        b._packet_cb(packet())
        assert tool.drain_packets()
        assert len(calls) == 2 and tool._packet_worker.is_alive()

    def test_order_is_preserved_and_feed_is_trimmed(self, tool):
        b = add_fake(tool)
        for i in range(12):
            b._packet_cb(packet(text=f"m{i}"))
        assert tool.drain_packets()
        packets, total = tool.snapshot_packets()
        assert total == 5                               # max_packets_memory * 1 backend
        assert [p['message'] for p in packets] == ['m11', 'm10', 'm9', 'm8', 'm7']

    def test_snapshot_returns_copies(self, tool):
        add_fake(tool)._packet_cb(packet())
        tool.drain_packets()
        packets, _ = tool.snapshot_packets()
        packets[0]['route'] = ['mutated']
        packets[0]['message'] = 'changed'
        with tool.latest_packets_lock:
            assert 'route' not in tool.latest_packets[0]
            assert tool.latest_packets[0]['message'] == 'hello'

    def test_message_is_stored_once_with_device_id(self, tool):
        add_fake(tool)._packet_cb(packet(text='stored'))
        tool.drain_packets()
        with tool.db_handler.lock:
            tool.db_handler.cursor.execute("SELECT message FROM messages")
            rows = tool.db_handler.cursor.fetchall()
        assert rows == [('stored',)]

    def test_keyword_alert_fires_from_packet_path(self, tool):
        add_fake(tool)._packet_cb(packet(text='MAYDAY on the ridge'))
        tool.drain_packets()
        events = tool.get_alert_events()
        assert events and events[0]['kind'] == 'keyword'
        cfg = tool.get_alert_config()
        assert cfg['webhook_configured'] is False or 'secret-hook' not in repr(cfg)

    def test_hide_dm_from_feed_live_and_on_preload(self, tool):
        tool.hide_dm_from_feed = True
        b = add_fake(tool)
        b._packet_cb(packet(text='secret', to_id='!11223344'))
        b._packet_cb(packet(text='public'))
        tool.drain_packets()
        assert [p['message'] for p in tool.snapshot_packets()[0]] == ['public']
        # Restart: reloading from the database must not resurrect the DM.
        tool.latest_packets = []
        tool._load_recent_packets_from_db()
        assert [p['message'] for p in tool.snapshot_packets()[0]] == ['public']
        tool.hide_dm_from_feed = False
        tool.latest_packets = []
        tool._load_recent_packets_from_db()
        assert sorted(p['message'] for p in tool.snapshot_packets()[0]) == ['public', 'secret']

    def test_queue_overflow_drops_instead_of_blocking(self, tool, monkeypatch):
        import queue as _queue
        real = tool._packet_queue
        tool._packet_queue = _queue.Queue(maxsize=1)     # nobody draining this one
        try:
            tool._enqueue_packet(packet())
            tool._enqueue_packet(packet())
            tool._enqueue_packet(packet())
            assert tool._packets_dropped == 2
            assert tool.get_health()['packets_dropped'] == 2
        finally:
            tool._packet_queue = real


# ── Sending ───────────────────────────────────────────────────────

class TestSending:

    def test_destination_selects_backend_type(self, tool):
        mt = add_fake(tool, 'mt', BackendType.MESHTASTIC)
        mc = add_fake(tool, 'mc', BackendType.MESHCORE)
        tool.send_message('!11223344', 'a')
        tool.send_message('mc:aabbccddeeff', 'b')
        assert mt.sent == [('!11223344', 'a')] and mc.sent == [('mc:aabbccddeeff', 'b')]

    def test_never_falls_back_to_the_other_radio_type(self, tool):
        mt = add_fake(tool, 'mt', BackendType.MESHTASTIC)
        with pytest.raises(ConnectionError):
            tool.send_message('mc:aabbccddeeff', 'b')
        assert mt.sent == []

    def test_skips_disconnected_backend_of_same_type(self, tool):
        down = add_fake(tool, 'mt1', up=False)
        up = add_fake(tool, 'mt2')
        tool.send_message('!11223344', 'a')
        assert down.sent == [] and len(up.sent) == 1

    def test_unknown_device_id_is_an_error(self, tool):
        mt = add_fake(tool, 'mt')
        with pytest.raises(UnknownDeviceError):
            tool.send_message('!11223344', 'a', device_id='nope')
        with pytest.raises(UnknownDeviceError):
            tool.send_channel_message(0, 'a', device_id='nope')
        assert mt.sent == []

    def test_explicit_disconnected_device_is_an_error(self, tool):
        add_fake(tool, 'mt', up=False)
        with pytest.raises(ConnectionError):
            tool.send_message('!11223344', 'a', device_id='mt')

    def test_backend_failure_propagates(self, tool):
        mt = add_fake(tool, 'mt')
        mt.send_message = lambda d, m: (_ for _ in ()).throw(RuntimeError("radio said no"))
        with pytest.raises(RuntimeError):
            tool.send_message('!11223344', 'a')


# ── Traceroute ────────────────────────────────────────────────────

class TestTraceroute:

    def test_result_from_requesting_backend_completes(self, tool):
        mt = add_fake(tool, 'mt')
        tool.clear_traceroute_results()
        tool.send_traceroute('!11223344', 5)
        assert mt.traceroutes == [('!11223344', 5)]
        assert tool.traceroute_completed is False
        mt._report_traceroute({'success': True, 'hops_towards': []})
        assert tool.traceroute_completed is True
        result = tool.get_traceroute_results()
        assert result['success'] is True and result['destination'] == '!11223344'

    def test_result_from_other_backend_is_ignored(self, tool):
        mt = add_fake(tool, 'mt')
        other = add_fake(tool, 'mt2')
        tool.send_traceroute('!11223344')
        other._report_traceroute({'success': True})
        assert tool.traceroute_completed is False and tool.get_traceroute_results() == {}
        mt._report_traceroute({'success': True})
        assert tool.traceroute_completed is True

    def test_unsolicited_result_is_ignored(self, tool):
        mt = add_fake(tool, 'mt')
        mt._report_traceroute({'success': True})
        assert tool.traceroute_completed is False

    def test_late_result_after_clear_is_ignored(self, tool):
        mt = add_fake(tool, 'mt')
        tool.send_traceroute('!11223344')
        tool.clear_traceroute_results()
        mt._report_traceroute({'success': True})
        assert tool.get_traceroute_results() == {}

    def test_run_traceroute_returns_result(self, tool):
        mc = add_fake(tool, 'mc', BackendType.MESHCORE)
        mc.send_traceroute = lambda d, h=10: threading.Timer(
            0.05, lambda: mc._report_traceroute({'success': True, 'route': []})).start()
        result = tool.run_traceroute('mc:aabbccddeeff', timeout=5)
        assert result['success'] is True and result['destination'] == 'mc:aabbccddeeff'

    def test_run_traceroute_times_out(self, tool):
        add_fake(tool, 'mt')
        result = tool.run_traceroute('!11223344', timeout=0.05)
        assert result['success'] is False and result['timeout'] is True

    def test_only_one_traceroute_at_a_time(self, tool):
        add_fake(tool, 'mt')
        started = threading.Event()
        results = []

        def first():
            started.set()
            results.append(tool.run_traceroute('!11223344', timeout=0.5))

        t = threading.Thread(target=first)
        t.start()
        started.wait(2)
        time.sleep(0.05)
        with pytest.raises(TracerouteBusyError):
            tool.run_traceroute('!55667788', timeout=0.1)
        t.join(5)
        assert results[0]['timeout'] is True

    def test_send_failure_leaves_no_pending_request(self, tool):
        mt = add_fake(tool, 'mt')
        mt.send_traceroute = lambda d, h=10: (_ for _ in ()).throw(RuntimeError("nope"))
        with pytest.raises(RuntimeError):
            tool.send_traceroute('!11223344')
        assert tool._tr_request is None

    def test_legacy_attributes_still_work(self, tool):
        tool.traceroute_completed = True
        assert tool.traceroute_completed is True
        tool.is_traceroute_mode = True
        assert tool.is_traceroute_mode is True


# ── Hot-plug auto-detection ───────────────────────────────────────

class Detected:
    def __init__(self, port, backend_type=BackendType.MESHCORE):
        self.port = port
        self.backend_type = backend_type


class TestHotplug:

    def test_scanner_skips_held_ports_and_backs_off(self):
        probed = []
        scanner = HotplugScanner(interval=30, list_ports=lambda: ['/dev/held', '/dev/other'],
                                 probe=lambda p: probed.append(p))
        held = FakeBackend('held')
        held.__class__ = type('Held', (FakeBackend,), {'port_path': property(lambda s: '/dev/held')})
        assert scanner.scan([held], now=100.0) == []
        assert probed == ['/dev/other']
        scanner.scan([held], now=110.0)                 # inside the 30 s back-off
        assert probed == ['/dev/other']
        scanner.scan([held], now=131.0)
        assert probed == ['/dev/other', '/dev/other']
        scanner.scan([held], now=170.0)                 # second back-off is 60 s
        assert len(probed) == 2

    def test_scanner_rate_limit(self):
        scanner = HotplugScanner(interval=30, list_ports=lambda: [], probe=lambda p: None)
        assert scanner.due(now=1000.0)
        scanner.scan([], now=1000.0)
        assert not scanner.due(now=1020.0)
        assert scanner.due(now=1030.0)

    def test_replugged_port_is_probed_again_immediately(self):
        ports = ['/dev/a']
        probed = []
        scanner = HotplugScanner(list_ports=lambda: list(ports), probe=lambda p: probed.append(p))
        scanner.scan([], now=0.0)
        ports.clear()
        scanner.scan([], now=1.0)
        ports.append('/dev/a')
        scanner.scan([], now=2.0)
        assert probed == ['/dev/a', '/dev/a']

    def test_detected_radio_is_adopted(self, tool, monkeypatch):
        import meshconsole.core as core
        fake = FakeBackend('meshcore:usb:/dev/new', BackendType.MESHCORE)
        monkeypatch.setattr(core, 'backend_for_detected', lambda device, **kw: fake)
        tool._hotplug = HotplugScanner(list_ports=lambda: ['/dev/new'],
                                       probe=lambda p: Detected(p))
        assert tool._hotplug_scan() == 1
        assert tool.backends == [fake] and fake.is_connected
        assert tool.backend_mode == 'meshcore'
        assert tool.get_health()['status'] == 'ok'

    def test_unplugged_auto_radio_is_forgotten(self, tool, monkeypatch, tmp_path):
        import meshconsole.core as core
        port = tmp_path / 'ttyFAKE0'
        port.write_text('')
        fake = FakeBackend('meshcore:usb:fake', BackendType.MESHCORE)
        fake.__class__ = type('Usb', (FakeBackend,), {'port_path': property(lambda s: str(port))})
        monkeypatch.setattr(core, 'backend_for_detected', lambda device, **kw: fake)
        present = [str(port)]
        tool._hotplug = HotplugScanner(list_ports=lambda: list(present),
                                       probe=lambda p: Detected(p))
        assert tool._hotplug_scan() == 1
        # Still plugged in but momentarily down: kept (the supervisor retries it).
        fake.up = False
        tool._hotplug_scan()
        assert fake in tool.backends
        # Unplugged: removed, so a re-plug does not leave a dead duplicate.
        port.unlink()
        present.clear()
        tool._hotplug_scan()
        assert tool.backends == [] and tool.get_health()['status'] == 'no_devices'

    def test_explicit_devices_never_probe(self, tmp_path):
        cfg = AUTO_CONFIG.replace('mode = auto', 'mode = meshcore') + """
[MeshCore]
connection_type = usb
serial_port = /dev/does-not-exist
"""
        t = MeshtasticTool(config_file=write_config(tmp_path, cfg), web_enabled=True)
        try:
            probed = []
            t._hotplug = HotplugScanner(list_ports=lambda: ['/dev/x'],
                                        probe=lambda p: probed.append(p))
            assert t._auto_mode is False
            assert t._hotplug_scan() == 0
            t._on_supervisor_tick()
            assert probed == []
        finally:
            t.cleanup()


# ── SSE ───────────────────────────────────────────────────────────

class TestSSE:

    def test_subscriber_cap(self):
        broker = SSEBroker(max_subscribers=2)
        a, b = broker.subscribe(), broker.subscribe()
        assert a is not None and b is not None
        assert broker.subscribe() is None
        broker.unsubscribe(a)
        broker.unsubscribe(None)
        assert broker.subscribe() is not None

    def test_slow_client_drops_oldest(self):
        broker = SSEBroker(queue_size=3)
        q = broker.subscribe()
        for i in range(10):
            broker.publish({'n': i})
        assert [q.get_nowait()['n'] for _ in range(3)] == [7, 8, 9]

    def test_orchestrator_publishes_packets(self, tool):
        q = tool.subscribe_sse()
        add_fake(tool)._packet_cb(packet())
        tool.drain_packets()
        event = q.get(timeout=2)
        assert event['event'] == 'packet' and event['port_name'] == 'TEXT_MESSAGE_APP'
        assert tool.get_health()['sse_clients'] == 1
        tool.unsubscribe_sse(q)
        assert tool.get_health()['sse_clients'] == 0

    def test_a_meshcore_packet_tells_which_trunks_it_crossed(self, tool):
        a, b = 'aa11' + '0' * 60, 'bb22' + '0' * 60
        tool.db_handler.upsert_node(a, 'meshcore', 'Tor Relay', 50.5, -4.0)
        tool.db_handler.upsert_node(b, 'meshcore', 'Moor Top', 50.6, -3.8)
        tool.path_solver.refresh()
        q = tool.subscribe_sse()
        radio = add_fake(tool, 'fake:mc', BackendType.MESHCORE)

        def heard(path, n, **more):
            radio._packet_cb(packet(port='GRP_TXT', kind=BackendType.MESHCORE, from_id='mc:mesh', to_id='broadcast',
                                    raw_packet={'path': path, 'path_hash_size': 2, 'pkt_hash': n, **more}))
            tool.drain_packets()
            return q.get(timeout=2)['steps']

        assert heard('aa11bb22', 1) == [['mc:aa1100000000', 'mc:bb2200000000'], ['mc:bb2200000000', 'station']]
        assert heard('aa11', 1) == [['mc:aa1100000000', 'station']]          # the same packet by another last hop
        assert heard('aa11bb22', 2, route_typename='DIRECT') == []           # a path still ahead of the packet
        trunks = {(t['a'], t['b']): t['packets'] for t in tool.backbone.snapshot(1)['trunks']}
        assert trunks[('aa1100000000', 'bb2200000000')] == 1 and len(trunks) == 3
        assert not tool.path_solver.book.direct('bb2200000000') or tool.path_solver.book.count('bb2200000000', '@station') == 1
        tool.unsubscribe_sse(q)

    def test_shutting_down_waits_for_the_history_reader(self, tool):
        tool.cleanup()
        assert tool._closing.is_set() and not tool._history.is_alive()

    def test_a_history_read_cut_short_leaves_nothing_stored(self, tool):
        a, b = 'aa11' + '0' * 60, 'bb22' + '0' * 60
        tool.db_handler.upsert_node(a, 'meshcore', 'Tor Relay', 50.5, -4.0)
        tool.db_handler.upsert_node(b, 'meshcore', 'Moor Top', 50.6, -3.8)
        tool.path_solver.refresh()
        for n in range(3):
            tool.db_handler.log_packet({
                'timestamp': datetime.now().isoformat(), 'from_id': 'mc:mesh', 'to_id': 'broadcast', 'port_name': 'GRP_TXT',
                'payload': '', 'message': '', 'backend': 'meshcore',
                'raw_packet': {'path': 'aa11bb22', 'path_hash_size': 2, 'pkt_hash': n}})
        learn = tool.path_solver.learn
        tool.path_solver.learn = lambda *a, **k: (learn(*a, **k), tool._closing.set())[0]     # shutdown after the first
        tool._backfill_path_steps()
        assert tool.path_solver.book.count('aa1100000000', 'bb2200000000') == 1
        tool.cleanup()                                                         # flushes what may be flushed
        again = DatabaseHandler(tool.db_file)
        try:
            assert again.load_path_steps() == []                               # so the next start reads it all again
        finally:
            again.close()

    def test_the_last_day_is_read_back_from_stored_packets(self, tool):
        a, b = 'aa11' + '0' * 60, 'bb22' + '0' * 60
        tool.db_handler.upsert_node(a, 'meshcore', 'Tor Relay', 50.5, -4.0)
        tool.db_handler.upsert_node(b, 'meshcore', 'Moor Top', 50.6, -3.8)
        tool.path_solver.refresh()
        now = datetime.now()
        for hours, n in ((30, 1), (5, 2), (5, 2), (0.2, 3)):
            tool.db_handler.log_packet({
                'timestamp': (now - timedelta(hours=hours)).isoformat(), 'from_id': 'mc:mesh', 'to_id': 'broadcast',
                'port_name': 'GRP_TXT', 'payload': '', 'message': '', 'backend': 'meshcore',
                'raw_packet': {'path': 'aa11bb22', 'path_hash_size': 2, 'pkt_hash': n}})
        tool.db_handler.log_packet({'timestamp': now.isoformat(), 'from_id': '!1', 'to_id': '!2', 'port_name': 'TEXT_MESSAGE_APP',
                                    'payload': '', 'message': '', 'backend': 'meshtastic', 'raw_packet': {'path': 'aa11bb22'}})
        rows = list(tool.db_handler.iter_meshcore_raw_since((now - timedelta(hours=24)).isoformat()))
        assert [raw['pkt_hash'] for _, raw in rows] == [2, 2, 3]            # oldest first, MeshCore only, a day at most
        assert tool.db_handler.last_packet_rowid() == 5
        assert len(list(tool.db_handler.iter_meshcore_raw_since('2000-01-01', upto=2))) == 2
        tool._read_path_history(tool.db_handler.last_packet_rowid())
        assert tool.backbone.ready is True
        assert tool.path_solver.book.count('aa1100000000', 'bb2200000000') == 4     # every stored path taught a step
        assert tool.backbone.snapshot(24)['packets'] == 2 and tool.backbone.snapshot(1)['packets'] == 1


# ── Config and CLI ────────────────────────────────────────────────

class TestConfigPaths:

    def test_default_config_resolves_against_cwd(self, tmp_path):
        assert resolve_config_path(None) == ('config.ini', None)
        cfg = MeshConsoleConfig()
        assert cfg.database_file == 'meshtastic_messages.db'
        assert not os.path.isabs(cfg.log_file)

    def test_explicit_config_resolves_next_to_file(self, tmp_path):
        path = write_config(tmp_path)
        cfg = MeshConsoleConfig(path)
        etc = os.path.dirname(path)
        assert cfg.database_file == os.path.join(etc, 'data', 'mesh.db')
        assert cfg.log_file == os.path.join(etc, 'logs', 'mc.log')

    def test_env_config_and_absolute_paths(self, tmp_path, monkeypatch):
        abs_db = str(tmp_path / 'var' / 'mesh.db')
        path = write_config(tmp_path, AUTO_CONFIG.replace('data/mesh.db', abs_db))
        monkeypatch.setenv('MESHCONSOLE_CONFIG', path)
        cfg = MeshConsoleConfig()
        assert cfg.loaded and cfg.database_file == abs_db
        assert cfg.backend_mode == 'auto' and cfg.has_explicit_devices() is False

    def test_orchestrator_uses_configured_database(self, tool, tmp_path):
        assert tool.db_file == str(tmp_path / 'etc' / 'data' / 'mesh.db')
        assert os.path.exists(tool.db_file)
        assert tool.web_host == '127.0.0.1' and tool.web_port == 5999
        assert tool.config.get('Web', 'port') == '5999'      # ConfigParser API kept

    def test_retention_and_alert_settings(self, tmp_path):
        path = write_config(tmp_path, """
[Database]
max_age_days = 30
messages_max_age_days = 365
max_db_size_mb = 512
[Alerts]
enabled = yes
watch_nodes = !a1b2c3d4, mc:0123456789ab
battery_below = 15
node_offline_minutes = 45
""")
        cfg = MeshConsoleConfig(path)
        assert (cfg.db_max_age_days, cfg.db_messages_max_age_days, cfg.db_max_size_mb) == (30, 365, 512)
        assert cfg.alerts['watch_nodes'] == ['!a1b2c3d4', 'mc:0123456789ab']
        assert cfg.alerts['battery_below'] == 15 and cfg.alerts['device_disconnect'] is True

    def test_bad_numeric_settings_fall_back_instead_of_crashing(self, tmp_path):
        # A blank or malformed number must not kill the web server or crash startup.
        path = write_config(tmp_path, """
[Web]
threads =
port = 7.5
sse_max_clients = 1e3
[Database]
max_age_days = lots
max_packets_memory = 16 ; inline note
""")
        cfg = MeshConsoleConfig(path)
        assert cfg.web_threads == 32                 # blank -> default, a live dashboard not a dead one
        assert cfg.web_port == 7                      # int(float('7.5'))
        assert cfg.sse_max_clients == 1000            # 1e3
        assert cfg.db_max_age_days == 0               # garbage -> default, no traceback at startup
        assert cfg.max_packets_memory == 1000         # inline note is not a number here -> default

    def test_an_unusable_device_config_env_var_fails_closed(self, tmp_path, monkeypatch):
        # Setting MESHCONSOLE_DEVICE_CONFIGS is how devices are pinned off; a typo
        # must configure nothing, never fall back to the radios in the config file.
        path = write_config(tmp_path, """
[Backend]
mode = dual
[Device]
connection_type = tcp
ip = 192.0.2.10
[MeshCore]
connection_type = usb
serial_port = /dev/serial/by-id/usb-test
""")
        cfg = MeshConsoleConfig(path)
        assert len(cfg.get_device_configs()) == 2            # no env var: the file's radios
        for bad in ('{}', 'null', '[1,2', 'not json', '"x"'):
            monkeypatch.setenv('MESHCONSOLE_DEVICE_CONFIGS', bad)
            assert cfg.get_device_configs() == [], bad       # set but unusable -> no devices
        monkeypatch.setenv('MESHCONSOLE_DEVICE_CONFIGS', '[]')
        assert cfg.get_device_configs() == []                # explicit empty still means none

    def test_legacy_dual_config_builds_both_devices(self, tmp_path):
        path = write_config(tmp_path, """
[Backend]
mode = dual
[Device]
connection_type = tcp
ip = 192.0.2.10
[MeshCore]
connection_type = usb
serial_port = /dev/serial/by-id/usb-test
""")
        cfg = MeshConsoleConfig(path)
        assert cfg.device_config_source() == 'legacy'
        configs = cfg.get_device_configs()
        assert [c['type'] for c in configs] == ['meshtastic', 'meshcore']
        assert configs[1]['serial_port'] == '/dev/serial/by-id/usb-test'

    def test_a_listed_radio_can_be_given_a_label(self, tmp_path):
        path = write_config(tmp_path, """
[Devices]
count = 2
[Device.0]
type = meshcore
connection_type = usb
serial_port = /dev/serial/by-id/usb-one
label =   Shack MeshCore
[Device.1]
type = meshcore
connection_type = usb
serial_port = /dev/serial/by-id/usb-two
""")
        configs = MeshConsoleConfig(path).get_device_configs()
        assert [c['label'] for c in configs] == ['Shack MeshCore', '']
        # the label is not the id the radio's packets are stored under
        assert [c['device_id'] for c in configs] == ['', '']


class TestRadioLabel:
    """A radio's ``label`` is what the station calls it on screen. The name
    the radio has on the mesh is not touched by it."""

    def radio(self, tool, label='', own='Nightjar c883'):
        b = add_fake(tool, 'meshcore:mc:c8833960d9b3', BackendType.MESHCORE)
        b._device_name = own
        b.label = label
        return b

    def names(self, tool):
        return (tool.get_health()['backends'][0]['name'],
                tool.get_backend_status_list()[0].get('device_name'),
                tool.get_device_telemetry()[0]['name'],
                tool.get_meshcore_devices()[0]['device_name'])

    def test_without_a_label_a_radio_goes_by_its_own_name(self, tool):
        self.radio(tool)
        assert self.names(tool) == ('Nightjar c883',) * 4

    def test_with_a_label_the_station_calls_it_that(self, tool):
        self.radio(tool, label='Nightjar MC')
        assert self.names(tool) == ('Nightjar MC',) * 4

    def test_a_blank_label_is_no_label(self, tool):
        self.radio(tool, label='   ')
        assert self.names(tool) == ('Nightjar c883',) * 4

    def test_a_label_with_no_name_from_the_radio_yet(self, tool):
        self.radio(tool, label='Nightjar MC', own=None)
        assert self.names(tool) == ('Nightjar MC',) * 4

    def test_the_node_keeps_its_own_name(self, tool):
        b = self.radio(tool, label='Nightjar MC')
        assert tool._device_name(b) == 'Nightjar c883'
        assert tool._radio_label(b) == 'Nightjar MC'
        local = b.local_node_id
        assert tool.resolve_node_names_bulk([local], db_fallback=False)[local] == 'Nightjar c883'

    def test_the_factory_hands_the_label_to_the_radio(self, monkeypatch):
        from meshconsole import devices
        made = FakeBackend('x', BackendType.MESHCORE)
        monkeypatch.setattr('meshconsole.backend.create_backend', lambda *a, **k: made)
        cfg = {'type': 'meshcore', 'connection_type': 'usb', 'serial_port': '/dev/serial/by-id/usb-one',
               'label': ' Nightjar MC '}
        assert devices.create_backend_from_config(cfg).label == 'Nightjar MC'
        del cfg['label']
        assert devices.create_backend_from_config(cfg).label == ''


class TestCLI:

    def test_version_comes_from_package(self, capsys):
        from meshconsole import __version__
        with pytest.raises(SystemExit):
            cli.build_parser().parse_args(['--version'])
        assert __version__ in capsys.readouterr().out

    def test_serve_and_global_config(self):
        args = cli.build_parser().parse_args(['--config', '/etc/meshconsole/config.ini', 'serve'])
        assert args.command == 'serve' and args.config == '/etc/meshconsole/config.ini'

    def test_listen_web_and_db_subcommands(self):
        p = cli.build_parser()
        assert p.parse_args(['listen', '--web']).web is True
        assert p.parse_args(['db', 'info']).db_command == 'info'
        assert p.parse_args(['db', 'prune', '--days', '7']).days == 7
        assert p.parse_args(['db', 'compact']).db_command == 'compact'

    @pytest.mark.parametrize('spec,key,value', [
        ('meshtastic:usb:/dev/ttyACM0', 'serial_port', '/dev/ttyACM0'),
        ('meshtastic:tcp:192.168.1.5', 'ip', '192.168.1.5'),
        ('meshcore:ble:AA:BB:CC:DD:EE:FF', 'ble_address', 'AA:BB:CC:DD:EE:FF'),
        ('MeshCore:TCP:host.example:5000', 'tcp_port', '5000'),
    ])
    def test_device_spec_parsing(self, spec, key, value):
        assert cli._parse_device_spec(spec)[key] == value

    @pytest.mark.parametrize('spec', [
        'meshtastic', 'meshtastic:usb', 'warp:usb:/dev/x', 'meshcore:carrier-pigeon:x',
        'meshcore:tcp:host:notaport', 'meshtastic:usb:',
    ])
    def test_bad_device_specs_are_rejected(self, spec):
        with pytest.raises(ValueError):
            cli._parse_device_spec(spec)

    def test_validate_device_config(self):
        validate_device_config({'type': 'meshtastic', 'connection_type': 'usb'})
        with pytest.raises(DeviceConfigError):
            validate_device_config({'type': 'meshcore', 'connection_type': 'usb'})

    def test_db_info_runs_without_radio(self, tmp_path, capsys):
        path = write_config(tmp_path)
        with pytest.raises(SystemExit) as exc:
            cli.cli_main(['--config', path, 'db', 'info'])
        assert exc.value.code == 0
        out = capsys.readouterr().out
        assert 'Database' in out and 'mesh.db' in out

    def test_db_prune_messages_days_actually_deletes_messages(self, tmp_path, capsys):
        # Regression: `db prune --messages-days N` used to report success and
        # delete nothing (it fell through to packet-only pruning).
        path = write_config(tmp_path)
        db_file = MeshConsoleConfig(path).database_file
        db = DatabaseHandler(db_file)
        old = (datetime.now() - timedelta(days=100)).isoformat()
        db.log_message(old, 'mc:aa11', 'channel:Public', 'TEXT_MESSAGE', 'old chatter', backend='meshcore')
        db.close()
        with pytest.raises(SystemExit) as exc:
            cli.cli_main(['--config', path, 'db', 'prune', '--messages-days', '30'])
        assert exc.value.code == 0
        again = DatabaseHandler(db_file)
        with again.lock:
            again.cursor.execute('SELECT COUNT(*) FROM messages')
            left = again.cursor.fetchone()[0]
        again.close()
        assert left == 0
        assert '1 messages older than 30 days' in capsys.readouterr().out

    def test_missing_config_file_is_reported(self, tmp_path, capsys):
        with pytest.raises(SystemExit) as exc:
            cli.cli_main(['--config', str(tmp_path / 'nope.ini'), 'stats'])
        assert exc.value.code == 2

    def test_bad_device_exits_with_usage_error(self, capsys):
        with pytest.raises(SystemExit) as exc:
            cli.cli_main(['listen', '--device', 'warp:usb:/dev/x'])
        assert exc.value.code == 2
        assert 'warp' in capsys.readouterr().err


# ── Route decoding: node IDs on hops ──────────────────────────────

class ContactBackend(FakeBackend):
    def __init__(self, contacts):
        super().__init__('mc:dev', BackendType.MESHCORE)
        self.up = True
        self._contacts = contacts
        self._contacts_generation = 1
        self._device_name = 'Local'


HILLTOP = 'c6a1b2c3d4e5' + '0' * 52
VALLEY = 'c6ffeeddccbb' + '0' * 52


def _last_heard(tool, full_key, days):
    """Set when a node last announced itself, and have it read again."""
    when = (datetime.now() - timedelta(days=days)).isoformat()
    with tool.db_handler.lock:
        tool.db_handler.cursor.execute("UPDATE nodes_live SET last_seen = ? WHERE full_key = ?", (when, full_key))
        tool.db_handler.conn.commit()
    tool.path_solver.refresh()
    tool._decoder._gen = -1
    return when


class TestDecodeRouteNodeIds:

    @pytest.fixture(autouse=True)
    def evidence(self, tool):
        # Hop candidates need reception evidence (see RouteDecoder eligibility).
        tool.db_handler.upsert_node(HILLTOP, 'meshcore', name='Hilltop', path_len=1)
        tool.db_handler.upsert_node(VALLEY, 'meshcore', name='Valley', path_len=1)

    def test_unique_hop_gets_node_id(self, tool):
        tool.backends.append(ContactBackend({
            'c6a1b2c3d4e5': {'adv_name': 'Hilltop', '_full_pub_key': HILLTOP},
        }))
        with tool.db_handler.lock:
            tool.db_handler.cursor.execute("DELETE FROM nodes_live WHERE full_key = ?", (VALLEY,))
            tool.db_handler.conn.commit()
        hops = tool.decode_route('c6ff')
        assert hops[0]['name'] == 'Hilltop'
        assert hops[0]['node_id'] == 'mc:c6a1b2c3d4e5'
        assert hops[1]['name'] is None and hops[1]['node_id'] is None

    def test_a_node_not_heard_for_the_stations_period_is_not_offered_as_a_hop(self, tool):
        # Hilltop and Valley share a byte, and Valley has not been heard since the spring.
        tool._history.join(timeout=10)                  # who has been relaying is known from here on
        tool._decoder._nodeinfo_cache_ttl = 0
        assert tool.decode_route('c6')[0]['candidates'] == 2
        _last_heard(tool, VALLEY, days=200)
        hop = tool.decode_route('c6')[0]
        assert (hop['candidates'], hop['name'], hop['node_id']) == (1, 'Hilltop', 'mc:c6a1b2c3d4e5')
        assert tool.is_current_key(HILLTOP) and not tool.is_current_key(VALLEY[:12])
        # Two bytes that are Valley's alone name it outright, whenever it was last heard.
        named = tool.decode_route(VALLEY[:4], 2)[0]
        assert (named['name'], named['node_id']) == ('Valley', 'mc:c6ffeeddccbb')
        # Gone altogether, a byte that only it had names nobody.
        _last_heard(tool, HILLTOP, days=200)
        assert tool.decode_route('c6')[0]['candidates'] == 0
        assert tool.current_floor() < datetime.now().isoformat()

    def test_a_node_only_the_radio_knows_is_still_offered(self, tool):
        tool._history.join(timeout=10)
        stranger = 'c6' + '9' * 62
        tool.backends.append(ContactBackend({stranger[:12]: {'adv_name': 'Radio Only', '_full_pub_key': stranger}}))
        tool.db_handler.upsert_node(stranger, 'meshcore', name='Radio Only', path_len=1)
        with tool.db_handler.lock:
            tool.db_handler.cursor.execute("DELETE FROM nodes_live WHERE full_key IN (?, ?)", (HILLTOP, VALLEY))
            tool.db_handler.conn.commit()
        assert tool.decode_route('c6')[0]['node_id'] == f'mc:{stranger[:12]}'

    def test_ambiguous_hop_has_no_node_id(self, tool):
        tool.backends.append(ContactBackend({
            'c6a1b2c3d4e5': {'adv_name': 'Hilltop', '_full_pub_key': 'c6a1b2c3d4e5' + '0' * 52},
            'c6ffeeddccbb': {'adv_name': 'Valley', '_full_pub_key': 'c6ffeeddccbb' + '0' * 52},
        }))
        hop = tool.decode_route('c6')[0]
        assert hop['candidates'] == 2
        if hop['ambiguous']:
            assert hop['node_id'] is None
        else:
            assert hop['node_id'] in ('mc:c6a1b2c3d4e5', 'mc:c6ffeeddccbb')

    def test_cache_invalidated_when_contacts_change(self, tool):
        with tool.db_handler.lock:
            tool.db_handler.cursor.execute("DELETE FROM nodes_live WHERE full_key = ?", (VALLEY,))
            tool.db_handler.conn.commit()
        b = ContactBackend({})
        tool.backends.append(b)
        tool._decoder._nodeinfo_cache_ttl = 0
        first = tool.decode_route('c6')[0]
        assert first['candidates'] == 1 and first['node_id'] == 'mc:c6a1b2c3d4e5'
        tool.db_handler.upsert_node('c6' + '9' * 62, 'meshcore', name='Twin', path_len=1)
        assert tool.decode_route('c6')[0]['candidates'] == 1      # served from cache
        b._contacts_generation += 1
        assert tool.decode_route('c6')[0]['candidates'] == 2

    def test_concurrent_decodes_are_safe(self, tool):
        b = ContactBackend({f'{i:02x}a1b2c3d4e5': {'adv_name': f'N{i}',
                                                  '_full_pub_key': f'{i:02x}a1b2c3d4e5' + '0' * 52}
                            for i in range(64)})
        tool.backends.append(b)
        errors = []

        def work(seed):
            try:
                for i in range(200):
                    path = ''.join(f'{(seed + i + k) % 64:02x}' for k in range(3))
                    assert len(tool.decode_route(path)) == 3
                    if i % 40 == 0:
                        b._contacts_generation += 1
            except Exception as e:      # pragma: no cover
                errors.append(e)

        threads = [threading.Thread(target=work, args=(s,)) for s in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        assert errors == []


class TestOwnStationName:
    def test_a_radios_own_id_resolves_to_its_station_name(self, tool):
        b = add_fake(tool, 'meshcore:fake', BackendType.MESHCORE)
        b._device_name = 'Hilltop Station'
        local = b.local_node_id
        assert local
        names = tool.resolve_node_names_bulk([local, 'mc:someoneelse00'], db_fallback=False)
        assert names[local] == 'Hilltop Station'
        assert names['mc:someoneelse00'] == 'mc:someoneelse00'

    def test_no_name_known_yet_leaves_the_id(self, tool):
        b = add_fake(tool, 'meshcore:fake', BackendType.MESHCORE)
        b._device_name = ''
        local = b.local_node_id
        assert tool.resolve_node_names_bulk([local], db_fallback=False)[local] == local


# ── Stop signals ─────────────────────────────────────────────────

class TestStopSignals:
    """`systemctl stop` can deliver SIGTERM twice, and the handler runs in the
    middle of whatever the main thread was doing; it must do no work itself."""

    @pytest.fixture
    def handlers(self):
        import signal
        saved = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
        yield signal
        for sig, handler in saved.items():
            signal.signal(sig, handler)

    def test_first_signal_unwinds_and_a_second_is_ignored(self, tool, handlers, monkeypatch, caplog):
        signal = handlers
        cleanups, seen = [], {}

        def listening():
            seen['handler'] = signal.getsignal(signal.SIGTERM)
            seen['handler'](signal.SIGTERM, None)                        # the first TERM
            raise AssertionError("the first signal should have unwound the main thread")

        real_cleanup = tool.cleanup

        def cleanup():
            cleanups.append(1)
            if len(cleanups) == 1:
                assert seen['handler'](signal.SIGTERM, None) is None     # a second TERM, mid-shutdown
            real_cleanup()

        monkeypatch.setattr(tool, '_listen', listening)
        monkeypatch.setattr(tool, 'cleanup', cleanup)
        with caplog.at_level('INFO', logger='meshconsole.core'):
            tool.start_listening()                                       # returns; nothing escapes
        assert cleanups == [1]                                           # (the fixture tidies up once more later)
        assert [r.message for r in caplog.records].count('Script terminated.') == 1

    def test_handler_itself_does_no_work(self, tool, handlers, monkeypatch):
        signal = handlers
        seen = {}

        def listening():
            seen['handler'] = signal.getsignal(signal.SIGTERM)
            return                                                       # supervisor stopped by itself

        monkeypatch.setattr(tool, '_listen', listening)
        calls = []
        monkeypatch.setattr(tool, 'cleanup', lambda: calls.append('cleanup'))
        tool.start_listening()
        assert calls == ['cleanup']                                      # an ordinary return still tidies up
        with pytest.raises(KeyboardInterrupt):
            seen['handler'](signal.SIGTERM, None)
        assert calls == ['cleanup']                                      # the handler did not run the shutdown
        assert seen['handler'](signal.SIGTERM, None) is None             # and stays quiet afterwards

    def test_ctrl_c_stops_cleanly(self, tool, handlers, monkeypatch, capsys):
        def listening():
            raise KeyboardInterrupt

        monkeypatch.setattr(tool, '_listen', listening)
        calls = []
        monkeypatch.setattr(tool, 'cleanup', lambda: calls.append('cleanup'))
        tool.start_listening()
        assert calls == ['cleanup']
        assert 'terminated by user' in capsys.readouterr().out


# ── Who is still about ────────────────────────────────────────────

def _mc_packet(path, size, days_ago, n=0, route='FLOOD'):
    when = (datetime.now() - timedelta(days=days_ago, seconds=n)).isoformat()
    return {'timestamp': when, 'from_id': 'mc:feed00000000', 'to_id': 'broadcast', 'from_name': '', 'to_name': '',
            'port_name': 'TEXT_MESSAGE', 'payload': '', 'message': '', 'backend': 'meshcore', 'device_id': 'mc:dev',
            'raw_packet': {'path': path, 'path_hash_size': size, 'route_typename': route}}


class TestWhoIsStillAbout:
    """A node neither heard nor seen relaying for the station's period is left
    out of the names given to hops and of the graph."""

    TOR, MOOR, QUAY = 'aa11' + '0' * 60, 'bb22' + '0' * 60, 'cc33' + '0' * 60

    def _tool(self, tmp_path, extra='', before=None):
        config = write_config(tmp_path, AUTO_CONFIG.replace('port = 5999', 'port = 5999\n' + extra))
        if before:
            db = DatabaseHandler(db_file=str(tmp_path / 'etc' / 'data' / 'mesh.db'))
            before(db)
            db.close()
        t = MeshtasticTool(config_file=config, web_enabled=True)
        t._hotplug = HotplugScanner(list_ports=lambda: [], probe=lambda port: None)
        t.alerts._webhook_url = ''
        t._history.join(timeout=10)
        return t

    def test_the_period_is_thirty_days_unless_the_station_says(self, tmp_path):
        t = self._tool(tmp_path)
        try:
            assert t.settings.hide_nodes_after_days == 30 and t.path_solver.keep_days == 30
        finally:
            t.cleanup()

    def test_the_station_can_choose_another_or_none(self, tmp_path):
        t = self._tool(tmp_path, 'hide_nodes_after_days = 0')
        try:
            assert t.path_solver.keep_days == 0 and t.current_floor() == ''
            assert t.is_current_key(self.TOR)
        finally:
            t.cleanup()

    def test_stored_traffic_is_read_once_for_who_has_been_relaying(self, tmp_path):
        def stored(db):
            for key, name in ((self.TOR, 'Tor Relay'), (self.MOOR, 'Moor Top'), (self.QUAY, 'Quay Node')):
                db.upsert_node(key, 'meshcore', name=name, path_len=1,
                               timestamp=(datetime.now() - timedelta(days=200)).isoformat())
            db.log_packet(_mc_packet('aa1100bb2200', 3, days_ago=3))                # three bytes: seen at once
            db.log_packet(_mc_packet('cc33', 2, days_ago=3))                        # two bytes, one day: not yet
            db.log_packet(_mc_packet('aa1100cc3300', 3, days_ago=2, route='DIRECT'))  # still ahead of it: not seen
            db.log_packet(_mc_packet('cc33', 2, days_ago=120))                      # further back than is read
        t = self._tool(tmp_path, before=stored)
        try:
            assert t.path_solver.relays_read == 90
            assert sorted(t.path_solver.relayed()) == [self.TOR[:12], self.MOOR[:12]]
            assert t.is_current_key(self.TOR) and not t.is_current_key(self.QUAY)
            stored_rows = {row[0] for row in t.db_handler.load_relay_seen()}
            assert {self.TOR[:12], self.MOOR[:12], self.QUAY[:12], '@read'} <= stored_rows
            # A packet arriving now counts too: Quay Node has been seen on a second day.
            t._handle_backend_packet(UnifiedPacket(**{**_mc_packet('cc33', 2, days_ago=0), 'backend': BackendType.MESHCORE}))
            assert t.is_current_key(self.QUAY)
        finally:
            t.cleanup()
        again = self._tool(tmp_path)
        try:
            assert again.path_solver.relays_read == 90 and again.is_current_key(self.QUAY)
        finally:
            again.cleanup()

    def test_a_longer_period_reads_further_back(self, tmp_path):
        def stored(db):
            db.upsert_node(self.TOR, 'meshcore', name='Tor Relay', path_len=1,
                           timestamp=(datetime.now() - timedelta(days=300)).isoformat())
            db.log_packet(_mc_packet('aa1100', 3, days_ago=120))
        t = self._tool(tmp_path, before=stored)
        try:
            assert not t.is_current_key(self.TOR)
        finally:
            t.cleanup()
        t = self._tool(tmp_path, 'hide_nodes_after_days = 180')
        try:
            assert t.path_solver.relays_read == 180 and t.is_current_key(self.TOR)
        finally:
            t.cleanup()

    def test_the_graph_draws_who_is_still_about_and_the_links_seen_lately(self, tmp_path):
        t = self._tool(tmp_path)
        try:
            old = (datetime.now() - timedelta(days=200)).isoformat()
            for key, name in ((self.TOR, 'Tor Relay'), (self.MOOR, 'Moor Top'), (self.QUAY, 'Quay Node'),
                              ('aa99' + '0' * 60, 'Long Gone')):
                t.db_handler.upsert_node(key, 'meshcore', name=name, path_len=1)
            now = datetime.now().isoformat()
            t.db_handler.batch_upsert_adjacency(
                [('aa', 'bb', 'Tor Relay', now), ('bb', 'aa', 'Moor Top', now)] * 3
                + [('bb', 'cc', 'Moor Top', old), ('cc', 'bb', 'Quay Node', old)] * 3)
            _last_heard(t, 'aa99' + '0' * 60, days=200)
            graph = t.get_mesh_graph_data()
            assert sorted(n['name'] for n in graph['nodes']) == ['Moor Top', 'Tor Relay']
            assert len(graph['links']) == 1
        finally:
            t.cleanup()

