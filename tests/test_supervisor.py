"""Tests for BackendSupervisor: debounce, back-off, boot failures, hooks."""

from meshconsole.backend.base import MeshBackend
from meshconsole.models import BackendType
from meshconsole.supervisor import BackendSupervisor


class FakeBackend(MeshBackend):
    def __init__(self, device_id="fake:1", kind=BackendType.MESHTASTIC,
                 strikes=2, min_interval=5.0):
        super().__init__()
        self._device_id = device_id
        self._kind = kind
        self.health_strikes_required = strikes
        self.min_reconnect_interval = min_interval
        self.up = False
        self.fail_connect = False
        self.connects = 0
        self.reconnects = 0
        self.disconnects = 0
        self.sent = []
        self.traceroutes = []
        self._packet_cb = None

    backend_type = property(lambda self: self._kind)
    is_connected = property(lambda self: self.up)
    local_node_id = property(lambda self: "!0000fake")

    def connect(self):
        self.connects += 1
        if self.fail_connect:
            raise ConnectionError("radio not there")
        self.up = True

    def disconnect(self):
        self.disconnects += 1
        self.up = False

    def reconnect(self):
        self.reconnects += 1
        if self.fail_connect:
            raise ConnectionError("still not there")
        self.up = True

    def get_nodes(self):
        return {}

    def resolve_node_name(self, node_id):
        return node_id

    def send_message(self, destination, message):
        self.sent.append((destination, message))

    def send_traceroute(self, destination, hop_limit=10):
        self.traceroutes.append((destination, hop_limit))

    def on_packet_received(self, callback):
        self._packet_cb = callback

    def on_connection_established(self, callback):
        pass

    def on_connection_lost(self, callback):
        pass


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def make(backends, **kw):
    clock = Clock()
    events = []
    sup = BackendSupervisor(lambda: backends, clock=clock, threaded_reconnect=False,
                            on_state_change=lambda b, up: events.append((b.device_id, up)), **kw)
    return sup, clock, events


def test_healthy_backend_is_left_alone():
    b = FakeBackend()
    b.up = True
    sup, clock, events = make([b])
    for _ in range(10):
        sup.tick()
    assert (b.connects, b.reconnects, events) == (0, 0, [])


def test_single_blip_does_not_reconnect():
    b = FakeBackend(strikes=3)
    b.up = True
    sup, clock, events = make([b])
    sup.mark_connected(b)
    b.up = False
    sup.tick()
    sup.tick()
    assert b.reconnects == 0
    b.up = True                       # recovered on its own
    sup.tick()
    b.up = False
    sup.tick()
    sup.tick()
    assert b.reconnects == 0          # strike counter was reset
    assert events == []


def test_reconnect_after_required_strikes():
    b = FakeBackend(strikes=2)
    b.up = True
    sup, clock, events = make([b])
    sup.mark_connected(b)
    b.up = False
    sup.tick()
    assert b.reconnects == 0
    sup.tick()
    assert b.reconnects == 1 and b.up
    assert events == [("fake:1", False), ("fake:1", True)]


def test_meshcore_style_debounce_needs_six_strikes():
    b = FakeBackend(kind=BackendType.MESHCORE, strikes=6, min_interval=30.0)
    b.up = True
    sup, clock, events = make([b])
    sup.mark_connected(b)
    b.up = False
    for _ in range(5):
        sup.tick()
    assert b.reconnects == 0
    sup.tick()
    assert b.reconnects == 1


def test_failed_reconnects_back_off_exponentially():
    b = FakeBackend(strikes=1, min_interval=30.0)
    b.up = True
    sup, clock, events = make([b])
    sup.mark_connected(b)
    b.up = False
    b.fail_connect = True

    sup.tick()
    assert b.reconnects == 1
    # Sweeps inside the back-off window must not touch the radio.
    for _ in range(5):
        clock.now += 5
        sup.tick()
    assert b.reconnects == 1
    clock.now += 10                    # 35 s after first failure (>30)
    sup.tick()
    assert b.reconnects == 2
    clock.now += 45                    # second back-off is 60 s
    sup.tick()
    assert b.reconnects == 2
    clock.now += 20
    sup.tick()
    assert b.reconnects == 3
    # Only one "down" notification for the whole outage.
    assert events == [("fake:1", False)]
    assert sup.state_of(b)['last_error'] == "still not there"


def test_backoff_is_capped_and_then_suspended():
    b = FakeBackend(min_interval=5.0)
    sup, _, _ = make([b], max_backoff=120.0, suspend_after=10, suspended_backoff=300.0)
    assert sup._backoff(b, 1) == 5.0
    assert sup._backoff(b, 2) == 10.0
    assert sup._backoff(b, 8) == 120.0
    assert sup._backoff(b, 10) == 300.0


def test_boot_failure_is_retried_with_connect_not_reconnect():
    b = FakeBackend(strikes=2, min_interval=5.0)
    sup, clock, events = make([b])
    sup.mark_failed(b, "boot failed")           # as the orchestrator does at start-up
    assert events == [("fake:1", False)]
    sup.tick()
    sup.tick()                                  # strikes reached, but still backing off
    assert b.connects == 0
    clock.now += 6
    sup.tick()
    assert b.connects == 1 and b.reconnects == 0 and b.up
    assert events == [("fake:1", False), ("fake:1", True)]


def test_one_broken_backend_does_not_affect_another():
    good, bad = FakeBackend("good"), FakeBackend("bad", strikes=1)
    good.up = True
    bad.fail_connect = True
    sup, clock, events = make([good, bad])
    for _ in range(4):
        clock.now += 200
        sup.tick()
    assert good.reconnects == 0 and good.connects == 0
    assert bad.connects >= 2


def test_health_check_exception_counts_as_unhealthy():
    b = FakeBackend(strikes=1)
    b.up = True
    b.health_check = lambda: (_ for _ in ()).throw(RuntimeError("boom"))
    sup, clock, events = make([b])
    sup.mark_connected(b)
    sup.tick()
    assert b.reconnects == 1


def test_tick_hook_and_stale_state_cleanup():
    backends = [FakeBackend("a"), FakeBackend("b")]
    ticks = []
    sup = BackendSupervisor(lambda: backends, threaded_reconnect=False,
                            on_tick=lambda: ticks.append(1))
    sup.tick()
    assert len(sup._states) == 2
    backends.pop()
    sup.tick()
    assert len(sup._states) == 1 and len(ticks) == 2


def test_start_and_stop_thread():
    b = FakeBackend()
    b.up = True
    sup = BackendSupervisor(lambda: [b], check_interval=0.01)
    sup.start()
    assert sup.running
    sup.stop()
    assert not sup.running


# ── Flapping links ────────────────────────────────────────────────

def _run_flapping(backend, sup, clock, seconds, up_for):
    """Drive a backend whose link drops `up_for` seconds after every reconnect.

    Returns the monotonic times at which reconnects happened.
    """
    times = []
    seen = backend.reconnects
    dropped_at = None
    end = clock.now + seconds
    while clock.now < end:
        clock.now += sup.check_interval
        if backend.up and dropped_at is not None and clock.now >= dropped_at:
            backend.up = False
            dropped_at = None
        sup.tick()
        if backend.reconnects != seen:
            seen = backend.reconnects
            times.append(clock.now)
            dropped_at = clock.now + up_for
    return times


def test_flapping_meshcore_is_not_reconnected_more_than_every_two_minutes():
    b = FakeBackend("meshcore:flappy", kind=BackendType.MESHCORE, strikes=6, min_interval=30.0)
    b.min_stable_interval = 120.0
    sup, clock, _ = make([b])
    b.up = True
    sup.mark_connected(b)
    b.up = False                       # first drop after a clean boot connect

    times = _run_flapping(b, sup, clock, seconds=3600, up_for=3)

    gaps = [b_ - a for a, b_ in zip(times, times[1:])]
    assert times, "the radio must still be retried"
    assert min(gaps) >= 120.0
    assert len(times) <= 30            # was 120 reconnects/hour before the floor
    # persistent flapping escalates to the suspended back-off
    assert max(gaps) >= sup.suspended_backoff


def test_flap_escalation_resets_after_a_stable_spell():
    b = FakeBackend(strikes=1, min_interval=5.0)
    sup, clock, _ = make([b])
    b.up = True
    sup.mark_connected(b)
    b.up = False
    _run_flapping(b, sup, clock, seconds=120, up_for=1)
    assert sup.state_of(b)['attempts'] >= 2

    # now it stays up: after stable_after seconds the slate is clean
    b.up = True
    for _ in range(int(sup.stable_after / sup.check_interval) + 2):
        clock.now += sup.check_interval
        sup.tick()
    st = sup.state_of(b)
    assert st['attempts'] == 0 and not st['down']

    # and a later, isolated drop is reconnected promptly again
    before = b.reconnects
    b.up = False
    clock.now += sup.check_interval
    sup.tick()
    assert b.reconnects == before + 1


def test_first_drop_after_boot_connect_reconnects_without_extra_delay():
    b = FakeBackend(strikes=1, min_interval=5.0)
    sup, clock, _ = make([b])
    b.up = True
    sup.mark_connected(b)
    b.up = False
    clock.now += sup.check_interval
    sup.tick()
    assert b.reconnects == 1
