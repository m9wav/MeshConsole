"""
MeshConsole Backend Supervisor
------------------------------
Keeps every radio connected: health-checks each backend on its own schedule,
reconnects the ones that fail without disturbing the healthy ones, and (in
``auto`` mode) picks up radios that are plugged in later.

Author: M9WAV
License: MIT
"""

import logging
import threading
import time
from dataclasses import dataclass, field
from typing import Callable

from meshconsole.backend.base import MeshBackend

logger = logging.getLogger(__name__)


@dataclass
class _State:
    strikes: int = 0                 # consecutive failed health checks
    attempts: int = 0                # consecutive failed (re)connect attempts
    next_attempt: float = 0.0        # monotonic time before which we do not retry
    reconnecting: bool = False
    down: bool = False               # currently considered down (for edge logging)
    ever_up: bool = False
    last_error: str = ''
    thread: threading.Thread | None = field(default=None, repr=False)


class BackendSupervisor:
    """Per-backend health checking and reconnection.

    * ``check_interval`` seconds between sweeps (default 5 s).
    * A backend is reconnected only after ``health_strikes_required``
      consecutive failed checks (MeshCore: 6, i.e. 30 s) — a single blip
      never triggers a reconnect.
    * Reconnect attempts back off exponentially from the backend's
      ``min_reconnect_interval`` up to ``max_backoff`` (120 s), and to
      ``suspended_backoff`` (300 s) after ``suspend_after`` failures in a row.
    * Each reconnect runs on its own thread, so a radio whose TCP connect
      hangs cannot delay the health checks of the others.
    * State changes are logged once, not on every sweep.
    """

    def __init__(self, get_backends: Callable[[], list[MeshBackend]], *,
                 check_interval: float = 5.0, max_backoff: float = 120.0,
                 suspend_after: int = 10, suspended_backoff: float = 300.0,
                 on_state_change: Callable[[MeshBackend, bool], None] | None = None,
                 on_reconnected: Callable[[MeshBackend], None] | None = None,
                 on_tick: Callable[[], None] | None = None,
                 clock: Callable[[], float] = time.monotonic,
                 threaded_reconnect: bool = True):
        self._get_backends = get_backends
        self.check_interval = check_interval
        self.max_backoff = max_backoff
        self.suspend_after = suspend_after
        self.suspended_backoff = suspended_backoff
        self._on_state_change = on_state_change
        self._on_reconnected = on_reconnected
        self._on_tick = on_tick
        self._clock = clock
        self._threaded = threaded_reconnect
        self._states: dict[int, _State] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ── Lifecycle ─────────────────────────────────────────────────

    def start(self) -> None:
        """Run the supervisor on a daemon thread (idempotent)."""
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self.run, name="backend-supervisor", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        t = self._thread
        if t and t.is_alive() and t is not threading.current_thread():
            t.join(timeout)

    @property
    def running(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def run(self) -> None:
        """Blocking supervision loop; returns when ``stop()`` is called."""
        while not self._stop.wait(self.check_interval):
            try:
                self.tick()
            except Exception as e:      # the supervisor itself must never die
                logger.exception(f"Supervisor sweep failed: {e}")

    # ── State helpers ─────────────────────────────────────────────

    def _state(self, backend: MeshBackend) -> _State:
        with self._lock:
            st = self._states.get(id(backend))
            if st is None:
                st = self._states[id(backend)] = _State()
            return st

    def state_of(self, backend: MeshBackend) -> dict:
        """Snapshot of a backend's supervision state (for status displays)."""
        st = self._state(backend)
        return {
            'strikes': st.strikes,
            'attempts': st.attempts,
            'reconnecting': st.reconnecting,
            'down': st.down,
            'last_error': st.last_error,
            'retry_in': max(0.0, round(st.next_attempt - self._clock(), 1)) if st.down else 0.0,
        }

    def mark_connected(self, backend: MeshBackend) -> None:
        """Record a successful connect made outside the supervisor."""
        st = self._state(backend)
        st.strikes = st.attempts = 0
        st.down = False
        st.ever_up = True
        st.last_error = ''
        st.next_attempt = 0.0

    def mark_failed(self, backend: MeshBackend, error: str = '') -> None:
        """Record a failed connect made outside the supervisor (e.g. at boot).

        The backend is retried after its normal debounce + back-off, never
        immediately.
        """
        st = self._state(backend)
        st.attempts += 1
        st.last_error = error
        st.next_attempt = self._clock() + self._backoff(backend, st.attempts)
        if not st.down:
            st.down = True
            self._notify(backend, False)

    def _backoff(self, backend: MeshBackend, attempts: int) -> float:
        base = max(1.0, float(getattr(backend, 'min_reconnect_interval', 5.0)))
        if attempts >= self.suspend_after:
            return max(base, self.suspended_backoff)
        return max(base, min(self.max_backoff, base * (2 ** max(0, attempts - 1))))

    def _notify(self, backend: MeshBackend, up: bool) -> None:
        if self._on_state_change:
            try:
                self._on_state_change(backend, up)
            except Exception as e:
                logger.debug(f"state-change hook failed: {e}")

    # ── One sweep ─────────────────────────────────────────────────

    def tick(self) -> None:
        backends = list(self._get_backends())
        live_ids = {id(b) for b in backends}
        with self._lock:
            for stale in [k for k in self._states if k not in live_ids]:
                del self._states[stale]

        for backend in backends:
            st = self._state(backend)
            if st.reconnecting:
                continue
            try:
                healthy = bool(backend.health_check())
            except Exception as e:
                logger.debug(f"health_check raised for {backend.device_id}: {e}")
                healthy = False

            if healthy:
                if st.down:
                    logger.info(f"Backend {backend.device_id} is back up")
                    st.down = False
                    self._notify(backend, True)
                st.strikes = st.attempts = 0
                st.next_attempt = 0.0
                st.ever_up = True
                st.last_error = ''
                continue

            st.strikes += 1
            required = max(1, int(getattr(backend, 'health_strikes_required', 2)))
            if st.strikes < required:
                continue
            if not st.down:
                st.down = True
                logger.warning(
                    f"Backend {backend.device_id} failed {st.strikes} health check(s); "
                    f"will reconnect")
                self._notify(backend, False)
            if self._clock() < st.next_attempt:
                continue
            self._begin_reconnect(backend, st)

        if self._on_tick:
            try:
                self._on_tick()
            except Exception as e:
                logger.debug(f"tick hook failed: {e}")

    def _begin_reconnect(self, backend: MeshBackend, st: _State) -> None:
        st.reconnecting = True
        if st.attempts == self.suspend_after:
            logger.warning(
                f"Backend {backend.device_id} still down after {st.attempts} attempts; "
                f"retrying every {int(self.suspended_backoff)}s")
        if self._threaded:
            t = threading.Thread(target=self._reconnect, args=(backend, st),
                                 name=f"reconnect-{backend.device_id}", daemon=True)
            st.thread = t
            t.start()
        else:
            self._reconnect(backend, st)

    def _reconnect(self, backend: MeshBackend, st: _State) -> None:
        try:
            logger.info(f"Reconnecting {backend.device_id} (attempt {st.attempts + 1})...")
            if st.ever_up or backend.is_connected:
                backend.reconnect()
            else:
                # Never connected: make sure nothing half-open is left, then connect.
                try:
                    backend.disconnect()
                except Exception:
                    pass
                backend.connect()
        except BaseException as e:      # incl. SystemExit from radio libraries
            st.attempts += 1
            st.last_error = str(e) or e.__class__.__name__
            delay = self._backoff(backend, st.attempts)
            st.next_attempt = self._clock() + delay
            logger.warning(
                f"Reconnect of {backend.device_id} failed: {st.last_error} "
                f"(next attempt in {int(delay)}s)")
        else:
            logger.info(f"Reconnected {backend.device_id}")
            st.strikes = st.attempts = 0
            st.next_attempt = 0.0
            st.last_error = ''
            st.ever_up = True
            if st.down:
                st.down = False
                self._notify(backend, True)
            if self._on_reconnected:
                try:
                    self._on_reconnected(backend)
                except Exception as e:
                    logger.debug(f"reconnected hook failed: {e}")
        finally:
            st.reconnecting = False
            st.thread = None
