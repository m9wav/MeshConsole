"""
MeshConsole Alerts
------------------
Rule-based notifications delivered to a webhook (generic JSON, Discord or
Slack) and kept in a small in-memory history for the web UI.

Configured by the ``[Alerts]`` section::

    [Alerts]
    enabled = true
    webhook_url = https://discord.com/api/webhooks/...
    # Alert when a watched node has been silent this long (0 = off)
    node_offline_minutes = 60
    watch_nodes = !a1b2c3d4, mc:0123456789ab
    # Alert when a node reports a battery level below this percentage (0 = off)
    battery_below = 20
    # Alert when one of our own radios disconnects / reconnects
    device_disconnect = true
    # Alert when a channel message contains one of these words
    keywords = mayday, emergency
    # Minimum minutes between two alerts of the same kind for the same node
    cooldown_minutes = 30

Nothing in this module may raise into the packet path, and webhook delivery
never blocks it: events are handed to a single background sender thread with
a bounded queue, a short timeout and no retries.

Author: M9WAV
License: MIT
"""

import logging
import queue
import threading
import time
from collections import deque
from datetime import datetime, timezone
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

MAX_EVENTS = 200
_TEXT_PORTS = ('TEXT_MESSAGE', 'TEXT_MESSAGE_APP')
_SEVERITY_COLOURS = {'info': 0x2E8B57, 'warning': 0xE0A030, 'critical': 0xD0342C}


def webhook_kind(url: str) -> str:
    """Classify a webhook URL as 'discord', 'slack' or 'generic'."""
    try:
        host = (urlparse(url).hostname or '').lower()
    except ValueError:
        return 'generic'
    if host in ('discord.com', 'discordapp.com', 'ptb.discord.com', 'canary.discord.com') \
            or host.endswith('.discord.com'):
        return 'discord'
    if host == 'hooks.slack.com' or host.endswith('.slack.com'):
        return 'slack'
    return 'generic'


def valid_webhook_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
    except ValueError:
        return False
    return parsed.scheme in ('http', 'https') and bool(parsed.hostname)


def format_webhook_payload(event: dict, kind: str) -> dict:
    """Build the JSON body for one alert event."""
    title = str(event.get('title', ''))[:240]
    detail = str(event.get('detail', ''))[:1500]
    if kind == 'discord':
        return {
            'username': 'MeshConsole',
            # Radio-supplied text must not be able to ping @everyone.
            'allowed_mentions': {'parse': []},
            'embeds': [{
                'title': title,
                'description': detail,
                'color': _SEVERITY_COLOURS.get(event.get('severity'), 0x5865F2),
                'timestamp': event.get('ts_utc') or None,
                'footer': {'text': f"MeshConsole · {event.get('kind', '')}"},
            }],
        }
    if kind == 'slack':
        text = f"*{title}*" + (f"\n{detail}" if detail else '')
        return {'text': text}
    return {
        'source': 'meshconsole',
        'ts': event.get('ts'),
        'kind': event.get('kind'),
        'severity': event.get('severity'),
        'title': title,
        'detail': detail,
        'node_id': event.get('node_id'),
    }


def _post_json(url: str, payload: dict, timeout: float = 8.0) -> None:
    import requests
    resp = requests.post(url, json=payload, timeout=timeout,
                         headers={'User-Agent': 'MeshConsole-Alerts'},
                         allow_redirects=False)
    if resp.status_code >= 400:
        raise RuntimeError(f"webhook answered HTTP {resp.status_code}")


class AlertManager:
    """Evaluates alert rules and delivers/records the resulting events."""

    def __init__(self, settings: dict | None = None, sender=None,
                 clock=time.time, resolve_name=None, ticker=None):
        s = dict(settings or {})
        self.enabled = bool(s.get('enabled', False))
        url = (s.get('webhook_url') or '').strip()
        if url and not valid_webhook_url(url):
            logger.warning("[Alerts] webhook_url must be an http(s) URL; webhook disabled")
            url = ''
        self._webhook_url = url
        self._webhook_kind = webhook_kind(url) if url else ''
        self.node_offline_seconds = max(0.0, float(s.get('node_offline_minutes') or 0)) * 60
        self.watch_nodes = [n.strip() for n in (s.get('watch_nodes') or []) if n and n.strip()]
        self.battery_below = max(0.0, float(s.get('battery_below') or 0))
        self.device_disconnect = bool(s.get('device_disconnect', True))
        self.keywords = [k.strip().lower() for k in (s.get('keywords') or []) if k and k.strip()]
        self.cooldown_seconds = max(0.0, float(s.get('cooldown_minutes', 30) or 0)) * 60

        self._sender = sender or _post_json
        self._clock = clock
        # Silences and cooldowns are measured on a monotonic ticker, not the wall
        # clock: a Pi with no RTC boots on a stale time and NTP then steps it, and
        # measuring a silence across that jump would fire a burst of false
        # "node offline" alerts.  Event timestamps still use the wall clock.
        # A test that injects its own clock gets that as the ticker too, so it
        # stays in full control.
        self._ticker = ticker or (time.monotonic if clock is time.time else clock)
        self._resolve_name = resolve_name or (lambda node_id: node_id)
        self._lock = threading.Lock()
        self._events: deque = deque(maxlen=MAX_EVENTS)
        self._last_fired: dict[tuple, float] = {}
        self._last_heard: dict[str, float] = {}
        self._offline: set[str] = set()
        self._started = self._ticker()
        self._queue: queue.Queue = queue.Queue(maxsize=100)
        self._worker: threading.Thread | None = None
        self.delivery_failures = 0

    # ── Introspection ─────────────────────────────────────────────

    def get_config(self) -> dict:
        """Rule summary for the UI.  Never includes the webhook URL."""
        return {
            'enabled': self.enabled,
            'webhook_configured': bool(self._webhook_url),
            'webhook_type': self._webhook_kind or None,
            'node_offline_minutes': self.node_offline_seconds / 60,
            'watch_nodes': list(self.watch_nodes),
            'battery_below': self.battery_below,
            'device_disconnect': self.device_disconnect,
            'keywords': list(self.keywords),
            'cooldown_minutes': self.cooldown_seconds / 60,
        }

    def get_events(self, limit: int = MAX_EVENTS) -> list[dict]:
        """Most recent events first."""
        with self._lock:
            events = list(self._events)
        events.reverse()
        return [dict(e) for e in events[:max(0, limit)]]

    # ── Rule inputs ───────────────────────────────────────────────

    def on_packet(self, packet: dict) -> None:
        """Feed one received packet (dict form) through the rules."""
        if not self.enabled:
            return
        try:
            self._on_packet(packet)
        except Exception as e:
            logger.debug(f"alert rule error: {e}")

    def _on_packet(self, packet: dict) -> None:
        from_id = packet.get('from_id') or ''
        now = self._ticker()           # a "heard at" mark, measured against later ticks

        if from_id in self.watch_nodes:
            self._last_heard[from_id] = now
            if from_id in self._offline:
                self._offline.discard(from_id)
                self._fire('node_online', 'info', from_id,
                           f"{self._name(packet, from_id)} is back on the mesh",
                           f"Node {from_id} was heard again.", bypass_cooldown=True)

        if self.battery_below > 0:
            level = packet.get('battery_level')
            # Meshtastic reports 101 for "externally powered".
            if isinstance(level, (int, float)) and 0 < level <= 100 and level < self.battery_below:
                self._fire('battery_low', 'warning', from_id,
                           f"Low battery: {self._name(packet, from_id)} at {level:.0f}%",
                           f"Node {from_id} reported {level:.0f}% "
                           f"(threshold {self.battery_below:.0f}%).")

        if self.keywords and packet.get('port_name') in _TEXT_PORTS:
            to_id = packet.get('to_id') or ''
            text = packet.get('message') or ''
            if text and isinstance(to_id, str) and to_id.startswith('channel:'):
                lowered = text.lower()
                hit = next((k for k in self.keywords if k in lowered), None)
                if hit:
                    channel = to_id.split(':', 1)[1]
                    self._fire('keyword', 'warning', from_id,
                               f"Keyword “{hit}” on {channel}",
                               f"{self._name(packet, from_id)}: {text[:400]}",
                               cooldown_key=('keyword', hit, to_id))

    def on_backend_state(self, device_id: str, connected: bool, name: str = '') -> None:
        """One of our own radios went down or came back."""
        if not (self.enabled and self.device_disconnect):
            return
        try:
            label = name or device_id
            if connected:
                self._fire('device_up', 'info', device_id, f"Radio reconnected: {label}",
                           f"Local device {device_id} is connected again.",
                           bypass_cooldown=True)
            else:
                self._fire('device_down', 'critical', device_id, f"Radio disconnected: {label}",
                           f"Local device {device_id} stopped responding; reconnecting.")
        except Exception as e:
            logger.debug(f"alert rule error: {e}")

    def tick(self) -> None:
        """Periodic check for watched nodes that have gone quiet."""
        if not (self.enabled and self.node_offline_seconds > 0 and self.watch_nodes):
            return
        try:
            now = self._ticker()
            for node_id in self.watch_nodes:
                if node_id in self._offline:
                    continue
                # A node never heard since start-up is measured from start-up,
                # so a restart does not instantly report everything offline.
                last = self._last_heard.get(node_id, self._started)
                silent = now - last
                if silent >= self.node_offline_seconds:
                    self._offline.add(node_id)
                    name = self._resolve_name(node_id) or node_id
                    self._fire('node_offline', 'warning', node_id,
                               f"Node offline: {name}",
                               f"Nothing heard from {node_id} for {int(silent // 60)} minutes.",
                               bypass_cooldown=True)
        except Exception as e:
            logger.debug(f"alert tick error: {e}")

    # ── Event plumbing ────────────────────────────────────────────

    @staticmethod
    def _name(packet: dict, node_id: str) -> str:
        name = packet.get('from_name') or ''
        return name if name and name != node_id else (node_id or 'Unknown node')

    def _fire(self, kind: str, severity: str, node_id: str, title: str, detail: str,
              cooldown_key: tuple | None = None, bypass_cooldown: bool = False) -> bool:
        mono = self._ticker()           # for the cooldown window (a duration)
        wall = self._clock()            # for the event's shown timestamp
        key = cooldown_key or (kind, node_id)
        with self._lock:
            if not bypass_cooldown:
                last = self._last_fired.get(key)
                if last is not None and mono - last < self.cooldown_seconds:
                    return False
            self._last_fired[key] = mono
            if len(self._last_fired) > 2000:
                cutoff = mono - max(self.cooldown_seconds, 3600)
                self._last_fired = {k: t for k, t in self._last_fired.items() if t >= cutoff}
            event = {
                'ts': datetime.fromtimestamp(wall).isoformat(timespec='seconds'),
                'ts_utc': datetime.fromtimestamp(wall, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
                'kind': kind,
                'severity': severity,
                'title': title,
                'detail': detail,
                'node_id': node_id or None,
            }
            self._events.append(event)
        logger.info(f"ALERT [{severity}] {title}")
        if self._webhook_url:
            self._enqueue(event)
        return True

    def _enqueue(self, event: dict) -> None:
        try:
            self._queue.put_nowait(event)
        except queue.Full:
            self.delivery_failures += 1
            return
        if self._worker is None or not self._worker.is_alive():
            self._worker = threading.Thread(target=self._deliver_loop,
                                            name="alert-webhook", daemon=True)
            self._worker.start()

    def _deliver_loop(self) -> None:
        while True:
            event = self._queue.get()
            try:
                self._sender(self._webhook_url,
                             format_webhook_payload(event, self._webhook_kind))
            except Exception as e:
                # One attempt only: an unreachable webhook must not turn into
                # a retry storm.  The event stays in the in-memory history.
                self.delivery_failures += 1
                logger.warning(f"Alert webhook delivery failed: {e}")
            finally:
                self._queue.task_done()

    def flush(self, timeout: float = 5.0) -> None:
        """Wait (briefly) for queued webhook deliveries — used in tests/shutdown."""
        deadline = time.time() + timeout
        while self._queue.unfinished_tasks and time.time() < deadline:
            time.sleep(0.01)
