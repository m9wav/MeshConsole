"""
MeshConsole Feeder (the sending side)
-------------------------------------
``meshconsole feeder`` runs on a computer that has a MeshCore radio and posts
every frame the radio hears to a MeshConsole station somewhere else, which
shows the radio as one of its own (see meshconsole.backend.feeder for the
receiving side).

It only listens.  The radio is asked who it is and nothing more: its clock,
contacts, channels and waiting messages are left as they are, and nothing is
sent through it.

Frames come from one of:

* a MeshCore companion radio on USB, TCP or Bluetooth;
* lines of JSON on standard input, one frame a line (``{"hex": ..., "snr":
  ..., "rssi": ...}``), for a receiver that is not a companion radio.

A frame waits here at most two minutes.  If the station cannot be reached for
longer than that, what was heard in the meantime is dropped: a packet filed
minutes late would be out of place everywhere it is shown.

Author: M9WAV
License: MIT
"""

from __future__ import annotations

import ipaddress
import json
import logging
import math
import os
import secrets
import stat
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from typing import Callable, Optional

from meshconsole.backend.feeder import (
    MAX_AGE_SECONDS, MAX_FRAME_BYTES, MAX_FRAMES_PER_POST, MIN_FRAME_BYTES, key_problem,
)

logger = logging.getLogger(__name__)

ENV_KEY = 'MESHCONSOLE_FEEDER_KEY'
#: A frame older than this is not worth posting: it would be refused.
SPOOL_SECONDS = MAX_AGE_SECONDS - 10.0
#: Frames held while the station cannot be reached; the oldest go first.
SPOOL_FRAMES = 2000
#: With nothing heard, say so this often: it is how the station knows the
#: feeder is still there.
HEARTBEAT_SECONDS = 60.0
# A program read with --stdin that has written nothing yet is taken to be
# there once its output has stayed open this long.
SOURCE_SETTLE_SECONDS = 20.0
#: A radio on a serial port is never reconnected faster than this: rapid
#: reconnects have corrupted the storage of some boards.
RECONNECT_SECONDS = 30.0

_HEX = frozenset('0123456789abcdefABCDEF')


class FeederError(Exception):
    """The feeder cannot start as asked."""


# ── Where to post, and with what key ──────────────────────────────

def post_address(url: str, allow_http: bool = False) -> str:
    """The address frames are posted to, from the station's address.

    Plain ``http`` would send the key in the clear, so it is taken only for
    this computer itself or when asked for outright.
    """
    parts = urllib.parse.urlsplit(url.strip())
    if parts.scheme not in ('http', 'https') or not parts.hostname:
        raise FeederError(f"not a web address: {url!r} (expected https://station.example)")
    if parts.scheme == 'http' and not allow_http and not _is_loopback(parts.hostname):
        raise FeederError(
            "refusing to send the key over plain http; use https, or --allow-http "
            "if the station is on your own network")
    path = parts.path.rstrip('/')
    if not path.endswith('/api/feeder'):
        path += '/api/feeder'
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, path, '', ''))


def _is_loopback(host: str) -> bool:
    if host == 'localhost':
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def read_key(key_file: Optional[str] = None, env=os.environ) -> str:
    """The feeder's key: from ``key_file``, else from the environment."""
    if key_file:
        try:
            mode = os.stat(key_file).st_mode
            with open(key_file, encoding='utf-8') as f:
                key = f.read().strip()
        except OSError as e:
            raise FeederError(f"cannot read the key file: {e}") from None
        if mode & (stat.S_IRGRP | stat.S_IROTH):
            logger.warning(f"{key_file} can be read by other users of this computer (chmod 600 it)")
    else:
        key = (env.get(ENV_KEY) or '').strip()
        if not key:
            raise FeederError(f"no key: give --key-file, or set {ENV_KEY}")
    problem = key_problem(key)
    if problem:
        raise FeederError(f"that is not a key: {problem}")
    return key


# ── Posting ───────────────────────────────────────────────────────

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """A post is never sent on to wherever the station's address points: the
    key would go with it, to another host or over plain http."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_opener = urllib.request.build_opener(_NoRedirect)

#: The longest a station can ask this feeder to wait.
MAX_RETRY_AFTER = 300.0


def http_post(address: str, key: str, body: bytes, timeout: float = 15.0) -> tuple[int, dict, float]:
    """POST ``body``; returns ``(status, answer, retry_after)``.  Raises
    ``OSError`` when the station cannot be reached at all.  A redirect is not
    followed: it comes back as its own status, with where it points as
    ``answer['location']``."""
    from meshconsole import __version__
    req = urllib.request.Request(address, data=body, method='POST', headers={
        'Authorization': f'Bearer {key}',
        'Content-Type': 'application/json',
        'User-Agent': f'meshconsole-feeder/{__version__}',
        # Every POST to a station carries this (see meshconsole.web).
        'X-Requested-With': 'MeshConsole',
    })
    try:
        with _opener.open(req, timeout=timeout) as resp:
            status, raw, headers = resp.status, resp.read(65536), resp.headers
    except urllib.error.HTTPError as e:
        status, raw, headers = e.code, e.read(65536), e.headers
    try:
        answer = json.loads(raw.decode('utf-8', 'replace'))
    except (ValueError, RecursionError):
        answer = {}
    if not isinstance(answer, dict):
        answer = {}
    if 300 <= status < 400:
        answer = {'location': str(headers.get('Location') or '')[:200]}
    try:
        retry = float(headers.get('Retry-After') or 0)
    except (TypeError, ValueError):
        retry = 0.0
    if not math.isfinite(retry) or retry < 0:
        retry = 0.0
    return status, answer, min(retry, MAX_RETRY_AFTER)


class Uploader:
    """Holds the frames heard and posts them, a batch at a time.

    ``add`` may be called from any thread.  ``step`` does one round and says
    how long to wait before the next; ``run`` keeps doing rounds.
    """

    def __init__(self, address: str, key: str, *, post: Callable = http_post,
                 clock: Callable[[], float] = time.monotonic,
                 spool_seconds: float = SPOOL_SECONDS, spool_frames: int = SPOOL_FRAMES,
                 heartbeat: float = HEARTBEAT_SECONDS):
        self.address = address
        self._key = key
        self._post = post
        self._clock = clock
        self._spool_seconds = spool_seconds
        self._spool_frames = spool_frames
        self._heartbeat = heartbeat
        self._lock = threading.Lock()
        self._frames: deque = deque()           # (heard, raw hex, snr, rssi)
        # The frames last posted and the name they went under, until the
        # station has answered for them.  A post whose answer never came may
        # have been filed all the same: it goes again under the same name,
        # with nothing added, so that the station can tell.
        self._batch: list = []
        self._batch_name = ''
        self._last_ok: float | None = None
        self._source_up = True
        self._failures = 0
        self._said = ''                         # the last trouble reported, so it is said once
        self.heard = 0
        self.posted = 0
        self.refused = 0
        self.dropped = 0

    def add(self, raw_hex, snr=None, rssi=None, age: float = 0.0) -> bool:
        """Take one frame as heard ``age`` seconds ago.  False when it is not
        a frame (and so not kept)."""
        if (not isinstance(raw_hex, str) or len(raw_hex) % 2
                or not MIN_FRAME_BYTES <= len(raw_hex) // 2 <= MAX_FRAME_BYTES
                or any(c not in _HEX for c in raw_hex)):
            return False
        heard = self._clock() - max(0.0, float(age or 0.0))
        with self._lock:
            self.heard += 1
            self._frames.append((heard, raw_hex.lower(), _measure(snr, -32.0, 31.75),
                                 _measure(rssi, -128, 0)))
            while len(self._frames) > self._spool_frames:
                self._frames.popleft()
                self.dropped += 1
        return True

    def waiting(self) -> int:
        with self._lock:
            return len(self._frames)

    def _expire(self, now: float) -> None:
        with self._lock:
            while self._frames and now - self._frames[0][0] > self._spool_seconds:
                self._frames.popleft()
                self.dropped += 1

    def source(self, up: bool) -> None:
        """Say whether the radio, or the program, this feeder listens to is
        there.  While it is not, no heartbeat is posted (frames still
        waiting are): a feeder with nothing to listen to must not tell the
        station that all is well."""
        self._source_up = bool(up)

    def step(self) -> float:
        """Post what is waiting (or a heartbeat when one is due).  Returns the
        seconds to wait before the next round."""
        now = self._clock()
        self._expire(now)
        with self._lock:
            # What is left of the batch still unanswered (frames are dropped
            # from the front only, for age or for room), else a new one.
            head = list(self._frames)[:MAX_FRAMES_PER_POST]
            still = {id(item) for item in head}
            self._batch = [item for item in self._batch if id(item) in still]
            if not self._batch and head:
                self._batch, self._batch_name = head, secrets.token_hex(8)
            batch = list(self._batch)
        due = self._source_up and (self._last_ok is None or now - self._last_ok >= self._heartbeat)
        if not batch and not due:
            return 1.0
        frames = []
        for heard, raw, snr, rssi in batch:
            frame = {'raw': raw, 'age': round(max(0.0, now - heard), 2)}
            if snr is not None:
                frame['snr'] = snr
            if rssi is not None:
                frame['rssi'] = rssi
            frames.append(frame)
        post = {'batch': self._batch_name, 'frames': frames} if frames else {'frames': frames}
        body = json.dumps(post, separators=(',', ':')).encode('utf-8')
        try:
            status, answer, retry = self._post(self.address, self._key, body)
        except OSError as e:
            return self._trouble(f"the station cannot be reached: {e}")
        if status == 200 and answer.get('success') is not True:
            # Something answered, but not a station: nothing was delivered.
            return self._trouble("the address answers, but not as a station does (check --url)", wait=60.0)
        if 300 <= status < 400:
            where = answer.get('location') or 'somewhere else'
            return self._trouble(f"the address sends callers on to {where}: give --url the address "
                                 f"the station is really at", wait=60.0)
        if status == 200:
            more = self._done_with(batch)
            self.posted += int(answer.get('accepted') or 0)
            self.refused += int(answer.get('refused') or 0)
            if self._said:
                logger.info("Posting to the station again")
            self._last_ok, self._failures, self._said = self._clock(), 0, ''
            return 0.2 if more else 1.0
        if status == 429:
            return self._trouble(answer.get('error') or "the station says this feeder is posting too fast",
                                 wait=max(retry, 5.0))
        if status == 503 and retry:
            return self._trouble("the station is starting", wait=max(retry, 2.0))
        if status == 401:
            return self._trouble("the station does not know this key", wait=60.0)
        if status == 404:
            return self._trouble("the station takes no feeders (they are off there, or none is set up)",
                                 wait=60.0)
        if status in (400, 413):
            # Posting the same batch again would get the same answer.
            before = self.waiting()
            self._done_with(batch)
            self.dropped += before - self.waiting()
            return self._trouble(f"the station refused a post ({answer.get('error') or status})", wait=5.0)
        return self._trouble(f"the station answered {status}")

    def _done_with(self, batch) -> bool:
        """Take ``batch`` off the front of what is waiting (less any of it
        that was dropped meanwhile to make room).  True when more is waiting."""
        with self._lock:
            for item in batch:
                if self._frames and self._frames[0] is item:
                    self._frames.popleft()
            self._batch = []
            return bool(self._frames)

    def _trouble(self, what: str, wait: float | None = None) -> float:
        self._failures += 1
        if what != self._said:
            logger.warning(f"Feeder: {what}")
            self._said = what
        if wait is not None:
            return wait
        return min(60.0, 2.0 * (2 ** min(self._failures - 1, 5)))

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                wait = self.step()
            except Exception as e:      # the poster must outlive anything it meets
                logger.exception(f"Feeder round failed: {e}")
                wait = 5.0
            stop.wait(wait)


def _measure(value, low, high):
    """``value`` as a number within ``low``..``high``, else None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value != value:
        return None
    return min(high, max(low, value))


# ── Sources ───────────────────────────────────────────────────────

def frame_from_line(line: str, now: float | None = None) -> Optional[tuple[str, object, object, float]]:
    """``(raw hex, snr, rssi, age)`` from one line of JSON, or None when the
    line is not a heard frame.

    Taken: ``hex`` (or ``raw``), and optionally ``snr``, ``rssi`` and ``t``
    (when it was heard, in Unix seconds).  A line that says it is some other
    event (``"ev"`` other than ``"rx"``), or that its own receiver would not
    pass the frame on (``"rpt": false``), is left out.
    """
    line = line.strip()
    if not line.startswith('{'):
        return None
    try:
        obj = json.loads(line)
    except ValueError:
        return None
    if not isinstance(obj, dict) or obj.get('ev', 'rx') != 'rx' or obj.get('rpt') is False:
        return None
    raw = obj.get('hex') or obj.get('raw')
    if not isinstance(raw, str):
        return None
    age = 0.0
    heard = obj.get('t')
    if isinstance(heard, (int, float)) and not isinstance(heard, bool):
        age = max(0.0, (time.time() if now is None else now) - heard)
    return raw, obj.get('snr'), obj.get('rssi'), age


def read_lines(uploader: Uploader, stream, stop: threading.Event,
               settle: float = SOURCE_SETTLE_SECONDS) -> None:
    """Feed ``uploader`` from lines of JSON until the stream ends.

    The program writing the lines is taken to be there from its first line,
    or once the stream has stayed open ``settle`` seconds.  One that ends at
    once (its radio is gone, and whatever runs it starts it again and
    again) never has the feeder say that it is alive.
    """
    there = threading.Timer(settle, uploader.source, args=(True,))
    there.daemon = True
    there.start()
    try:
        for line in stream:
            if stop.is_set():
                break
            uploader.source(True)
            frame = frame_from_line(line)
            if frame is not None:
                uploader.add(*frame)
    finally:
        there.cancel()
        uploader.source(False)


async def _listen_to_radio(uploader: Uploader, source: dict, stop: threading.Event) -> None:
    """Connect to a companion radio and pass on what it hears, reconnecting
    (slowly) when the link drops."""
    import asyncio
    from meshcore import EventType, MeshCore

    async def on_frame(event):
        payload = event.payload if isinstance(getattr(event, 'payload', None), dict) else {}
        uploader.add(payload.get('payload'), payload.get('snr'), payload.get('rssi'))

    while not stop.is_set():
        radio = None
        lost = asyncio.Event()

        async def on_lost(event, lost=lost):
            lost.set()

        try:
            if source['kind'] == 'usb':
                from meshcore import SerialConnection
                radio = MeshCore(SerialConnection(source['port'], 115200), default_timeout=15)
                if await radio.connect() is None:
                    raise ConnectionError("the radio did not answer")
            elif source['kind'] == 'tcp':
                radio = await MeshCore.create_tcp(source['host'], source['port'])
            else:
                radio = await MeshCore.create_ble(source['address'], pin=source.get('pin'))
            if radio is None:
                raise ConnectionError("the radio did not answer")
            radio.subscribe(EventType.RX_LOG_DATA, on_frame)
            radio.subscribe(EventType.DISCONNECTED, on_lost)
            uploader.source(True)
            logger.info(f"Feeder: listening to the radio ({source['what']})")
            while not stop.is_set() and not lost.is_set():
                await asyncio.sleep(0.5)
            if lost.is_set():
                logger.warning("Feeder: the radio's link dropped")
        except Exception as e:
            logger.warning(f"Feeder: the radio is not there ({e or e.__class__.__name__})")
        finally:
            uploader.source(False)
            if radio is not None:
                try:
                    await radio.disconnect()
                except Exception:
                    pass
        waited = 0.0
        while not stop.is_set() and waited < RECONNECT_SECONDS:
            await asyncio.sleep(0.5)
            waited += 0.5


def radio_source(usb: str | None = None, tcp: str | None = None, ble: str | None = None,
                 ble_pin: str | None = None) -> dict:
    """What ``--usb``, ``--tcp`` or ``--ble`` asked for, checked."""
    if usb:
        return {'kind': 'usb', 'port': usb, 'what': usb}
    if tcp:
        host, _, port = tcp.rpartition(':')
        try:
            number = int(port)
            if not host or not 0 < number < 65536:
                raise ValueError
        except ValueError:
            raise FeederError(f"--tcp takes HOST:PORT, not {tcp!r}") from None
        return {'kind': 'tcp', 'host': host, 'port': number, 'what': f'{host}:{number}'}
    if ble:
        return {'kind': 'ble', 'address': ble, 'pin': ble_pin, 'what': f'Bluetooth {ble}'}
    raise FeederError("say where the frames come from: --usb PORT, --tcp HOST:PORT, --ble ADDRESS or --stdin")


# ── The command ───────────────────────────────────────────────────

def run(url: str, *, key_file: str | None = None, usb: str | None = None, tcp: str | None = None,
        ble: str | None = None, ble_pin: str | None = None, stdin: bool = False,
        allow_http: bool = False, stream=None, stop: threading.Event | None = None) -> int:
    """Run the feeder until interrupted (or, reading lines, until they end)."""
    address = post_address(url, allow_http=allow_http)
    key = read_key(key_file)
    source = None if stdin else radio_source(usb, tcp, ble, ble_pin)
    stop = stop or threading.Event()
    uploader = Uploader(address, key)
    uploader.source(False)      # until the radio answers, or the program read says something
    poster = threading.Thread(target=uploader.run, args=(stop,), name='feeder-post', daemon=True)
    poster.start()
    logger.info(f"Feeder: posting to {address}")
    try:
        if stdin:
            read_lines(uploader, stream or sys.stdin, stop)
            # Give what was read last a chance to go before leaving.
            deadline = time.monotonic() + 10.0
            while uploader.waiting() and time.monotonic() < deadline:
                time.sleep(0.2)
        else:
            import asyncio
            asyncio.run(_listen_to_radio(uploader, source, stop))
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        poster.join(timeout=5)
        logger.info(f"Feeder: heard {uploader.heard}, the station took {uploader.posted}, "
                    f"refused {uploader.refused}, dropped here {uploader.dropped}")
    return 0
