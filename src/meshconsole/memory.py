"""
Keep the process's memory use down on Linux.

Python hands memory it has finished with back to the C library, but glibc
keeps it: it gives every few threads their own "arena" (up to eight per CPU
core) and almost never returns an arena's free space to the system.  A
dashboard with dozens of request threads, each of which has at some point built
a few megabytes of JSON, ends up holding hundreds of megabytes it is not using.
On a busy station that was more than half of the process.

Two measures, both no-ops anywhere but Linux with glibc:

  * ``limit_arenas`` caps the number of arenas.  Python runs one thread at a
    time, so more than a couple buys nothing.
  * ``release_free_memory`` asks glibc to return what it is holding but not
    using; ``start`` does that every few minutes from one sleeping thread.

Setting ``MALLOC_ARENA_MAX`` in the environment takes precedence over the cap,
and ``MESHCONSOLE_MEMORY_TUNING=0`` turns both measures off.

Author: M9WAV
License: MIT
"""

from __future__ import annotations

import ctypes
import logging
import os
import sys
import threading

logger = logging.getLogger(__name__)

ARENAS = 2                  # allocator arenas to allow
TRIM_INTERVAL = 300.0       # seconds between returns of free memory
_M_ARENA_MAX = -8           # mallopt() parameter number, from <malloc.h>

_lock = threading.Lock()
_libc_cache: list = []      # [] not looked up yet, [None] unavailable, [lib]
_arenas_limited = False
_trimmer: threading.Thread | None = None
_stop = threading.Event()


def enabled() -> bool:
    return os.environ.get('MESHCONSOLE_MEMORY_TUNING', '1').strip().lower() not in ('0', 'false', 'no', 'off')


def _libc():
    """glibc, or None on other systems and other C libraries."""
    if not _libc_cache:
        lib = None
        if sys.platform.startswith('linux'):
            try:
                lib = ctypes.CDLL(None)
                lib.mallopt.argtypes = [ctypes.c_int, ctypes.c_int]
                lib.mallopt.restype = ctypes.c_int
                lib.malloc_trim.argtypes = [ctypes.c_size_t]
                lib.malloc_trim.restype = ctypes.c_int
            except (OSError, AttributeError):      # musl and others have neither call
                lib = None
        _libc_cache.append(lib)
    return _libc_cache[0]


def limit_arenas(count: int = ARENAS) -> bool:
    """Cap the allocator's arenas.  Best called before worker threads start:
    arenas that already exist stay.  True when the cap was applied."""
    global _arenas_limited
    if not enabled() or os.environ.get('MALLOC_ARENA_MAX'):
        return False
    lib = _libc()
    if lib is None:
        return False
    with _lock:
        if _arenas_limited:
            return True
        try:
            _arenas_limited = lib.mallopt(_M_ARENA_MAX, int(count)) == 1
        except Exception as e:                      # never let tuning stop a start-up
            logger.debug(f"Could not limit allocator arenas: {e}")
            return False
        return _arenas_limited


def release_free_memory() -> bool:
    """Return memory the allocator holds but is not using to the system.
    True when any was returned."""
    lib = _libc()
    if lib is None:
        return False
    try:
        return lib.malloc_trim(0) == 1
    except Exception as e:
        logger.debug(f"Could not release free memory: {e}")
        return False


def _trim_loop(interval: float):
    while not _stop.wait(interval):
        release_free_memory()


def start(interval: float = TRIM_INTERVAL) -> bool:
    """Apply the arena cap and start the periodic release, once per process.
    Safe to call from every entry point.  True when the release is running."""
    global _trimmer
    if not enabled() or _libc() is None:
        return False
    limit_arenas()
    with _lock:
        if _trimmer is None or not _trimmer.is_alive():
            _stop.clear()
            _trimmer = threading.Thread(target=_trim_loop, args=(float(interval),),
                                        name='memory-release', daemon=True)
            _trimmer.start()
    return True


def stop():
    """Stop the periodic release (used by tests; the thread is a daemon)."""
    global _trimmer
    with _lock:
        thread, _trimmer = _trimmer, None
        _stop.set()
    if thread is not None:
        thread.join(timeout=2)
