"""Concurrency tests for the database layer: thread-safe zstd, pooled
read-only connections, and reads that do not wait for the writer lock."""

import json
import sqlite3
import threading
import time
from datetime import datetime, timedelta

import pytest

from meshconsole import database
from meshconsole.database import (
    DatabaseHandler,
    ZSTD_AVAILABLE,
    decode_raw_packet,
    encode_raw_packet,
)


def ts(seconds=0):
    return (datetime.now() - timedelta(seconds=seconds)).isoformat()


def pkt(when, from_id='!aaaa0001', port='TEXT_MESSAGE_APP', raw=None):
    return {
        'timestamp': when, 'from_id': from_id, 'to_id': '^all', 'port_name': port,
        'payload': '', 'raw_packet': raw if raw is not None else {'decoded': {'text': 'hi'}},
        'backend': 'meshtastic', 'device_id': '',
    }


@pytest.fixture
def db(tmp_path):
    handler = DatabaseHandler(db_file=str(tmp_path / 'conc.db'))
    yield handler
    handler.close()


def run_threads(n, target):
    errors = []

    def wrapped(i):
        try:
            target(i)
        except Exception as e:  # pragma: no cover - reported below
            errors.append(repr(e))

    threads = [threading.Thread(target=wrapped, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert not any(t.is_alive() for t in threads), "threads hung"
    assert errors == []


class TestZstdThreadSafety:

    def test_concurrent_decode(self):
        """Regression: a shared ZstdDecompressor segfaulted the process when
        two request threads decoded packets at the same time."""
        originals = [{'i': i, 'blob': 'x' * (200 + i * 37), 'nested': {'a': [i] * 50}}
                     for i in range(40)]
        blobs = [encode_raw_packet(o) for o in originals]

        def work(_):
            for _round in range(300):
                for original, blob in zip(originals, blobs):
                    assert decode_raw_packet(blob) == original

        run_threads(8, work)

    def test_concurrent_encode_decode(self):
        def work(i):
            for n in range(500):
                obj = {'thread': i, 'n': n, 'pad': 'y' * (n % 300)}
                assert decode_raw_packet(encode_raw_packet(obj)) == obj

        run_threads(8, work)

    @pytest.mark.skipif(not ZSTD_AVAILABLE, reason='zstandard not installed')
    def test_each_thread_has_its_own_codec(self):
        seen = {}

        def work(i):
            seen[i] = (id(database._compressor()), id(database._decompressor()))
            # keep the objects alive until every thread has reported
            barrier.wait(10)

        barrier = threading.Barrier(4)
        run_threads(4, work)
        assert len({c for c, _ in seen.values()}) == 4
        assert len({d for _, d in seen.values()}) == 4

    def test_decode_variants(self):
        assert decode_raw_packet(None) == {}
        assert decode_raw_packet('') == {}
        assert decode_raw_packet({'a': 1}) == {'a': 1}
        assert decode_raw_packet('{"a": 1}') == {'a': 1}           # legacy TEXT
        assert decode_raw_packet(b'{"a": 1}') == {'a': 1}          # legacy bytes
        assert decode_raw_packet('not json') == {}
        assert decode_raw_packet('[1, 2]') == {}                   # non-dict JSON
        assert decode_raw_packet(b'\x28\xb5\x2f\xfd garbage') == {}  # corrupt frame
        assert decode_raw_packet(memoryview(encode_raw_packet({'m': 1})
                                            if ZSTD_AVAILABLE else b'{"m": 1}')) == {'m': 1}
        assert decode_raw_packet(12345) == {}


class TestConcurrentAccess:

    def test_readers_and_writers_together(self, db):
        for i in range(200):
            db.log_packet(pkt(ts(i), from_id=f'!n{i % 7}'))
        stop = threading.Event()

        def writer(i):
            n = 0
            while not stop.is_set() and n < 300:
                db.log_packet(pkt(ts(), from_id=f'!w{i}', raw={'decoded': {'text': 't' * 200}}))
                n += 1

        def reader(i):
            for _ in range(60):
                got = db.fetch_packets_filtered(limit=100)
                assert len(got) == 100
                assert all(isinstance(p['raw_packet'], dict) and p['raw_packet'] for p in got)
                db.fetch_packet_stats()
                db.fetch_hourly_stats()
                db.fetch_network_health()
                db.lookup_node_name('!n1')
                db.fetch_packets_filtered(node_filter='!n3', limit=20)
                db.db_info()
            stop.set()

        def both(i):
            (writer if i < 3 else reader)(i)

        run_threads(9, both)
        assert db.fetch_packet_stats()[0] >= 200

    def test_reads_do_not_wait_for_writer_lock(self, db):
        """With WAL + read connections a query completes while another
        thread is holding the writer lock."""
        db.log_packet(pkt(ts()))
        result = {}

        def read():
            result['packets'] = db.fetch_packets_filtered(limit=10)
            result['health'] = db.fetch_network_health()
            result['name'] = db.lookup_node_name('!nobody')

        with db.lock:
            t = threading.Thread(target=read)
            t.start()
            t.join(5)
            finished_while_locked = not t.is_alive()
        t.join(5)
        assert finished_while_locked, "read blocked on the writer lock"
        assert len(result['packets']) == 1
        assert result['name'] == '!nobody'

    def test_reader_sees_committed_writes_immediately(self, db):
        for i in range(20):
            db.log_packet(pkt(ts(), from_id=f'!s{i}'))
            assert len(db.fetch_packets_filtered(node_filter=f'!s{i}')) == 1

    def test_pool_is_bounded_and_reused(self, db):
        db.log_packet(pkt(ts()))
        gate = threading.Barrier(20)

        def work(_):
            gate.wait(10)
            for _ in range(20):
                assert len(db.fetch_packets_filtered(limit=5)) == 1

        run_threads(20, work)
        assert 1 <= len(db._read_conns) <= DatabaseHandler.READ_POOL_SIZE

    def test_short_lived_threads_do_not_leak_connections(self, db):
        """Flask's dev server uses one thread per request."""
        db.log_packet(pkt(ts()))
        for _ in range(40):
            t = threading.Thread(target=lambda: db.fetch_packets_filtered(limit=1))
            t.start()
            t.join(10)
        assert len(db._read_conns) == 1

    def test_read_connections_are_read_only(self, db):
        import sqlite3
        with db._reader() as cur:
            with pytest.raises(sqlite3.OperationalError):
                cur.execute("INSERT INTO messages (timestamp) VALUES ('x')")

    def test_legacy_lock_and_cursor_access_still_works(self, db):
        """core.py / web.py run ad-hoc queries through db.lock + db.cursor."""
        db.log_packet(pkt(ts()))
        with db.lock:
            db.cursor.execute('SELECT COUNT(*) FROM packets')
            assert db.cursor.fetchone()[0] == 1
        assert db.conn is not None

    def test_a_connection_in_use_is_left_to_its_reader_when_the_handler_closes(self, tmp_path):
        # Closing it from another thread in the middle of a query can crash the interpreter.
        handler = DatabaseHandler(db_file=str(tmp_path / 'c.db'))
        handler.log_packet(pkt(ts()))
        with handler._reader() as cur:
            conn = cur.connection
            handler.close()
            cur.execute('SELECT COUNT(*) FROM packets')
            assert cur.fetchone()[0] == 1
        with pytest.raises(sqlite3.ProgrammingError):
            conn.execute('SELECT 1')                  # closed by its reader on the way out
        assert handler._read_conns == []

    def test_close_while_idle_readers_exist(self, tmp_path):
        handler = DatabaseHandler(db_file=str(tmp_path / 'c.db'))
        handler.log_packet(pkt(ts()))
        handler.fetch_packets_filtered()
        handler.close()
        assert handler._read_conns == []
        # Reads after close fail soft rather than raising.
        assert handler.fetch_packets_filtered() == []
        assert handler.fetch_nodes_live() == []

    def test_malformed_packet_is_rejected_not_raised(self, db):
        db.log_packet({'timestamp': ts()})  # missing required keys
        assert db.fetch_packet_stats()[0] == 0

    def test_fetch_packets_row_shape(self, db):
        db.log_packet(pkt(ts(10)))
        db.log_packet(pkt(ts(5)))
        rows = db.fetch_packets()
        assert len(rows) == 2 and len(rows[0]) == 8
        assert rows[0][0] > rows[1][0]
        assert len(db.fetch_packets(hours=1, backend='meshtastic', limit=1)) == 1
        assert db.fetch_packets(backend='meshcore') == []


def test_stats_cache_only_engages_when_slow(tmp_path, monkeypatch):
    """Small DBs always return fresh counts; a slow aggregate is cached."""
    handler = DatabaseHandler(db_file=str(tmp_path / 's.db'))
    try:
        handler.log_packet(pkt(ts()))
        assert handler.fetch_packet_stats()[0] == 1
        handler.log_packet(pkt(ts()))
        assert handler.fetch_packet_stats()[0] == 2          # fast → not cached

        calls = []

        def slow():
            calls.append(1)
            time.sleep(0.06)
            return 'value'

        assert handler._cached('k', 30, slow) == 'value'
        assert handler._cached('k', 30, slow) == 'value'
        assert len(calls) == 1                               # slow → cached
        assert handler._cached('k', 0, slow) == 'value'
        assert len(calls) == 2                               # ttl expired
    finally:
        handler.close()
