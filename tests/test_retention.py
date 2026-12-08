"""Tests for database retention (batched pruning, keep-set, size cap,
space reclamation) and the v4 per-node / info read APIs."""

import contextlib
import os
import sqlite3
import threading
from datetime import datetime, timedelta

import pytest

from meshconsole.database import (
    DatabaseHandler,
    clamp_limit,
    decode_raw_packet,
    is_dm_packet,
)


def ts(days=0, hours=0, minutes=0, seconds=0):
    """Local ISO timestamp that far in the past."""
    return (datetime.now() - timedelta(days=days, hours=hours, minutes=minutes,
                                       seconds=seconds)).isoformat()


def pkt(when, from_id='!aaaa0001', to_id='^all', port='ROUTING_APP', raw=None,
        backend='meshtastic', device_id='', payload=''):
    return {
        'timestamp': when, 'from_id': from_id, 'to_id': to_id, 'port_name': port,
        'payload': payload, 'raw_packet': raw if raw is not None else {'x': 1},
        'backend': backend, 'device_id': device_id,
    }


def count(db, table='packets', where='1=1', params=()):
    with db.lock:
        db.cursor.execute(f'SELECT COUNT(*) FROM {table} WHERE {where}', params)
        return db.cursor.fetchone()[0]


@pytest.fixture
def db(tmp_path):
    handler = DatabaseHandler(db_file=str(tmp_path / 'ret.db'))
    yield handler
    handler.close()


# ── prune_packets ────────────────────────────────────────────────

class TestPrunePackets:

    def test_disabled_is_noop(self, db):
        db.log_packet(pkt(ts(days=100)))
        result = db.prune_packets(0)
        assert result['deleted'] == 0
        assert count(db) == 1

    def test_deletes_only_older_than_cutoff(self, db):
        for d in (40, 35, 31):
            db.log_packet(pkt(ts(days=d)))
        for d in (29, 10, 0):
            db.log_packet(pkt(ts(days=d)))
        result = db.prune_packets(30, pause_s=0)
        assert result['deleted'] == 3
        assert count(db) == 3
        assert count(db, where='timestamp < ?', params=(ts(days=30),)) == 0

    def test_keeps_latest_nodeinfo_and_position_per_node(self, db):
        # Node A: three old NODEINFO + two old POSITION, nothing recent.
        for d in (90, 80, 70):
            db.log_packet(pkt(ts(days=d), from_id='!a', port='NODEINFO_APP',
                              raw={'decoded': {'user': {'longName': f'A{d}'}}}))
        for d in (85, 75):
            db.log_packet(pkt(ts(days=d), from_id='!a', port='POSITION_APP'))
        # Node B (MeshCore): old NODEINFO only.
        db.log_packet(pkt(ts(days=95), from_id='mc:b', port='NODEINFO', backend='meshcore',
                          raw={'adv_name': 'Bee'}))
        db.log_packet(pkt(ts(days=60), from_id='mc:b', port='NODEINFO', backend='meshcore',
                          raw={'adv_name': 'Bee2'}))
        # Old chatter that must go.
        for d in (88, 77, 66):
            db.log_packet(pkt(ts(days=d), from_id='!a', port='TELEMETRY_APP'))

        result = db.prune_packets(30, pause_s=0)

        assert result['deleted'] == 3 + 2 + 1 + 1  # chatter + 2 nodeinfo A + 1 pos A + 1 nodeinfo B
        assert count(db, where="from_id='!a' AND port_name='NODEINFO_APP'") == 1
        assert count(db, where="from_id='!a' AND port_name='POSITION_APP'") == 1
        assert count(db, where="from_id='mc:b' AND port_name='NODEINFO'") == 1
        assert count(db, where="port_name='TELEMETRY_APP'") == 0
        # The survivors are the newest ones, so names still resolve.
        assert db.lookup_node_name('!a') == 'A70'
        assert db.lookup_node_name('mc:b') == 'Bee2'

    def test_old_nodeinfo_dropped_when_newer_exists(self, db):
        db.log_packet(pkt(ts(days=90), from_id='!a', port='NODEINFO_APP'))
        db.log_packet(pkt(ts(days=1), from_id='!a', port='NODEINFO_APP'))
        db.prune_packets(30, pause_s=0)
        assert count(db, where="from_id='!a'") == 1

    def test_second_run_is_stable(self, db):
        for d in (90, 80):
            db.log_packet(pkt(ts(days=d), from_id='!a', port='NODEINFO_APP'))
        db.log_packet(pkt(ts(days=85), from_id='!a'))
        first = db.prune_packets(30, pause_s=0)
        second = db.prune_packets(30, pause_s=0)
        assert first['deleted'] == 2
        assert second['deleted'] == 0
        assert count(db) == 1

    def test_messages_and_side_tables_untouched(self, db):
        db.log_message(ts(days=400), '!a', 'channel:Public', 'TEXT_MESSAGE_APP', 'ancient')
        db.log_packet(pkt(ts(days=400)))
        db.upsert_node('aabbccdd', 'meshcore', name='N', timestamp=ts(days=400))
        db.batch_upsert_adjacency([('aa', 'bb', 'cand', ts(days=400))])
        db.prune_packets(30, pause_s=0)
        assert count(db) == 0
        assert count(db, 'messages') == 1
        assert count(db, 'nodes_live') == 1
        assert count(db, 'route_adjacency') == 1

    def test_batching_many_small_batches(self, db):
        for i in range(57):
            db.log_packet(pkt(ts(days=50, seconds=i)))
        result = db.prune_packets(30, batch_rows=10, pause_s=0)
        assert result['deleted'] == 57
        assert result['batches'] >= 6
        assert count(db) == 0

    def test_identical_timestamps_and_kept_rows_do_not_stall(self, db):
        """Many rows sharing one timestamp, with kept rows filling whole
        batches, must still terminate and delete the rest."""
        same = ts(days=60)
        # 12 distinct nodes whose only NODEINFO is at the shared timestamp → all kept
        for i in range(12):
            db.log_packet(pkt(same, from_id=f'!n{i}', port='NODEINFO_APP'))
        for i in range(25):
            db.log_packet(pkt(same, from_id=f'!n{i % 12}', port='ROUTING_APP'))
        result = db.prune_packets(30, batch_rows=5, pause_s=0)
        assert result['deleted'] == 25
        assert count(db) == 12

    def test_stop_event_aborts(self, db):
        for i in range(40):
            db.log_packet(pkt(ts(days=50, seconds=i)))
        stop = threading.Event()
        stop.set()
        result = db.prune_packets(30, batch_rows=5, pause_s=0, stop=stop)
        assert result['deleted'] == 0
        assert count(db) == 40

    def test_writes_interleave_with_prune(self, db):
        """A writer thread keeps logging while a paused, batched prune runs."""
        for i in range(300):
            db.log_packet(pkt(ts(days=50, seconds=i)))
        written = []
        done = threading.Event()

        def writer():
            i = 0
            while not done.is_set() and i < 500:
                db.log_packet(pkt(ts(seconds=0), from_id=f'!w{i}'))
                written.append(i)
                i += 1

        t = threading.Thread(target=writer)
        t.start()
        result = db.prune_packets(30, batch_rows=20, pause_s=0.002)
        done.set()
        t.join()
        assert result['deleted'] == 300
        assert len(written) > 0
        assert count(db) == len(written)
        assert result['max_lock_ms'] < 2000

    def test_legacy_wrapper_shape(self, db):
        db.log_packet(pkt(ts(days=50)))
        db.log_message(ts(days=50), '!a', '!b', 'TEXT_MESSAGE_APP', 'keep me')
        result = db.prune_old_packets(30)
        assert result['packets_deleted'] == 1
        assert result['messages_deleted'] == 0
        assert 'elapsed' in result
        assert count(db, 'messages') == 1
        assert db.prune_old_packets(0) == {'packets_deleted': 0, 'messages_deleted': 0, 'elapsed': 0.0}


class TestSizeCap:

    def _fill(self, db, days, per_day=40, size=4000):
        blob = os.urandom(size).hex()  # incompressible
        for d in days:
            for i in range(per_day):
                db.log_packet(pkt(ts(days=d, seconds=i), raw={'blob': blob}))

    def test_size_cap_removes_oldest_first(self, db):
        self._fill(db, days=range(10, 0, -1))
        used_before = db.db_used_bytes()
        cap_mb = used_before * 0.5 / (1024 * 1024)
        result = db.prune_packets(0, max_db_size_mb=cap_mb, pause_s=0)
        assert result['deleted'] > 0
        assert db.db_used_bytes() <= cap_mb * 1024 * 1024
        # Newest day survives, oldest day is gone.
        assert count(db, where='timestamp >= ?', params=(ts(days=1, hours=1),)) == 40
        assert count(db, where='timestamp < ?', params=(ts(days=9, hours=12),)) == 0

    def test_size_cap_respects_min_keep_hours(self, db):
        self._fill(db, days=[0], per_day=60)
        result = db.prune_packets(0, max_db_size_mb=0.01, pause_s=0, min_keep_hours=24)
        assert result['deleted'] == 0
        assert count(db) == 60

    def test_under_cap_is_noop(self, db):
        self._fill(db, days=[5], per_day=5)
        result = db.prune_packets(0, max_db_size_mb=500, pause_s=0)
        assert result['deleted'] == 0


class TestPruneMessages:

    def test_opt_in_only(self, db):
        db.log_message(ts(days=100), '!a', 'channel:x', 'TEXT_MESSAGE_APP', 'old')
        assert db.prune_messages(0) == 0
        assert count(db, 'messages') == 1

    def test_deletes_old_messages_in_batches(self, db):
        for i in range(23):
            db.log_message(ts(days=100, seconds=i), '!a', 'channel:x', 'TEXT_MESSAGE_APP', f'old{i}')
        db.log_message(ts(days=1), '!a', 'channel:x', 'TEXT_MESSAGE_APP', 'new')
        assert db.prune_messages(30, batch_rows=5, pause_s=0) == 23
        assert count(db, 'messages') == 1


# ── space reclamation ────────────────────────────────────────────

class TestSpace:

    def test_new_db_uses_incremental_auto_vacuum(self, db):
        assert db.db_info()['auto_vacuum'] == 'incremental'

    def test_existing_db_auto_vacuum_left_alone(self, tmp_path):
        path = str(tmp_path / 'legacy.db')
        conn = sqlite3.connect(path)
        conn.execute('CREATE TABLE packets (timestamp TEXT, from_id TEXT, to_id TEXT, '
                     'port_name TEXT, payload TEXT, raw_packet TEXT)')
        conn.execute('CREATE TABLE messages (timestamp TEXT, from_id TEXT, to_id TEXT, '
                     'port_name TEXT, message TEXT)')
        conn.commit()
        conn.close()
        handler = DatabaseHandler(db_file=path)
        try:
            assert handler.db_info()['auto_vacuum'] == 'none'
        finally:
            handler.close()

    def test_prune_shrinks_file_on_incremental_db(self, db):
        blob = os.urandom(3000).hex()
        for i in range(400):
            db.log_packet(pkt(ts(days=50, seconds=i), raw={'blob': blob}))
        with db.lock:
            db.conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall()
        before = os.path.getsize(db.db_file)
        db.prune_packets(30, pause_s=0)
        with db.lock:
            db.conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall()
        after = os.path.getsize(db.db_file)
        assert after < before / 2

    def test_compact_converts_legacy_db_and_shrinks(self, tmp_path):
        path = str(tmp_path / 'legacy.db')
        conn = sqlite3.connect(path)
        conn.execute('CREATE TABLE seed (x)')
        conn.commit()
        conn.close()
        handler = DatabaseHandler(db_file=path)
        try:
            assert handler.db_info()['auto_vacuum'] == 'none'
            blob = os.urandom(3000).hex()
            for i in range(300):
                handler.log_packet(pkt(ts(days=50, seconds=i), raw={'blob': blob}))
            handler.fetch_packets_filtered(limit=5)  # open a pooled reader
            handler.prune_packets(30, pause_s=0)
            result = handler.compact()
            assert result['after'] < result['before']
            assert handler.db_info()['auto_vacuum'] == 'incremental'
            # still fully usable afterwards
            handler.log_packet(pkt(ts()))
            assert len(handler.fetch_packets_filtered(limit=5)) == 1
        finally:
            handler.close()

    def test_reclaim_space_noop_without_auto_vacuum(self, tmp_path):
        path = str(tmp_path / 'legacy.db')
        conn = sqlite3.connect(path)
        conn.execute('CREATE TABLE seed (x)')
        conn.commit()
        conn.close()
        handler = DatabaseHandler(db_file=path)
        try:
            assert handler.reclaim_space() == 0
        finally:
            handler.close()


# ── retention thread ─────────────────────────────────────────────

class TestRetentionThread:

    def test_not_started_without_limits(self, db):
        assert db.start_retention() is False
        assert db._prune_thread is None
        assert db.db_info()['retention'] is None

    def test_runs_and_stops_on_close(self, tmp_path):
        handler = DatabaseHandler(db_file=str(tmp_path / 't.db'))
        for i in range(30):
            handler.log_packet(pkt(ts(days=50, seconds=i)))
        handler.log_packet(pkt(ts()))
        assert handler.start_retention(max_age_days=30, interval_seconds=3600,
                                       pause_s=0, initial_delay=0) is True
        assert handler.start_retention(max_age_days=30) is False  # already running
        thread = handler._prune_thread
        deadline = datetime.now() + timedelta(seconds=10)
        while count(handler) != 1 and datetime.now() < deadline:
            threading.Event().wait(0.02)
        assert count(handler) == 1
        info = handler.db_info()
        assert info['retention']['max_age_days'] == 30
        handler.close()
        assert not thread.is_alive()

    def test_legacy_start_prune_thread(self, tmp_path):
        handler = DatabaseHandler(db_file=str(tmp_path / 't.db'))
        handler.start_prune_thread(0)
        assert handler._prune_thread is None
        handler.start_prune_thread(7, 600)
        thread = handler._prune_thread
        assert thread is not None and thread.is_alive()
        handler.stop_prune_thread()
        assert not thread.is_alive()
        handler.close()

    def test_close_is_idempotent(self, tmp_path):
        handler = DatabaseHandler(db_file=str(tmp_path / 't.db'))
        handler.close()
        handler.close()


# ── migrations ───────────────────────────────────────────────────

class TestMigrationSafety:

    def test_migration_failure_raises(self, tmp_path, monkeypatch):
        path = str(tmp_path / 'old.db')
        conn = sqlite3.connect(path)
        conn.execute('CREATE TABLE packets (timestamp TEXT, from_id TEXT, to_id TEXT, '
                     'port_name TEXT, payload TEXT, raw_packet TEXT)')
        conn.execute('CREATE TABLE messages (timestamp TEXT, from_id TEXT, to_id TEXT, '
                     'port_name TEXT, message TEXT)')
        conn.commit()
        conn.close()

        def boom(self, table):
            raise sqlite3.OperationalError('disk I/O error')

        monkeypatch.setattr(DatabaseHandler, '_table_columns', boom)
        with pytest.raises(RuntimeError, match='migration failed'):
            DatabaseHandler(db_file=path)

    def test_lazy_indexes_built_on_small_db(self, db):
        with db.lock:
            db.cursor.execute("SELECT name FROM sqlite_master WHERE type='index'")
            names = {r[0] for r in db.cursor.fetchall()}
        assert {'idx_packets_from_ts', 'idx_packets_to_ts', 'idx_messages_to_ts', 'idx_packets_port_ts'} <= names

    @pytest.mark.parametrize('ports,kwargs', [
        ('POSITION_APP', {}),
        ('POSITION_APP,POSITION,NODEINFO', {}),
        ('ROUTING,ROUTING_APP,TRACEROUTE,TRACEROUTE_APP', {'include_dm': False}),
        ('POSITION_APP,NODEINFO', {'port_exclude': 'ROUTING'}),
    ])
    def test_newest_of_a_type_is_read_in_order_not_sorted(self, db, monkeypatch, ports, kwargs):
        """"The newest packets of these types" must walk an index newest
        first, however many packets of the types there are: collecting and
        sorting them all takes seconds on a large log."""
        for i in range(300):
            db.log_packet(pkt(ts(i), port=('POSITION_APP', 'NODEINFO', 'ROUTING', 'TELEMETRY_APP')[i % 4]))
        ran = []
        real = db._reader

        @contextlib.contextmanager
        def recording():
            with real() as cur:
                class Recorder:
                    def execute(self, sql, params=()):
                        ran.append((sql, list(params)))
                        return cur.execute(sql, params)

                    def __getattr__(self, name):
                        return getattr(cur, name)
                yield Recorder()

        monkeypatch.setattr(db, '_reader', recording)
        assert db.fetch_packets_filtered(port_filter=ports, limit=60, **kwargs)
        (sql, params), = ran
        with real() as cur:
            cur.execute('EXPLAIN QUERY PLAN ' + sql, params)
            plan = [(r[1], r[3]) for r in cur.fetchall()]          # (parent step, what it does)
        walks = [(parent, step) for parent, step in plan if 'packets' in step]
        assert len(walks) == len(ports.split(',')), plan
        assert all('idx_packets_port_ts (port_name=?)' in step for _, step in walks), plan
        # No walk is followed by a sort of the rows it read.  (Merging the
        # walks sorts their output, which is at most ``limit`` rows each.)
        sorted_walks = {parent for parent, step in plan if 'TEMP B-TREE' in step} & {parent for parent, _ in walks}
        assert not sorted_walks, plan

    def test_several_types_come_back_merged_newest_first(self, db):
        for i in range(40):
            db.log_packet(pkt(ts(i), port=('POSITION_APP', 'NODEINFO', 'ROUTING')[i % 3], payload=str(i)))
        got = db.fetch_packets_filtered(port_filter='POSITION_APP, NODEINFO ,POSITION_APP', limit=10)
        assert [int(p['payload']) for p in got] == [i for i in range(40) if i % 3 != 2][:10]
        assert len({p['id'] for p in got}) == 10
        everything = db.fetch_packets_filtered(port_filter='POSITION_APP,NODEINFO', limit=1000)
        assert len(everything) == 27
        assert db.count_packets_filtered(port_filter='POSITION_APP,NODEINFO') == (27, False)

    def test_a_network_filter_skips_the_other_networks_types(self, db, monkeypatch):
        db.log_packet(pkt(ts(3), port='POSITION_APP'))
        db.log_packet(pkt(ts(2), port='NODEINFO', backend='meshcore'))
        db.log_packet(pkt(ts(1), port='ATAK_PLUGIN'))
        both = 'POSITION_APP,POSITION,NODEINFO'
        assert [p['port_name'] for p in db.fetch_packets_filtered(port_filter=both)] == ['NODEINFO', 'POSITION_APP']
        assert [p['port_name'] for p in db.fetch_packets_filtered(port_filter=both, backend='meshcore')] == ['NODEINFO']
        assert [p['port_name'] for p in db.fetch_packets_filtered(port_filter=both, backend='meshtastic')] == ['POSITION_APP']
        assert db.count_packets_filtered(port_filter=both, backend='meshcore') == (1, False)
        # A Meshtastic port name that does not end in _APP is still Meshtastic's.
        assert len(db.fetch_packets_filtered(port_filter='ATAK_PLUGIN', backend='meshtastic')) == 1

        # Nothing on that network can match: answered without a query.
        def no_query():
            raise AssertionError('the database was read')
        monkeypatch.setattr(db, '_reader', no_query)
        assert db.fetch_packets_filtered(port_filter='POSITION_APP,NODEINFO_APP', backend='meshcore') == []
        assert db.fetch_packets_filtered(port_filter='NODEINFO,ANON_REQ', backend='meshtastic') == []
        assert db.count_packets_filtered(port_filter='POSITION_APP', backend='meshcore') == (0, False)

    def test_lazy_indexes_deferred_on_large_db(self, tmp_path, monkeypatch):
        path = str(tmp_path / 'big.db')
        first = DatabaseHandler(db_file=path)
        first.log_packet(pkt(ts()))
        with first.lock:
            for name, _ in DatabaseHandler._LAZY_INDEXES:
                first.cursor.execute(f'DROP INDEX IF EXISTS {name}')
            first.conn.commit()
        first.close()

        monkeypatch.setattr(DatabaseHandler, '_SMALL_DB_ROWS', 0)
        handler = DatabaseHandler(db_file=path)
        try:
            with handler.lock:
                handler.cursor.execute("SELECT name FROM sqlite_master WHERE type='index'")
                names = {r[0] for r in handler.cursor.fetchall()}
            assert 'idx_packets_from_ts' not in names       # not built synchronously
            assert handler._maint_thread is not None
            assert set(handler.ensure_lazy_indexes()) == {n for n, _ in DatabaseHandler._LAZY_INDEXES}
            assert handler.ensure_lazy_indexes() == []
        finally:
            handler.close()


# ── include_dm / is_dm_packet ────────────────────────────────────

class TestDirectMessages:

    def test_is_dm_packet(self):
        assert is_dm_packet({'port_name': 'TEXT_MESSAGE_APP', 'to_id': '!11223344'})
        assert is_dm_packet({'port_name': 'TEXT_MESSAGE', 'to_id': 'mc:293f0e7dc6da'})
        assert not is_dm_packet({'port_name': 'TEXT_MESSAGE_APP', 'to_id': '^all'})
        assert not is_dm_packet({'port_name': 'TEXT_MESSAGE', 'to_id': 'broadcast'})
        assert not is_dm_packet({'port_name': 'TEXT_MESSAGE', 'to_id': 'all'})
        assert not is_dm_packet({'port_name': 'TEXT_MESSAGE', 'to_id': 'channel:Public'})
        assert not is_dm_packet({'port_name': 'TEXT_MESSAGE', 'to_id': ''})
        assert not is_dm_packet({'port_name': 'TEXT_MESSAGE', 'to_id': None})
        assert not is_dm_packet({'port_name': 'POSITION_APP', 'to_id': '!11223344'})
        assert not is_dm_packet(None)
        # local_ids never widens/narrows: overheard DMs are still private
        assert is_dm_packet({'port_name': 'TEXT_MESSAGE_APP', 'to_id': '!other'}, local_ids=['!me'])

    def _seed(self, db):
        db.log_packet(pkt(ts(minutes=5), from_id='!a', to_id='!me', port='TEXT_MESSAGE_APP',
                          raw={'decoded': {'text': 'secret mt'}}))
        db.log_packet(pkt(ts(minutes=4), from_id='mc:x', to_id='mc:me', port='TEXT_MESSAGE',
                          backend='meshcore', raw={'text': 'secret mc'}))
        db.log_packet(pkt(ts(minutes=3), from_id='!a', to_id='^all', port='TEXT_MESSAGE_APP',
                          raw={'decoded': {'text': 'hello all'}}))
        db.log_packet(pkt(ts(minutes=2), from_id='Bob', to_id='channel:Public', port='TEXT_MESSAGE',
                          backend='meshcore', raw={'text': 'Bob: hi'}))
        db.log_packet(pkt(ts(minutes=1), from_id='!a', to_id='!me', port='POSITION_APP'))

    def test_include_dm_default_true(self, db):
        self._seed(db)
        assert len(db.fetch_packets_filtered()) == 5

    def test_include_dm_false_hides_direct_text(self, db):
        self._seed(db)
        packets = db.fetch_packets_filtered(include_dm=False)
        texts = [p.get('message') for p in packets if 'message' in p]
        assert sorted(texts) == ['Bob: hi', 'hello all']
        assert len(packets) == 3
        assert not any(is_dm_packet(p) for p in packets)

    def test_include_dm_false_with_filters(self, db):
        self._seed(db)
        assert db.fetch_packets_filtered(port_filter='TEXT_MESSAGE_APP', include_dm=False)[0]['message'] == 'hello all'
        by_node = db.fetch_packets_filtered(node_filter='!me', include_dm=False)
        assert [p['port_name'] for p in by_node] == ['POSITION_APP']
        assert len(db.fetch_packets_filtered(node_filter='!me')) == 2
        assert db.fetch_packets_filtered(backend='meshcore', include_dm=False)[0]['message'] == 'Bob: hi'


# ── limits ───────────────────────────────────────────────────────

class TestLimits:

    def test_clamp_limit(self):
        assert clamp_limit(10) == 10
        assert clamp_limit(0) == 1
        assert clamp_limit(-1) == 1000
        assert clamp_limit(10**9) == 5000
        assert clamp_limit('abc') == 1000
        assert clamp_limit(None, default=50) == 50
        assert clamp_limit('25') == 25

    def test_negative_limit_does_not_return_everything(self, db):
        for i in range(1100):
            db.log_packet(pkt(ts(seconds=i)))
        assert len(db.fetch_packets_filtered(limit=-1)) == 1000
        assert len(db.fetch_packets_filtered(limit=3)) == 3

    def test_node_filter_orders_and_dedups(self, db):
        db.log_packet(pkt(ts(minutes=3), from_id='!n', to_id='!n'))       # self-addressed: once
        db.log_packet(pkt(ts(minutes=2), from_id='!n', to_id='^all'))
        db.log_packet(pkt(ts(minutes=1), from_id='!other', to_id='!n'))
        db.log_packet(pkt(ts(minutes=0), from_id='!other', to_id='^all'))
        got = db.fetch_packets_filtered(node_filter='!n')
        assert len(got) == 3
        assert [p['timestamp'] for p in got] == sorted((p['timestamp'] for p in got), reverse=True)
        assert len(db.fetch_packets_filtered(node_filter='!n', limit=2)) == 2

    def test_device_and_backend_filter(self, db):
        db.log_packet(pkt(ts(minutes=3), device_id='dev1', backend='meshcore'))
        db.log_packet(pkt(ts(minutes=2), device_id='', backend='meshcore'))
        db.log_packet(pkt(ts(minutes=1), device_id='dev2', backend='meshcore'))
        got = db.fetch_packets_filtered(backend='meshcore', device_id='dev1')
        assert len(got) == 2
        assert {p['device_id'] for p in got} == {'dev1', ''}

    def test_channel_search_is_literal(self, db):
        db.log_message(ts(minutes=2), '!a', 'channel:x', 'TEXT_MESSAGE_APP', '100% done')
        db.log_message(ts(minutes=1), '!a', 'channel:x', 'TEXT_MESSAGE_APP', '100 percent')
        assert len(db.fetch_channel_messages('x', search='100')) == 2
        assert [m['message'] for m in db.fetch_channel_messages('x', search='0%')] == ['100% done']
        assert db.fetch_channel_messages('x', search='_') == []


# ── log_message device_id ────────────────────────────────────────

def test_log_message_stores_device_id(db):
    db.log_message(ts(), '!a', '!me', 'TEXT_MESSAGE_APP', 'hi', 'meshtastic', 'radio-1')
    thread = db.fetch_thread('!a', ['!me'])
    assert thread[0]['device_id'] == 'radio-1'
    assert thread[0]['is_self'] is False


def test_db_file_path_honoured(tmp_path):
    path = tmp_path / 'sub' / 'custom-name.db'
    path.parent.mkdir()
    handler = DatabaseHandler(db_file=str(path))
    handler.log_packet(pkt(ts()))
    handler.close()
    assert path.exists()
    conn = sqlite3.connect(str(path))
    assert conn.execute('SELECT COUNT(*) FROM packets').fetchone()[0] == 1
    conn.close()


def test_memory_db_works_end_to_end():
    handler = DatabaseHandler(db_file=':memory:')
    try:
        handler.log_packet(pkt(ts(days=50)))
        handler.log_packet(pkt(ts(), from_id='!a', port='NODEINFO_APP',
                               raw={'decoded': {'user': {'longName': 'Mem'}}}))
        assert len(handler.fetch_packets_filtered()) == 2
        assert handler.lookup_node_name('!a') == 'Mem'
        assert handler.fetch_packet_stats()[0] == 2
        assert handler.prune_packets(30, pause_s=0)['deleted'] == 1
        assert handler.db_info()['packets'] == 1
        assert handler.fetch_node_summary('!a')['last_nodeinfo']['name'] == 'Mem'
    finally:
        handler.close()


# ── db_info ──────────────────────────────────────────────────────

class TestDbInfo:

    def test_shape_and_values(self, db):
        old, new = ts(days=3), ts()
        db.log_packet(pkt(old))
        db.log_packet(pkt(new))
        db.log_message(new, '!a', 'channel:x', 'TEXT_MESSAGE_APP', 'm')
        info = db.db_info()
        assert info['packets'] == 2
        assert info['messages'] == 1
        assert info['oldest_packet'] == old
        assert info['newest_packet'] == new
        assert info['size_bytes'] > 0
        assert 0 < info['used_bytes'] <= info['size_bytes'] + 4096 * 64
        assert info['auto_vacuum'] in ('none', 'full', 'incremental')
        assert info['retention'] is None

    def test_empty_db(self, db):
        info = db.db_info()
        assert info['packets'] == 0
        assert info['oldest_packet'] is None


# ── telemetry / node summary ─────────────────────────────────────

def mt_telemetry(battery=None, voltage=None, chan=None, air=None, env=None, snr=3.5, rssi=-96):
    tel = {}
    if battery is not None:
        tel['deviceMetrics'] = {'batteryLevel': battery, 'voltage': voltage,
                                'channelUtilization': chan, 'airUtilTx': air,
                                'uptimeSeconds': 1234}
    if env:
        tel['environmentMetrics'] = env
    return {'decoded': {'portnum': 'TELEMETRY_APP', 'telemetry': tel},
            'rxSnr': snr, 'rxRssi': rssi, 'fromId': '!a'}


class TestNodeTelemetry:

    def test_meshtastic_device_and_environment(self, db):
        db.log_packet(pkt(ts(hours=3), from_id='!a', port='TELEMETRY_APP',
                          raw=mt_telemetry(87, 4.03, 9.4, 1.03)))
        db.log_packet(pkt(ts(hours=2), from_id='!a', port='TELEMETRY_APP',
                          raw=mt_telemetry(env={'temperature': 21.5, 'relativeHumidity': 40.0,
                                                'barometricPressure': 1012.3}, snr=-2.0, rssi=-110)))
        db.log_packet(pkt(ts(hours=1), from_id='!a', port='POSITION_APP', raw={'rxSnr': 9, 'rxRssi': -50}))
        db.log_packet(pkt(ts(hours=1), from_id='!other', port='TELEMETRY_APP',
                          raw=mt_telemetry(10, 3.3, 1.0, 1.0)))
        points = db.fetch_node_telemetry('!a')
        assert len(points) == 2  # position packet ignored, other node ignored
        assert set(points[0]) == {'ts', 'battery', 'voltage', 'channel_util', 'air_util_tx',
                                  'temperature', 'humidity', 'pressure', 'snr', 'rssi'}
        assert points[0]['ts'] < points[1]['ts']
        assert points[0]['battery'] == 87 and points[0]['voltage'] == 4.03
        assert points[0]['channel_util'] == 9.4 and points[0]['air_util_tx'] == 1.03
        assert points[0]['temperature'] is None and points[0]['snr'] == 3.5
        assert points[1]['battery'] is None
        assert points[1]['temperature'] == 21.5 and points[1]['humidity'] == 40.0
        assert points[1]['pressure'] == 1012.3 and points[1]['rssi'] == -110

    def test_meshtastic_without_telemetry_falls_back_to_signal(self, db):
        db.log_packet(pkt(ts(hours=1), from_id='!q', port='POSITION_APP', raw={'rxSnr': 6.25, 'rxRssi': -80}))
        points = db.fetch_node_telemetry('!q')
        assert len(points) == 1
        assert points[0]['snr'] == 6.25 and points[0]['rssi'] == -80 and points[0]['battery'] is None

    def test_meshcore_signal_and_voltage(self, db):
        db.log_packet(pkt(ts(hours=2), from_id='mc:abc', port='NODEINFO', backend='meshcore',
                          raw={'adv_name': 'X', 'snr': 2.75, 'rssi': -115}))
        db.log_packet(pkt(ts(hours=1), from_id='mc:abc', port='TELEMETRY', backend='meshcore',
                          raw={'voltage_mv': 4100, 'SNR': 1.5, 'RSSI': -101}))
        db.log_packet(pkt(ts(minutes=30), from_id='mc:abc', port='ROUTING', backend='meshcore',
                          raw={'note': 'no signal fields'}))
        points = db.fetch_node_telemetry('mc:abc')
        assert len(points) == 2
        assert points[0]['snr'] == 2.75 and points[0]['rssi'] == -115 and points[0]['voltage'] is None
        assert points[1]['voltage'] == 4.1 and points[1]['snr'] == 1.5 and points[1]['rssi'] == -101

    def test_window_and_downsampling(self, db):
        db.log_packet(pkt(ts(hours=30), from_id='!a', port='TELEMETRY_APP', raw=mt_telemetry(1, 3.0, 0, 0)))
        for i in range(100):
            db.log_packet(pkt(ts(minutes=100 - i), from_id='!a', port='TELEMETRY_APP',
                              raw=mt_telemetry(i, 4.0, 0, 0)))
        assert len(db.fetch_node_telemetry('!a', hours=24)) == 100
        assert len(db.fetch_node_telemetry('!a', hours=48)) == 101
        sampled = db.fetch_node_telemetry('!a', hours=24, max_points=10)
        assert len(sampled) == 10
        assert sampled[0]['battery'] == 0 and sampled[-1]['battery'] == 99  # endpoints preserved
        assert [p['ts'] for p in sampled] == sorted(p['ts'] for p in sampled)

    def test_unknown_node_and_garbage(self, db):
        assert db.fetch_node_telemetry('!nobody') == []
        assert db.fetch_node_telemetry('') == []
        db.log_packet(pkt(ts(minutes=1), from_id='!g', port='TELEMETRY_APP',
                          raw={'decoded': {'telemetry': 'not-a-dict'}, 'rxSnr': 'bad'}))
        assert db.fetch_node_telemetry('!g', hours='x') == []

    def test_legacy_text_rows(self, db):
        """Pre-3.15 rows stored raw_packet as plain JSON TEXT."""
        import json
        with db.lock:
            db.cursor.execute(
                'INSERT INTO packets (timestamp, from_id, to_id, port_name, payload, raw_packet, backend, device_id) '
                'VALUES (?,?,?,?,?,?,?,?)',
                (ts(hours=1), '!old', '^all', 'TELEMETRY_APP', '',
                 json.dumps(mt_telemetry(55, 3.9, 2.0, 0.5)), 'meshtastic', ''))
            db.conn.commit()
        points = db.fetch_node_telemetry('!old')
        assert points[0]['battery'] == 55
        got = db.fetch_packets_filtered(node_filter='!old')
        assert got[0]['battery_level'] == 55 and got[0]['raw_packet']['rxSnr'] == 3.5


class TestNodeSummary:

    def test_meshtastic_node(self, db):
        first = ts(days=5)
        db.log_packet(pkt(first, from_id='!a', port='NODEINFO_APP',
                          raw={'decoded': {'user': {'longName': 'Old', 'shortName': 'O'}}}))
        db.log_packet(pkt(ts(hours=5), from_id='!a', port='NODEINFO_APP',
                          raw={'decoded': {'user': {'longName': 'Alpha', 'shortName': 'A', 'hwModel': 'RAK4631',
                                                    'role': 'ROUTER', 'publicKey': 'k', 'raw': 'junk'}}}))
        db.log_packet(pkt(ts(hours=4), from_id='!a', port='POSITION_APP',
                          raw={'decoded': {'position': {'latitudeI': 505376173, 'longitudeI': -36139296,
                                                        'altitude': 47}}}))
        last = ts(minutes=1)
        db.log_packet(pkt(last, from_id='!a', port='TELEMETRY_APP', raw=mt_telemetry(1, 1, 1, 1)))
        db.log_packet(pkt(ts(minutes=2), from_id='!zzz', port='TELEMETRY_APP'))
        s = db.fetch_node_summary('!a')
        assert s['first_seen'] == first and s['last_seen'] == last
        assert s['packets_24h'] == 3
        assert s['port_counts'] == {'NODEINFO_APP': 1, 'POSITION_APP': 1, 'TELEMETRY_APP': 1}
        assert s['last_position']['lat'] == pytest.approx(50.5376173)
        assert s['last_position']['lon'] == pytest.approx(-3.6139296)
        assert s['last_position']['alt'] == 47
        info = s['last_nodeinfo']
        assert info['name'] == 'Alpha' and info['short_name'] == 'A'
        assert info['hw_model'] == 'RAK4631' and info['role'] == 'ROUTER'
        assert info['backend'] == 'meshtastic' and 'raw' not in info['raw']

    def test_meshcore_node_position_from_advert(self, db):
        db.log_packet(pkt(ts(hours=1), from_id='mc:35c09d5db4b4', port='NODEINFO', backend='meshcore',
                          raw={'adv_name': 'Cardputer', 'adv_key': '35c09d5db4b4ff', 'adv_type': 1,
                               'adv_lat': 51.542497, 'adv_lon': -3.57737}))
        s = db.fetch_node_summary('mc:35c09d5db4b4')
        assert s['last_nodeinfo']['name'] == 'Cardputer'
        assert s['last_nodeinfo']['public_key'] == '35c09d5db4b4ff'
        assert s['last_nodeinfo']['backend'] == 'meshcore'
        assert s['last_position'] == {'lat': 51.542497, 'lon': -3.57737, 'alt': None,
                                      'ts': s['last_nodeinfo']['ts']}

    def test_zero_position_ignored(self, db):
        db.log_packet(pkt(ts(hours=1), from_id='!z', port='POSITION_APP',
                          raw={'decoded': {'position': {'latitude': 0.0, 'longitude': 0.0}}}))
        assert db.fetch_node_summary('!z')['last_position'] is None

    def test_unknown_node(self, db):
        s = db.fetch_node_summary('!nobody')
        assert s == {'first_seen': None, 'last_seen': None, 'packets_24h': 0,
                     'port_counts': {}, 'last_position': None, 'last_nodeinfo': None}


def test_raw_packet_roundtrip_through_prune(db):
    """Compressed rows written before a prune still decode after it."""
    db.log_packet(pkt(ts(days=1), from_id='!a', raw={'k': 'v' * 500}))
    db.log_packet(pkt(ts(days=90), from_id='!a'))
    db.prune_packets(30, pause_s=0)
    rows = db.fetch_packets()
    assert len(rows) == 1 and len(rows[0]) == 8
    assert decode_raw_packet(rows[0][5]) == {'k': 'v' * 500}


class TestNetworkHealthCountsNodesNotPlaceholders:
    def test_overheard_traffic_is_traffic_but_not_a_node(self, db):
        for i in range(9):
            db.log_packet(pkt(ts(minutes=i + 1), from_id='mc:mesh', port='ROUTING', backend='meshcore'))
        for i in range(3):
            db.log_packet(pkt(ts(minutes=i + 1), from_id='mc:aaaaaaaaaaaa', port='NODEINFO', backend='meshcore'))
        db.log_packet(pkt(ts(minutes=2), from_id='!aaaa0001', port='POSITION_APP'))
        health = db.fetch_network_health()
        assert health['packets_last_hour'] == 13
        assert health['nodes_last_hour'] == 2
        assert (health['busiest_node'], health['busiest_count']) == ('mc:aaaaaaaaaaaa', 3)

    def test_only_placeholder_traffic_names_no_busiest_node(self, db):
        db.log_packet(pkt(ts(minutes=1), from_id='mc:mesh', port='ROUTING', backend='meshcore'))
        health = db.fetch_network_health()
        assert health['busiest_node'] is None and health['nodes_last_hour'] == 0 and health['packets_last_hour'] == 1


class TestNameLookup:
    def test_newest_announcement_wins(self, db):
        db.log_packet(pkt(ts(minutes=9), from_id='mc:aaaaaaaaaaaa', port='NODEINFO', backend='meshcore',
                          raw={'adv_name': 'Old Name'}))
        db.log_packet(pkt(ts(minutes=3), from_id='mc:aaaaaaaaaaaa', port='NODEINFO', backend='meshcore',
                          raw={'adv_name': 'New Name'}))
        db.log_packet(pkt(ts(minutes=2), from_id='!aaaa0001', port='NODEINFO_APP',
                          raw={'decoded': {'user': {'longName': 'Hill Node'}}}))
        assert db.lookup_node_name('mc:aaaaaaaaaaaa') == 'New Name'
        assert db.lookup_node_name('!aaaa0001') == 'Hill Node'
        assert db.lookup_node_name('!never-heard') == '!never-heard'

    def test_a_placeholder_is_answered_without_a_query(self, db, monkeypatch):
        for i in range(5):
            db.log_packet(pkt(ts(minutes=i + 1), from_id='mc:mesh', port='ROUTING', backend='meshcore'))

        def no_query():
            raise AssertionError('the database was read')
        monkeypatch.setattr(db, '_reader', no_query)
        assert db.lookup_node_name('mc:mesh') == 'mc:mesh'
        assert db.lookup_node_name('broadcast') == 'broadcast'

    def test_a_busy_sender_with_no_announcement_is_not_walked(self, db):
        """The lookup must go straight to the node's announcements, not through
        every packet the node ever sent."""
        for i in range(200):
            db.log_packet(pkt(ts(minutes=i + 1), from_id='!busy0001', port='POSITION_APP'))
        with db._reader() as cur:
            cur.execute("EXPLAIN QUERY PLAN SELECT raw_packet, backend FROM ("
                        "SELECT * FROM (SELECT raw_packet, backend, timestamp FROM packets "
                        "WHERE port_name = ? AND from_id = ? ORDER BY timestamp DESC LIMIT 1) UNION ALL "
                        "SELECT * FROM (SELECT raw_packet, backend, timestamp FROM packets "
                        "WHERE port_name = ? AND from_id = ? ORDER BY timestamp DESC LIMIT 1)) "
                        "ORDER BY timestamp DESC LIMIT 1", ('NODEINFO_APP', '!busy0001', 'NODEINFO', '!busy0001'))
            walks = [r[3] for r in cur.fetchall() if 'packets' in r[3]]
        assert len(walks) == 2 and all('idx_packets_port_from_ts (port_name=? AND from_id=?)' in w for w in walks), walks
        assert db.lookup_node_name('!busy0001') == '!busy0001'

