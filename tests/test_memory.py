"""The memory measures: a cap on allocator arenas and a periodic release.

They only do anything on Linux with glibc, so most of this drives them
through a stand-in C library.
"""

import sys
import threading

import pytest

from meshconsole import memory


class FakeLibc:
    def __init__(self, mallopt_result=1, trim_result=1):
        self.calls = []
        self.mallopt_result = mallopt_result
        self.trim_result = trim_result
        self.trimmed = threading.Event()

    def mallopt(self, param, value):
        self.calls.append(('mallopt', param, value))
        return self.mallopt_result

    def malloc_trim(self, pad):
        self.calls.append(('malloc_trim', pad))
        self.trimmed.set()
        return self.trim_result


@pytest.fixture
def libc(monkeypatch):
    fake = FakeLibc()
    monkeypatch.setattr(memory, '_libc_cache', [fake])
    monkeypatch.setattr(memory, '_arenas_limited', False)
    monkeypatch.delenv('MALLOC_ARENA_MAX', raising=False)
    monkeypatch.delenv('MESHCONSOLE_MEMORY_TUNING', raising=False)
    yield fake
    memory.stop()


@pytest.fixture
def no_libc(monkeypatch):
    monkeypatch.setattr(memory, '_libc_cache', [None])
    monkeypatch.setattr(memory, '_arenas_limited', False)
    monkeypatch.delenv('MESHCONSOLE_MEMORY_TUNING', raising=False)
    yield
    memory.stop()


class TestArenaCap:
    def test_caps_arenas_once(self, libc):
        assert memory.limit_arenas() is True
        assert memory.limit_arenas() is True
        assert libc.calls == [('mallopt', -8, memory.ARENAS)]       # M_ARENA_MAX, applied a single time

    def test_the_operators_own_setting_wins(self, libc, monkeypatch):
        monkeypatch.setenv('MALLOC_ARENA_MAX', '8')
        assert memory.limit_arenas() is False
        assert libc.calls == []

    def test_can_be_turned_off(self, libc, monkeypatch):
        monkeypatch.setenv('MESHCONSOLE_MEMORY_TUNING', '0')
        assert memory.limit_arenas() is False
        assert memory.start() is False
        assert libc.calls == [] and memory._trimmer is None

    def test_a_refusal_is_reported_not_raised(self, libc):
        libc.mallopt_result = 0
        assert memory.limit_arenas() is False

    def test_a_failing_call_never_stops_start_up(self, libc, monkeypatch):
        def boom(*a):
            raise OSError('no')
        monkeypatch.setattr(libc, 'mallopt', boom)
        monkeypatch.setattr(libc, 'malloc_trim', boom)
        assert memory.limit_arenas() is False
        assert memory.release_free_memory() is False


class TestRelease:
    def test_release_asks_the_allocator(self, libc):
        assert memory.release_free_memory() is True
        libc.trim_result = 0
        assert memory.release_free_memory() is False                 # nothing to give back
        assert libc.calls == [('malloc_trim', 0), ('malloc_trim', 0)]

    def test_start_runs_one_thread_however_often_it_is_called(self, libc):
        assert memory.start(interval=0.02) is True
        first = memory._trimmer
        assert memory.start(interval=0.02) is True
        assert memory._trimmer is first and first.daemon and first.name == 'memory-release'
        assert libc.trimmed.wait(2)
        assert ('mallopt', -8, memory.ARENAS) in libc.calls
        assert sum(t.name == 'memory-release' for t in threading.enumerate()) == 1
        memory.stop()
        assert not first.is_alive()

    def test_start_again_after_stop(self, libc):
        memory.start(interval=30)
        memory.stop()
        assert memory.start(interval=30) is True and memory._trimmer.is_alive()


class TestElsewhere:
    def test_nothing_happens_without_glibc(self, no_libc):
        assert memory.limit_arenas() is False
        assert memory.release_free_memory() is False
        assert memory.start() is False
        assert memory._trimmer is None

    @pytest.mark.skipif(sys.platform.startswith('linux'), reason='this platform has the calls')
    def test_other_platforms_are_detected(self, monkeypatch):
        monkeypatch.setattr(memory, '_libc_cache', [])
        assert memory._libc() is None

    @pytest.mark.skipif(not sys.platform.startswith('linux'), reason='needs Linux')
    def test_the_real_calls_work_here(self, monkeypatch):
        monkeypatch.setattr(memory, '_libc_cache', [])
        monkeypatch.delenv('MESHCONSOLE_MEMORY_TUNING', raising=False)
        if memory._libc() is None:
            pytest.skip('not glibc')
        assert isinstance(memory.release_free_memory(), bool)


class TestWiredIn:
    def test_the_orchestrator_applies_both(self):
        import inspect
        from meshconsole import core
        source = inspect.getsource(core.MeshtasticTool)
        assert 'memory.limit_arenas()' in inspect.getsource(core.MeshtasticTool.__init__)
        assert 'memory.start()' in inspect.getsource(core.MeshtasticTool.start_background)
        assert 'memory.start()' in inspect.getsource(core.MeshtasticTool.start_listening)
        assert source.count('memory.start()') == 2
