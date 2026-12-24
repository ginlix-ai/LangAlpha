"""The Redis lease behind sandbox path writes: taken when it can be, never a wall."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.server.services import path_lock_coordination as coord


class _FakeCache:
    def __init__(self, answers):
        self.answers = list(answers)
        self.acquired: list[tuple[str, str, int]] = []
        self.released: list[tuple[str, str]] = []

    async def acquire_lock(self, key, token, ttl_ms):
        self.acquired.append((key, token, ttl_ms))
        return self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]

    async def release_lock(self, key, token):
        self.released.append((key, token))


class _StopClient:
    def __init__(self):
        self.set_calls = []
        self.eval_calls = []
        self.exists_result = 1
        self.renewed = asyncio.Event()

    async def set(self, *args, **kwargs):
        self.set_calls.append((args, kwargs))
        return True

    async def eval(self, *args):
        self.eval_calls.append(args)
        if args[0] == coord._RENEW_STOP_HEARTBEAT:
            self.renewed.set()
        return 1

    async def exists(self, key):
        return self.exists_result


class _StopCache:
    def __init__(self):
        self.client = _StopClient()


@pytest.mark.asyncio
async def test_a_held_lease_is_released_with_its_own_token():
    cache = _FakeCache([True])
    async with coord.redis_path_lease("sb", "/a", cache=cache):
        pass
    key, token, ttl = cache.acquired[0]
    assert key == coord.lease_key("sb", "/a")
    assert ttl == coord.LEASE_TTL_MS
    assert cache.released == [(key, token)]


@pytest.mark.asyncio
async def test_redis_down_proceeds_without_a_lease():
    cache = _FakeCache([None])
    async with coord.redis_path_lease("sb", "/a", cache=cache):
        pass
    assert len(cache.acquired) == 1
    assert cache.released == []


@pytest.mark.asyncio
async def test_a_contender_waits_for_the_holder():
    cache = _FakeCache([False, False, True])
    async with coord.redis_path_lease("sb", "/a", cache=cache, poll_interval_s=0):
        pass
    assert [a[0] for a in cache.acquired] == [coord.lease_key("sb", "/a")] * 3
    assert len(cache.released) == 1


@pytest.mark.asyncio
async def test_the_wait_is_bounded_and_fails_open():
    cache = _FakeCache([False])
    async with coord.redis_path_lease(
        "sb", "/a", cache=cache, wait_timeout_s=0.02, poll_interval_s=0.005
    ):
        pass
    assert cache.released == []


@pytest.mark.asyncio
async def test_release_survives_cancellation_of_the_holder():
    cache = _FakeCache([True])
    started = asyncio.Event()

    async def holder():
        async with coord.redis_path_lease("sb", "/a", cache=cache):
            started.set()
            await asyncio.sleep(10)

    task = asyncio.create_task(holder())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(cache.released) == 1


def test_the_key_hides_the_path_and_separates_scopes():
    a = coord.lease_key("sb-1", "/home/workspace/x.md")
    b = coord.lease_key("sb-2", "/home/workspace/x.md")
    assert a != b
    assert "/home" not in a


@pytest.mark.asyncio
async def test_stop_heartbeat_is_refreshed_and_released_with_its_token(monkeypatch):
    cache = _StopCache()
    block = asyncio.Event()
    sleeps = 0

    async def controlled_sleep(delay):
        nonlocal sleeps
        assert delay == coord.STOP_HEARTBEAT_REFRESH_S
        sleeps += 1
        if sleeps == 1:
            return
        await block.wait()

    monkeypatch.setattr(coord.asyncio, "sleep", controlled_sleep)
    async with coord.computer_stop_heartbeat("comp-1", max_hold_s=60, cache=cache):
        await cache.client.renewed.wait()

    assert cache.client.renewed.is_set()
    (set_args, set_kwargs) = cache.client.set_calls[0]
    assert set_args[0] == "computer:stop:comp-1"
    assert set_kwargs == {"ex": coord.STOP_HEARTBEAT_TTL_S}
    renew, release = cache.client.eval_calls[0], cache.client.eval_calls[-1]
    assert renew[0] == coord._RENEW_STOP_HEARTBEAT
    assert release[0] == coord._RELEASE_STOP_HEARTBEAT
    assert renew[3] == release[3]


@pytest.mark.asyncio
async def test_stop_heartbeat_lapses_past_its_bound(monkeypatch, caplog):
    """A stop hung on a call that ignores its cancel kept its heartbeat, and
    so kept the row out of recovery, for as long as it hung. Past its
    bound the heartbeat stops renewing, though the stop still runs."""
    cache = _StopCache()
    monkeypatch.setattr(coord, "STOP_HEARTBEAT_REFRESH_S", 0.01)
    async with coord.computer_stop_heartbeat("comp-1", max_hold_s=0.05, cache=cache):
        await asyncio.sleep(0.3)
        renews = [c for c in cache.client.eval_calls if c[0] == coord._RENEW_STOP_HEARTBEAT]
        assert renews, "renewed within its bound"
        await asyncio.sleep(0.1)
        assert [
            c for c in cache.client.eval_calls if c[0] == coord._RENEW_STOP_HEARTBEAT
        ] == renews, "no renew past its bound"
    assert "outlived its" in caplog.text
    assert cache.client.eval_calls[-1][0] == coord._RELEASE_STOP_HEARTBEAT


@pytest.mark.asyncio
async def test_stop_heartbeat_presence_reads_the_machine_key():
    cache = _StopCache()
    assert await coord.computer_stop_heartbeat_present("comp-1", cache=cache)
    cache.client.exists_result = 0
    assert not await coord.computer_stop_heartbeat_present("comp-1", cache=cache)


@pytest.mark.asyncio
async def test_unreadable_stop_heartbeat_is_unknown_not_live():
    cache = _StopCache()
    cache.client.exists = None
    assert await coord.computer_stop_heartbeat_present("comp-1", cache=cache) is None


class _KeyedClient:
    """A key store that honors NX and the token checks of renew and release."""

    def __init__(self):
        self.store: dict[str, str] = {}
        self.set_calls = []

    async def set(self, key, value, *, ex, nx=False):
        self.set_calls.append((key, nx))
        if nx and key in self.store:
            return None
        self.store[key] = value
        return True

    async def eval(self, script, _numkeys, key, token, *_args):
        if self.store.get(key) != token:
            return 0
        if script == coord._RELEASE_STOP_HEARTBEAT:
            del self.store[key]
        return 1


@pytest.mark.asyncio
async def test_an_exclusive_heartbeat_defers_to_the_live_holder(monkeypatch):
    """A correction has no claim of its own, so it never takes the key from a
    live stopper, and leaving does not delete or renew that stopper's key."""
    monkeypatch.setattr(coord, "STOP_HEARTBEAT_REFRESH_S", 0.01)
    cache = SimpleNamespace(client=_KeyedClient())
    key = coord.computer_stop_heartbeat_key("comp-1")
    async with coord.computer_stop_heartbeat(
        "comp-1", max_hold_s=60, cache=cache
    ) as stopper:
        holder = cache.client.store[key]
        renew = AsyncMock(wraps=cache.client.eval)
        async with coord.computer_stop_heartbeat(
            "comp-1", max_hold_s=60, exclusive=True, cache=cache
        ) as corrector:
            cache.client.eval = renew
            await asyncio.sleep(0.05)
        assert stopper is True
        assert corrector is False
        assert cache.client.store[key] == holder
        assert all(call.args[3] == holder for call in renew.await_args_list)
    assert key not in cache.client.store
    assert cache.client.set_calls == [(key, False), (key, True)]


@pytest.mark.asyncio
async def test_an_exclusive_heartbeat_holds_a_free_key_and_releases_it():
    cache = SimpleNamespace(client=_KeyedClient())
    key = coord.computer_stop_heartbeat_key("comp-1")
    async with coord.computer_stop_heartbeat(
        "comp-1", max_hold_s=60, exclusive=True, cache=cache
    ) as held:
        assert held is True
        assert key in cache.client.store
    assert key not in cache.client.store


@pytest.mark.asyncio
async def test_a_heartbeat_redis_cannot_create_is_unknown():
    client = _KeyedClient()
    client.set = AsyncMock(side_effect=ConnectionError("down"))
    async with coord.computer_stop_heartbeat(
        "comp-1", max_hold_s=60, exclusive=True, cache=SimpleNamespace(client=client)
    ) as held:
        assert held is None


class _RecoveringClient(_KeyedClient):
    """Redis that cannot answer the first ``down`` writes, then can."""

    def __init__(self, down: int):
        super().__init__()
        self.down = down

    async def set(self, key, value, *, ex, nx=False):
        if self.down:
            self.down -= 1
            raise ConnectionError("down")
        return await super().set(key, value, ex=ex, nx=nx)


@pytest.mark.asyncio
async def test_a_stop_whose_first_write_redis_missed_takes_the_key_once_it_can(
    monkeypatch,
):
    """Its backup goes on without a heartbeat; once Redis is back, a
    correction must find the stop's key, not an empty one."""
    monkeypatch.setattr(coord, "STOP_HEARTBEAT_REFRESH_S", 0.01)
    client = _RecoveringClient(down=2)
    key = coord.computer_stop_heartbeat_key("comp-1")
    async with coord.computer_stop_heartbeat(
        "comp-1", max_hold_s=60, cache=SimpleNamespace(client=client)
    ) as held:
        assert held is None
        await asyncio.sleep(0.1)
        assert key in client.store
        assert client.set_calls[0] == (key, True)
    assert key not in client.store


@pytest.mark.asyncio
async def test_a_stop_that_finds_its_key_taken_meanwhile_leaves_it(monkeypatch):
    """A correction may have taken the free key first; the stop never steals
    it, so two never work on the row at once."""
    monkeypatch.setattr(coord, "STOP_HEARTBEAT_REFRESH_S", 0.01)
    client = _RecoveringClient(down=1)
    key = coord.computer_stop_heartbeat_key("comp-1")
    async with coord.computer_stop_heartbeat(
        "comp-1", max_hold_s=60, cache=SimpleNamespace(client=client)
    ):
        client.store[key] = "corrector"
        await asyncio.sleep(0.05)
        assert client.store[key] == "corrector"
    assert client.store[key] == "corrector"


@pytest.mark.asyncio
async def test_a_correction_redis_missed_does_not_keep_trying(monkeypatch):
    """A correction stands back on the claim's age when Redis cannot answer,
    so it must not take the key later and hold the row."""
    monkeypatch.setattr(coord, "STOP_HEARTBEAT_REFRESH_S", 0.01)
    client = _RecoveringClient(down=1)
    key = coord.computer_stop_heartbeat_key("comp-1")
    async with coord.computer_stop_heartbeat(
        "comp-1", max_hold_s=60, exclusive=True, cache=SimpleNamespace(client=client)
    ) as held:
        assert held is None
        await asyncio.sleep(0.05)
        assert key not in client.store
