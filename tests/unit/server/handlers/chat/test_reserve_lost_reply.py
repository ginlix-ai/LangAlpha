"""``reserve`` when its script's reply is lost (a cancel or an error after
the EVAL went out), and ``precheck``, which answers what ``reserve`` would
without taking anything."""

from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest

from src.server.contracts import handoff_keys as keys
from src.server.services.report_back.handoff import reserve
from tests.unit.server.handlers.chat.redis_fakes import FakeCache, seed_dispatched

HOME, ANALYST, USER = "cos-1", "ptc-1", "u-1"


def _losing_reply(cache: FakeCache, exc: BaseException, *, ran: bool = True) -> None:
    """The reserve script runs (or not, ``ran=False``) and its reply is lost
    to ``exc``."""
    real = cache.client.eval

    async def eval(script, numkeys, *args):
        if script is reserve.RESERVE_LUA:
            if ran:
                await real(script, numkeys, *args)
            raise exc
        return await real(script, numkeys, *args)

    cache.client.eval = eval


async def _reserve(cache):
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        async with reserve.reserve(HOME, ANALYST, "ws-1", "fws-1", USER) as slot:
            slot.commit()
            return slot


@pytest.mark.asyncio
async def test_a_cancel_after_the_script_ran_undoes_a_fresh_reservation():
    cache = FakeCache()
    _losing_reply(cache, asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await _reserve(cache)

    assert keys.origin_key(ANALYST) not in cache.kv
    assert ANALYST not in cache.client.sets.get(keys.watch_key(HOME), set())
    assert ANALYST not in cache.client.sets.get(keys.user_pending_key(USER), set())


@pytest.mark.asyncio
async def test_a_cancel_after_the_script_ran_restores_the_origin_it_displaced():
    """A refresh of a pair already watched: the previous generation's origin
    comes back, and the memberships it owns stay."""
    cache = FakeCache()
    seed_dispatched(cache, HOME, [ANALYST], USER)
    cache.kv[keys.origin_key(ANALYST)]["dispatch_gen"] = "g-1"
    _losing_reply(cache, asyncio.CancelledError())

    with pytest.raises(asyncio.CancelledError):
        await _reserve(cache)

    origin = cache.kv[keys.origin_key(ANALYST)]
    assert origin["dispatch_gen"] == "g-1" and "prev_origin" not in origin
    assert ANALYST in cache.client.sets[keys.watch_key(HOME)]
    assert ANALYST in cache.client.sets[keys.user_pending_key(USER)]


@pytest.mark.asyncio
async def test_an_error_after_the_script_ran_undoes_it_and_reports_the_failure():
    cache = FakeCache()
    _losing_reply(cache, ConnectionError("reply lost"))

    slot = await _reserve(cache)

    assert slot.error == "dispatch_failed" and not slot.wired
    assert keys.origin_key(ANALYST) not in cache.kv
    assert ANALYST not in cache.client.sets.get(keys.watch_key(HOME), set())


@pytest.mark.asyncio
async def test_a_script_that_never_ran_leaves_the_pair_as_it_was():
    cache = FakeCache()
    seed_dispatched(cache, HOME, [ANALYST], USER)
    cache.kv[keys.origin_key(ANALYST)]["dispatch_gen"] = "g-1"
    _losing_reply(cache, asyncio.CancelledError(), ran=False)

    with pytest.raises(asyncio.CancelledError):
        await _reserve(cache)

    assert cache.kv[keys.origin_key(ANALYST)]["dispatch_gen"] == "g-1"
    assert ANALYST in cache.client.sets[keys.watch_key(HOME)]


# -- precheck --------------------------------------------------------------


async def _precheck(cache):
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        return await reserve.precheck(HOME, ANALYST, USER)


def _fill(cache, key: str, n: int, *, orphans: bool = False) -> None:
    for i in range(n):
        cache.client.sets.setdefault(key, set()).add(f"other-{i}")
        if not orphans:
            cache.kv[keys.origin_key(f"other-{i}")] = {"home_thread_id": HOME}


@pytest.mark.asyncio
async def test_precheck_on_a_free_pair_says_free_and_takes_nothing():
    cache = FakeCache()

    assert await _precheck(cache) == "free"
    assert cache.kv == {} and not any(cache.client.sets.values())


@pytest.mark.asyncio
async def test_precheck_on_a_pair_another_thread_watches_says_cross():
    cache = FakeCache()
    seed_dispatched(cache, "cos-2", [ANALYST], USER)

    assert await _precheck(cache) == "cross"


@pytest.mark.asyncio
async def test_precheck_on_a_pair_this_thread_watches_is_free_at_the_cap():
    cache = FakeCache()
    seed_dispatched(cache, HOME, [ANALYST], USER)
    _fill(cache, keys.watch_key(HOME), reserve.MAX_DISPATCH_PER_THREAD)

    assert await _precheck(cache) == "free"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("key", "limit", "cap"),
    [
        (keys.watch_key(HOME), reserve.MAX_DISPATCH_PER_THREAD, "cap_thread"),
        (keys.user_pending_key(USER), reserve.MAX_DISPATCH_PER_USER, "cap_user"),
    ],
)
async def test_precheck_over_a_cap_names_it(key, limit, cap):
    cache = FakeCache()
    _fill(cache, key, limit)

    assert await _precheck(cache) == cap


@pytest.mark.asyncio
async def test_precheck_reaps_members_whose_origin_is_gone_before_it_refuses():
    cache = FakeCache()
    _fill(cache, keys.watch_key(HOME), reserve.MAX_DISPATCH_PER_THREAD, orphans=True)

    assert await _precheck(cache) == "free"


@pytest.mark.asyncio
async def test_precheck_reads_a_set_as_a_reserve_landing_beside_it_leaves_it():
    """A reserve for this pair that fills the thread's set lands while the
    precheck reads: answered from one transaction, the set is read either
    before it (room) or after it (a member), never as full without the
    analyst. Read command by command, it was full and the send refused."""
    from tests.unit.server.handlers.chat.redis_fakes import FakeClient, FakePipeline

    cache = FakeCache()
    watch = keys.watch_key(HOME)
    _fill(cache, watch, reserve.MAX_DISPATCH_PER_THREAD - 1)
    # The transaction runs whole, on the same sets; a command read on its
    # own lets the rival reserve land right after it answers.
    atomic = FakeClient()
    atomic.sets = cache.client.sets
    cache.client.pipeline = lambda transaction=True: FakePipeline(atomic)
    one_by_one = cache.client.sismember

    async def sismember(key, member):
        answer = await one_by_one(key, member)
        cache.client.sets[watch].add(ANALYST)
        return answer

    cache.client.sismember = sismember

    assert await _precheck(cache) == "free"


@pytest.mark.asyncio
async def test_precheck_without_redis_or_on_a_failed_read_says_off():
    cache = FakeCache()
    cache.enabled = False
    assert await _precheck(cache) == "off"

    cache = FakeCache()

    async def broken(key):
        raise ConnectionError("down")

    cache.get_strict = broken
    assert await _precheck(cache) == "off"
