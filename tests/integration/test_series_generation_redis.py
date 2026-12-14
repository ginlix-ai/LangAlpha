"""The bar series cache's generation script, against a real Redis.

``write_at_counters`` checks a series key's generation and write count,
moves them and writes the series beside them in one Lua call, whose
argument layout and TTLs a fake cache only imitates. Requires ``REDIS_URL``.
"""

from __future__ import annotations

import os
import uuid

import pytest
import pytest_asyncio

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def cache():
    redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    if not redis_url.startswith("redis://"):
        pytest.skip("REDIS_URL not set to a real Redis instance")
    from src.utils.cache.redis_cache import RedisCacheClient

    client = RedisCacheClient(url=redis_url, max_connections=4)
    try:
        await client.connect()
    except Exception as exc:
        pytest.skip(f"Redis is not reachable at REDIS_URL: {exc}")
    if not client.enabled or not client.client:
        pytest.skip("Redis client did not initialize")
    prefix = f"test-series-gen:{uuid.uuid4().hex}"
    yield client, prefix
    keys = [k async for k in client.client.scan_iter(match=f"{prefix}*")]
    if keys:
        await client.client.delete(*keys)
    await client.disconnect()


async def test_a_rebuild_moves_the_generation_in_the_write(cache):
    client, p = cache
    gen, seq, data, record = f"{p}:gen", f"{p}:seq", f"{p}:data", f"{p}:record"

    assert await client.write_at_counters(
        [(data, {"revision": 1}, 30), (record, {"basis": "a"}, 300)],
        counters=[(gen, 0, True), (seq, 0, True)], ttl=300,
    ) is True

    assert await client.mget([gen, seq, data, record]) == [1, 1, {"revision": 1}, {"basis": "a"}]
    assert 25 < await client.client.ttl(data) <= 30
    for key in (gen, seq, record):
        assert 295 < await client.client.ttl(key) <= 300


async def test_a_write_over_an_earlier_builds_series_moves_the_generation_past_it(cache):
    # The key held a series another build stored at revision 3: the
    # generation moves from 0 to 4 in the write.
    client, p = cache
    gen, seq, data = f"{p}:gen", f"{p}:seq", f"{p}:data"

    assert await client.write_at_counters(
        [(data, {"revision": 4}, 30)], counters=[(gen, 0, 4), (seq, 0, 1)], ttl=300,
    ) is True

    assert await client.mget([gen, seq, data]) == [4, 1, {"revision": 4}]


async def test_a_write_another_write_beat_lands_nothing(cache):
    client, p = cache
    gen, seq, data = f"{p}:gen", f"{p}:seq", f"{p}:data"
    await client.write_at_counters([(data, "first", 30)], counters=[(gen, 0, False), (seq, 0, True)], ttl=300)

    # Decided on the same generation before the first write landed: refused
    # whole, and neither counter moves.
    assert await client.write_at_counters(
        [(data, "stale", 30)], counters=[(gen, 0, True), (seq, 0, True)], ttl=300,
    ) is False
    assert await client.mget([gen, seq, data]) == [None, 1, "first"]


async def test_a_restamp_renews_the_record_without_writing_it(cache):
    client, p = cache
    gen, seq, data, record = f"{p}:gen", f"{p}:seq", f"{p}:data", f"{p}:record"
    await client.write_at_counters(
        [(data, "series", 30), (record, {"basis": "a"}, 60)], counters=[(gen, 0, False), (seq, 0, True)], ttl=60,
    )

    assert await client.write_at_counters(
        [(data, "restamped", 20)], counters=[(gen, 0, False), (seq, 1, True)], ttl=500, renew=(record,),
    ) is True

    assert await client.mget([data, record, seq]) == ["restamped", {"basis": "a"}, 2]
    assert 495 < await client.client.ttl(record) <= 500
    # Generation 0 is the absent counter: nothing creates it.
    assert await client.client.exists(gen) == 0


_BIG = 10**16  # seconds: EXPIRE overflows converting it to milliseconds


@pytest.mark.parametrize(
    "stored, expected, move, ttl, item_ttl",
    [
        # Counters INCRBY refuses: not digits, a float, a leading zero, signed.
        ("x", 1, True, 300, 30),
        ("0.0", 1, True, 300, 30),
        ("00", 0, True, 300, 30),
        ("01", 1, True, 300, 30),
        ("-1", 1, True, 300, 30),
        # One too long to compare exactly as a Lua number.
        ("9" * 16, 1, True, 300, 30),
        # A move backwards, and one past the longest count.
        (None, 1, -1, 300, 30),
        (None, 1, 10**15, 300, 30),
        # TTLs EXPIRE or SET refuse or overflow on, the counters' and an item's.
        (None, 1, True, _BIG, 30),
        (None, 1, True, 0, 30),
        (None, 1, True, -5, 30),
        (None, 1, True, 300, _BIG),
    ],
)
async def test_a_bad_input_changes_nothing(cache, stored, expected, move, ttl, item_ttl):
    # Every check runs before the script's first write, as Redis does not
    # undo a failed script's writes: the generation never moves without
    # the series written under it.
    client, p = cache
    gen, seq, data = f"{p}:gen", f"{p}:seq", f"{p}:data"
    await client.write_at_counters([(data, "first", 30)], counters=[(gen, 0, False), (seq, 0, True)], ttl=300)
    if stored is not None:
        await client.client.set(seq, stored)
    before = await client.client.mget([gen, seq, data])
    ttls = [await client.client.ttl(k) for k in (gen, seq, data)]

    assert await client.write_at_counters(
        [(data, "rebuilt", item_ttl)], counters=[(gen, 0, True), (seq, expected, move)], ttl=ttl,
    ) is None
    assert await client.client.mget([gen, seq, data]) == before
    assert [await client.client.ttl(k) for k in (gen, seq, data)] == ttls


async def test_the_longest_count_still_moves(cache):
    # A control for the table above: a count of fifteen digits, a TTL of
    # years, and a zero stored as "0" all write.
    client, p = cache
    gen, seq, data = f"{p}:gen", f"{p}:seq", f"{p}:data"
    await client.client.set(gen, "0")
    await client.client.set(seq, str(10**15 - 2))

    assert await client.write_at_counters(
        [(data, "rebuilt", 30)], counters=[(gen, 0, True), (seq, 10**15 - 2, True)], ttl=10 * 365 * 86400,
    ) is True
    assert await client.mget([gen, seq, data]) == [1, 10**15 - 1, "rebuilt"]
