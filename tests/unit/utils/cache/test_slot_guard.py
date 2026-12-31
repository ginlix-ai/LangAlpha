"""An admission cancelled while Redis is asked leaves no slot behind."""

from __future__ import annotations

import asyncio

import pytest

from src.utils.cache.slot_guard import acquire_slot_member


class _Redis:
    """Counts members, answering an admission only once ``answer`` is set. A
    command it was sent runs whether or not its caller still waits."""

    def __init__(self):
        self.members: set[str] = set()
        self.asked, self.answer = asyncio.Event(), asyncio.Event()

    def pipeline(self):
        return self

    def zremrangebyscore(self, *_):
        return self

    def zadd(self, _key, mapping):
        self._adding = set(mapping)
        return self

    def zcard(self, *_):
        return self

    def expire(self, *_, **__):
        return self

    async def execute(self):
        self.running = asyncio.ensure_future(self._run())
        return await asyncio.shield(self.running)

    async def _run(self):
        self.asked.set()
        await self.answer.wait()
        self.members |= self._adding
        return [0, 1, len(self.members), True, True]

    async def zrem(self, _key, member):
        self.members.discard(member)


@pytest.mark.asyncio
async def test_a_cancelled_admission_gives_its_slot_back_once_redis_has_added_it():
    redis = _Redis()
    asking = asyncio.create_task(acquire_slot_member(redis, "k", limit=1, stale_after=60))
    await redis.asked.wait()
    asking.cancel()
    # The caller is let go at once, before Redis answers.
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(asking, 1)
    redis.answer.set()
    await redis.running
    for _ in range(10):
        await asyncio.sleep(0)
    assert redis.members == set()

    admitted = await acquire_slot_member(redis, "k", limit=1, stale_after=60)
    assert admitted.allowed
