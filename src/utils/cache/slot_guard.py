"""Cross-worker concurrency admission over a Redis ZSET of holder ids.

One member per in-flight holder, scored by admission time. Release is ZREM —
idempotent, so a retried release can never free a slot it does not hold (the
pathology of an INCR/DECR counter). A holder that dies without releasing is
reaped by score on the next admission, so a leak self-heals after
``stale_after`` even on a key a busy caller keeps alive.

Callers own their Redis handle. ``lease_slot`` is the fail-open policy for a
caller whose cap is protective, not a boundary; others issue the commands
themselves.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import uuid4

logger = logging.getLogger(__name__)

# Slots being given back for a cancelled admission, kept until they are.
_giving_back: set[asyncio.Task] = set()


@dataclass(frozen=True)
class SlotAdmission:
    """Outcome of one admission. ``current`` is the holder count after it."""

    allowed: bool
    current: int
    limit: int
    slot_id: str | None = None
    #: The member's score: when it was admitted.
    admitted_at: float = 0.0


async def acquire_slot_member(
    redis, key: str, *, limit: int, stale_after: int, ttl: int | None = None
) -> SlotAdmission:
    """Take a slot in ``key``, rolling our own member back when over ``limit``.

    ``stale_after`` is the reap horizon, so it must exceed the longest
    legitimate hold that is not moved on (``extend_slot_member``): a shorter
    window reaps live holders and hands out slots past the limit. ``ttl`` is
    the key's, ``stale_after`` unless given: a caller that moves a member on
    keeps the key at least as long as that member may live. It only ever
    lengthens the key's life, so an admission never cuts short a member
    another caller moved further on.
    """
    slot_id = str(uuid4())
    now = time.time()
    pipe = redis.pipeline()
    pipe.zremrangebyscore(key, "-inf", now - stale_after)
    pipe.zadd(key, {slot_id: now})
    pipe.zcard(key)
    # NX on the key just made, GT on one held longer than this admission needs.
    pipe.expire(key, ttl or stale_after, nx=True)
    pipe.expire(key, ttl or stale_after, gt=True)
    asked = asyncio.ensure_future(pipe.execute())
    try:
        current = int((await asyncio.shield(asked))[2])
        if current > limit:
            await redis.zrem(key, slot_id)
            return SlotAdmission(allowed=False, current=current - 1, limit=limit)
    except asyncio.CancelledError:
        # Nobody else knows this member: left there, it holds a slot until it
        # is reaped.
        task = asyncio.ensure_future(_give_back(redis, key, slot_id, asked))
        _giving_back.add(task)
        task.add_done_callback(_giving_back.discard)
        raise
    return SlotAdmission(
        allowed=True, current=current, limit=limit, slot_id=slot_id, admitted_at=now
    )


async def _give_back(redis, key: str, slot_id: str, asked: asyncio.Future) -> None:
    """Once the add is answered, so the removal can't overtake it."""
    try:
        await asyncio.gather(asked, return_exceptions=True)
        await redis.zrem(key, slot_id)
    except Exception as exc:  # noqa: BLE001 - reaped in the end
        logger.warning("Slot of a cancelled admission not given back: %s", exc)


async def slots_held(redis, keys: Sequence[str], *, stale_after: int) -> list[int]:
    """How many live holders each of ``keys`` has, in one round trip, for
    callers waiting their turn to look before they ask again. A refused
    admission counts itself until it rolls back, so asking on every look costs
    more and can turn away another caller while a slot is free."""
    after = f"({time.time() - stale_after}"
    pipe = redis.pipeline(transaction=False)
    for key in keys:
        pipe.zcount(key, after, "+inf")
    return await pipe.execute()


async def extend_slot_member(redis, key: str, slot_id: str, *, score: float) -> None:
    """Move a held member's score to ``score``, so it is reaped that much
    later. Only a member still there (``XX``): one already released or reaped
    is not added back."""
    await redis.zadd(key, {slot_id: score}, xx=True)


async def release_slot_member(redis, key: str, slot_id: str) -> None:
    await redis.zrem(key, slot_id)


async def renew_slot_member(redis, key: str, slot_id: str, *, stale_after: int) -> None:
    """Keep a live holder's slot: its score moves to now and the key's TTL
    restarts. It re-adds a member a reap or an expired key dropped, so a
    holder that outlived a Redis outage is counted again."""
    pipe = redis.pipeline()
    pipe.zadd(key, {slot_id: time.time()})
    pipe.expire(key, stale_after)
    await pipe.execute()


class SlotLease:
    """The slot ``lease_slot`` holds, or none when admission failed open."""

    def __init__(self, redis, key: str, stale_after: int, admission: SlotAdmission | None):
        self._redis = redis
        self._key = key
        self._stale_after = stale_after
        self._slot_id = admission.slot_id if admission else None
        #: False only when Redis counted ``limit`` holders already.
        self.allowed = admission is None or admission.allowed

    async def renew(self) -> None:
        """Keep the slot past the reap horizon (``renew_slot_member``). A
        failed renewal is logged and left: the slot is reaped early at worst."""
        if self._slot_id is None:
            return
        try:
            await renew_slot_member(
                self._redis, self._key, self._slot_id, stale_after=self._stale_after
            )
        except Exception:
            logger.debug("Slot renewal failed for %s", self._key, exc_info=True)


@asynccontextmanager
async def lease_slot(
    redis, key: str, *, limit: int, stale_after: int
) -> AsyncIterator[SlotLease]:
    """Take a slot in ``key`` for the block and release it on exit, however
    the block ends. Check ``allowed`` first: a refused lease holds nothing.

    Fails open: without Redis (``redis`` None) or on a Redis error the lease
    is allowed and holds no slot. A holder that outlives ``stale_after`` calls
    ``renew`` within it.
    """
    admission = None
    if redis is not None:
        try:
            admission = await acquire_slot_member(
                redis, key, limit=limit, stale_after=stale_after
            )
        except Exception:
            logger.warning("Slot cap for %s unavailable; failing open", key, exc_info=True)
    try:
        yield SlotLease(redis, key, stale_after, admission)
    finally:
        if admission is not None and admission.slot_id is not None:
            try:
                await release_slot_member(redis, key, admission.slot_id)
            except Exception:
                # Left to the reap horizon.
                logger.debug("Slot release failed for %s", key, exc_info=True)
