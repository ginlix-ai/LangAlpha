"""Cross-worker rate + concurrency limits for the egress relay (Redis).

Limits are protective plumbing, not the security boundary (that's the JWT +
grant checks) — so an unreachable Redis fails OPEN with a warning rather than
taking every connector down with it.
"""

from __future__ import annotations

import logging
import time
from contextlib import asynccontextmanager

from harness.config.core import MAX_RELAY_TIMEOUT_S
from src.server.services.egress.errors import RelayError, RelayRejection
from src.utils.cache.slot_guard import (
    acquire_slot_member,
    extend_slot_member,
    release_slot_member,
)

logger = logging.getLogger(__name__)

# Per-grant budgets, deliberately generous — a single agent turn fans out at
# most a handful of concurrent tool calls.
RATE_LIMIT_RPM = 120
CONCURRENCY_LIMIT = 4

# The rate bucket is a fixed-minute counter; its TTL only has to outlive the
# minute it counts. The concurrency window is a reap horizon for slots whose
# holder died, so it must exceed the relay's 55s wall clock. A call that runs
# under a built-in's longer limit moves its own slot on by the difference
# (``HeldSlot.outlast``), so the key lives long enough for the longest limit;
# the TTL only collects a key nobody uses.
_RATE_KEY_TTL = 120
_CONC_STALE_AFTER = 120
_CONC_KEY_TTL = _CONC_STALE_AFTER + MAX_RELAY_TIMEOUT_S


class RelayLimited(RelayRejection):
    """A budget rejection: 429 with the vendor-agnostic backoff hint."""

    def __init__(self, kind: str):
        self.kind = kind  # "rate" | "concurrency"
        super().__init__(
            429,
            RelayError(f"limited_{kind}"),
            f"relay limit: {kind}",
            retry_after=5,
        )


class HeldSlot:
    """The concurrency slot a request holds, or none when the limits failed
    open (then there is nothing to move)."""

    def __init__(self, redis=None, key: str = "", admission=None) -> None:
        self._redis = redis
        self._key = key
        self._admission = admission

    async def outlast(self, extra_s: float) -> None:
        """Keep this slot ``extra_s`` past the reap horizon, for a call whose
        wall clock runs that much past the fixed one. Fails open like the
        rest: a slot reaped early only lets one call too many through."""
        if self._redis is None or self._admission is None or extra_s <= 0:
            return
        try:
            await extend_slot_member(
                self._redis,
                self._key,
                self._admission.slot_id,
                score=self._admission.admitted_at + extra_s,
            )
        except Exception:
            logger.warning(
                "[egress_limits] could not keep the slot for %s; failing open", self._key
            )


@asynccontextmanager
async def acquire_slot(grant_id: str):
    """Hold one concurrency slot for the duration of a relayed request."""
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if not (cache.enabled and cache.client):
        logger.warning("[egress_limits] Redis unavailable; limits fail open")
        yield HeldSlot()
        return
    redis = cache.client

    minute = int(time.time() // 60)
    rate_key = f"egress:rate:{grant_id}:{minute}"
    conc_key = f"egress:conc:{grant_id}"

    try:
        async with redis.pipeline(transaction=True) as pipe:
            pipe.incr(rate_key)
            pipe.expire(rate_key, _RATE_KEY_TTL)
            count, _ = await pipe.execute()
    except Exception:
        logger.warning("[egress_limits] rate check failed; failing open", exc_info=True)
        yield HeldSlot()
        return
    if int(count) > RATE_LIMIT_RPM:
        raise RelayLimited("rate")

    try:
        admitted = await acquire_slot_member(
            redis,
            conc_key,
            limit=CONCURRENCY_LIMIT,
            stale_after=_CONC_STALE_AFTER,
            ttl=_CONC_KEY_TTL,
        )
    except Exception:
        logger.warning(
            "[egress_limits] concurrency check failed; failing open", exc_info=True
        )
        yield HeldSlot()
        return

    if not admitted.allowed:
        raise RelayLimited("concurrency")
    try:
        yield HeldSlot(redis, conc_key, admitted)
    finally:
        try:
            await release_slot_member(redis, conc_key, admitted.slot_id)
        except Exception:
            logger.warning(
                "[egress_limits] slot release failed for %s", grant_id
            )
