"""Cross-worker rate + concurrency limits for the egress relay (Redis).

Limits are protective plumbing, not the security boundary (that's the JWT +
grant checks) — so an unreachable Redis fails OPEN with a warning rather than
taking every connector down with it.

Two kinds: each grant's own budget (``acquire_slot``); and, for a vendor
account the whole deployment shares (``shared_key_account``), each user's
calls in flight and the deployment's calls a minute on that key
(``shared_key_slot``). Over a concurrency limit, or the shared minute, a call
waits for a while before it is refused, since a script's burst (a thread pool
of tool calls) is meant to slow down, not fail. Both waits share one
allowance, ``SLOT_WAIT_S`` from the request's start, which the route adds to
the call's own clock. A grant's own minute is refused at once: a wait for the
next minute would outlast the call.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass

from harness.config.core import MAX_RELAY_TIMEOUT_S
from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.relay_jwt import LANE_PAGE
from src.utils.cache.slot_guard import (
    SlotAdmission,
    acquire_slot_member,
    extend_slot_member,
    release_slot_member,
)

logger = logging.getLogger(__name__)

# Per-grant budgets, deliberately generous — a single agent turn fans out at
# most a handful of concurrent tool calls.
RATE_LIMIT_RPM = 120
CONCURRENCY_LIMIT = 4

#: A lane's own budget on a grant, counted apart from the agent's above:
#: requests a minute, and in flight. One tool call from a page opens a session
#: of its own, so it is two to four requests.
LANE_BUDGETS: dict[str, tuple[int, int]] = {LANE_PAGE: (90, 2)}

#: The longest a request waits for its slots (a grant's, then a shared
#: key's), counted from its start, before it is refused as limited. The
#: route gives the call its whole clock after the wait.
SLOT_WAIT_S = 20.0
# Between tries while waiting: each try is one pipelined Redis round trip, so
# a waiting call costs a few a second; jittered so calls refused together do
# not all try again in the same instant.
_SLOT_POLL_S = (0.2, 0.4)

# The rate bucket is a fixed-minute counter; its TTL only has to outlive the
# minute it counts. The concurrency window is a reap horizon for slots whose
# holder died, so it must exceed what a call holds its grant's slot for: the
# relay's 55s wall clock plus a shared key's wait after the slot is taken
# (``SLOT_WAIT_S``). A call that runs under a built-in's longer limit moves
# its own slot on by the difference (``HeldSlot.outlast``), so the key lives
# long enough for the longest limit; the TTL only collects a key nobody uses.
_RATE_KEY_TTL = 120
_CONC_STALE_AFTER = 120
_CONC_KEY_TTL = _CONC_STALE_AFTER + MAX_RELAY_TIMEOUT_S


# Strong references to the releases ``_take_member`` leaves running, so the
# loop does not collect one mid-flight. Never read by a request.
_orphan_releases: set[asyncio.Task] = set()


def _release_orphan(redis, key: str, attempt: asyncio.Task) -> None:
    if attempt.cancelled() or attempt.exception() is not None:
        return
    admitted = attempt.result()
    if not admitted.allowed:
        return
    release = asyncio.ensure_future(release_slot_member(redis, key, admitted.slot_id))
    _orphan_releases.add(release)
    release.add_done_callback(_forget_release)


def _forget_release(release: asyncio.Task) -> None:
    _orphan_releases.discard(release)
    if not release.cancelled() and release.exception() is not None:
        logger.warning("[egress_limits] an orphaned slot release failed; it is reaped")


async def _take_member(redis, key: str, **kwargs) -> SlotAdmission:
    """``acquire_slot_member``, safe to cancel: Redis may add the member
    before the reply reaches a caller that is gone, and only the reply names
    it. So the try runs on to its end, and a member it took for a cancelled
    caller is released then, not left until it is reaped."""
    attempt = asyncio.ensure_future(acquire_slot_member(redis, key, **kwargs))
    try:
        return await asyncio.shield(attempt)
    except asyncio.CancelledError:
        attempt.add_done_callback(lambda done: _release_orphan(redis, key, done))
        raise


class RelayLimited(RelayRejection):
    """A budget rejection: 429 with the vendor-agnostic backoff hint."""

    def __init__(self, kind: str, detail: str | None = None):
        self.kind = kind  # "rate" | "concurrency"
        super().__init__(
            429,
            RelayError(f"limited_{kind}"),
            detail or f"relay limit: {kind}",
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
async def acquire_slot(grant_id: str, *, budget_s: float = 0.0, lane: str | None = None):
    """Hold one concurrency slot for the duration of a relayed request. With
    every slot taken the request waits for one, polling cheaply, at most
    ``SLOT_WAIT_S`` or ``budget_s``, whichever is less (none by default), then
    is refused as limited. It waits before the grant read, so a waiting
    request costs no database or key work. ``lane`` spends that lane's own
    budget on the grant (``LANE_BUDGETS``) rather than the agent's."""
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if not (cache.enabled and cache.client):
        logger.warning("[egress_limits] Redis unavailable; limits fail open")
        yield HeldSlot()
        return
    redis = cache.client

    per_minute, in_flight = RATE_LIMIT_RPM, CONCURRENCY_LIMIT
    spender = grant_id
    if lane is not None:
        per_minute, in_flight = LANE_BUDGETS[lane]
        spender = f"{grant_id}:{lane}"
    minute = int(time.time() // 60)
    rate_key = f"egress:rate:{spender}:{minute}"
    conc_key = f"egress:conc:{spender}"

    try:
        async with redis.pipeline(transaction=True) as pipe:
            pipe.incr(rate_key)
            pipe.expire(rate_key, _RATE_KEY_TTL)
            count, _ = await pipe.execute()
    except Exception:
        logger.warning("[egress_limits] rate check failed; failing open", exc_info=True)
        yield HeldSlot()
        return
    if int(count) > per_minute:
        raise RelayLimited("rate")

    deadline = time.monotonic() + max(0.0, min(SLOT_WAIT_S, budget_s))
    while True:
        try:
            admitted = await _take_member(
                redis,
                conc_key,
                limit=in_flight,
                stale_after=_CONC_STALE_AFTER,
                ttl=_CONC_KEY_TTL,
            )
        except Exception:
            logger.warning(
                "[egress_limits] concurrency check failed; failing open", exc_info=True
            )
            yield HeldSlot()
            return
        if admitted.allowed:
            break
        pause = random.uniform(*_SLOT_POLL_S)
        if time.monotonic() + pause > deadline:
            raise RelayLimited("concurrency")
        await asyncio.sleep(pause)
    try:
        yield HeldSlot(redis, conc_key, admitted)
    finally:
        try:
            await release_slot_member(redis, conc_key, admitted.slot_id)
        except Exception:
            logger.warning(
                "[egress_limits] slot release failed for %s", grant_id
            )


# A slot whose holder died is reaped after this, which outlasts the longest
# call a built-in may run, counted from when the slot is taken (after the
# wait), with a minute to spare.
_SHARED_CONC_STALE_AFTER = int(MAX_RELAY_TIMEOUT_S) + 60
# The window the deployment's rate counts: each call is a member for this
# long, so the key is a sliding minute. A call is released from it only when
# it ends before it is sent (``SharedSlot.unspend``).
_SHARED_RATE_WINDOW_S = 60


@dataclass(frozen=True)
class SharedKeyLimits:
    """What one vendor key the whole deployment shares may carry: every
    user's calls go out on it, so one user's burst can use up the vendor's
    rate limit for all of them, and every user's calls together can use up
    the account's. Fairness, not money: each user's credits still bound what
    they spend."""

    #: The vendor the key belongs to, which names its Redis keys.
    vendor: str
    #: Calls one user may have in flight at once on the key.
    per_user_in_flight: int = 8
    #: Calls the whole deployment may start on the key in any minute.
    per_minute: int = 300


class SharedSlot:
    """A paid call's place on a shared key: its user's slot, released when
    the call ends, and its place in the deployment's minute, which stays
    since the vendor counts every call it is sent. Empty for a call with no
    shared limits, or when they failed open."""

    def __init__(self, redis=None, rate_key: str = "", rate_id: str | None = None) -> None:
        self._redis = redis
        self._rate_key = rate_key
        self._rate_id = rate_id

    async def unspend(self) -> None:
        """Give back the call's place in the deployment's minute, for a call
        refused or lost before it was sent: the vendor never saw it, so a run
        of refusals or failed connects does not rate-limit the calls that can
        pay. Once only. Fails open: a place kept only ages out with the
        minute."""
        rate_id, self._rate_id = self._rate_id, None
        if self._redis is None or rate_id is None:
            return
        try:
            await release_slot_member(self._redis, self._rate_key, rate_id)
        except Exception:
            logger.warning("[egress_limits] could not give back a place in %s", self._rate_key)


async def _try_shared(redis, limits: SharedKeyLimits, conc_key: str, rate_key: str):
    """One try: the user's slot, then the deployment's minute. Returns
    ``(slot id, place id, None)`` when both are had, else ``(None, None, the
    limit hit)``. The user's slot is given back when the minute is full, so
    a waiting call holds nothing."""
    conc = await _take_member(
        redis,
        conc_key,
        limit=limits.per_user_in_flight,
        stale_after=_SHARED_CONC_STALE_AFTER,
    )
    if not conc.allowed:
        return None, None, "concurrency"
    try:
        rate = await _take_member(
            redis, rate_key, limit=limits.per_minute, stale_after=_SHARED_RATE_WINDOW_S
        )
    except BaseException:
        await asyncio.shield(release_slot_member(redis, conc_key, conc.slot_id))
        raise
    if not rate.allowed:
        await asyncio.shield(release_slot_member(redis, conc_key, conc.slot_id))
        return None, None, "rate"
    return conc.slot_id, rate.slot_id, None


@asynccontextmanager
async def shared_key_slot(limits: SharedKeyLimits, user_id: str, *, budget_s: float = SLOT_WAIT_S):
    """Hold one of ``user_id``'s in-flight slots on a shared vendor key, and
    one of the deployment's calls this minute, for a relayed paid call. Over
    a limit the call waits for a slot, polling cheaply, at most
    ``SLOT_WAIT_S`` or ``budget_s``, whichever is less, then is refused as
    limited with a ``Retry-After``. The user's slot is released however the
    block ends, and reaped after ``_SHARED_CONC_STALE_AFTER`` if its worker
    dies holding it. Fails open on Redis, with a warning."""
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if not (cache.enabled and cache.client):
        logger.warning("[egress_limits] Redis unavailable; %s shared-key limits fail open", limits.vendor)
        yield SharedSlot()
        return
    redis = cache.client
    conc_key = f"egress:shared:conc:{limits.vendor}:{user_id}"
    rate_key = f"egress:shared:rate:{limits.vendor}"
    deadline = time.monotonic() + max(0.0, min(SLOT_WAIT_S, budget_s))
    slot_id: str | None = None
    rate_id: str | None = None
    while True:
        try:
            slot_id, rate_id, hit = await _try_shared(redis, limits, conc_key, rate_key)
        except Exception:
            logger.warning(
                "[egress_limits] %s shared-key check failed; failing open",
                limits.vendor,
                exc_info=True,
            )
            break
        if slot_id is not None:
            break
        pause = random.uniform(*_SLOT_POLL_S)
        if time.monotonic() + pause > deadline:
            logger.info(
                "[egress_limits] %s shared-key %s limit held user %s past the wait",
                limits.vendor,
                hit,
                user_id,
            )
            raise RelayLimited(
                hit,
                "too many paid calls in flight for this user; retry shortly"
                if hit == "concurrency"
                else "this service's shared rate limit is reached; retry shortly",
            )
        await asyncio.sleep(pause)
    try:
        yield SharedSlot(redis, rate_key, rate_id) if slot_id is not None else SharedSlot()
    finally:
        if slot_id is not None:
            try:
                await release_slot_member(redis, conc_key, slot_id)
            except Exception:
                logger.warning(
                    "[egress_limits] could not release a %s shared-key slot; it is reaped",
                    limits.vendor,
                )
