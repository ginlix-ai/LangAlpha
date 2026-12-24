"""What a user may spend on paid calls, as the relay's admission reads it.

The figure comes from the auth service (``usage_limits.paid_call_quota``),
which is one HTTP round trip per read. A script that fans out a hundred paid
calls would pay it a hundred times, so a successful read is kept in Redis and
serves admissions on any worker for ``FRESH_S`` from when it began. That is
safe because the balance is only the starting point: ``reserve`` subtracts the
ledger's live owed calls under the user's lock, and counts every call charged
since the figure was read (``read_at``) against it too, so a cached figure
never lets a call spend what another already did.

The read time is wall-clock seconds (``time.time()``) and travels with the
figure, so whichever worker admits the call counts the charges since the read
on whichever worker made it; ``reserve``'s margin covers the clock skew
between two hosts.

A second copy is kept ``LAST_GOOD_S`` for the auth service's outages: when a
read gets no verdict (a timeout, the service's own ``service_unavailable``),
a figure that recent is used instead, its read time counting every charge
since, rather than refusing every paid call for a blip. A denial is never
cached, and clears both copies, so the fallback never admits a user the
service has just refused. It also moves a counter that every read checks
before it writes, so a read that began before the denial and answers after
it cannot put a figure back. Without Redis every admission reads the
service.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException

from src.server.dependencies.usage_limits import PaidCallQuota, paid_call_quota
from src.server.services import platform_client
from src.server.services.egress.errors import RelayError, RelayRejection

logger = logging.getLogger(__name__)

#: How long a read serves admissions on every worker.
FRESH_S = 3
#: How old a read may be and still stand in for one the auth service could
#: not answer.
LAST_GOOD_S = 60
# The counter a denial moves: it outlives any read in flight, so a read that
# saw it before a denial never finds it expired back to what it saw.
_FENCE_TTL_S = 300

_UNAVAILABLE = "credit check unavailable"


@dataclass(frozen=True)
class Balance(PaidCallQuota):
    """What the auth service says a user may spend on paid calls
    (``PaidCallQuota``), and when it was read."""

    #: When the read began, in wall-clock seconds; None when nothing was read.
    read_at: float | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.read_at is not None and not (
            isinstance(self.read_at, (int, float))
            and not isinstance(self.read_at, bool)
            and math.isfinite(self.read_at)
        ):
            raise ValueError(f"read_at must be a finite number, not {self.read_at!r}")

    @property
    def allowed(self) -> float | None:
        """The balance with the ledger's owed calls added back, which is what
        ``reserve`` checks against after subtracting its own live sum of them:
        the platform's count is as of the read, the ledger's is current."""
        return None if self.spendable is None else self.spendable + self.owed


def quota_refusal(e: HTTPException) -> RelayRejection:
    """The relay's answer to a credit check that refused, carrying the auth
    service's own message. A 429 is a denial, and only a credit limit is the
    user being out of credits; the auth service's own outage (its
    ``service_unavailable``) and any non-429 are a check to retry."""
    detail = e.detail if isinstance(e.detail, Mapping) else {}
    kind = str(detail.get("type") or "")
    message = detail.get("message")
    message = message.strip() if isinstance(message, str) else ""
    if e.status_code != 429 or kind == "service_unavailable":
        retry = detail.get("retry_after")
        return RelayRejection(
            503,
            RelayError.CREDIT_CHECK_UNAVAILABLE,
            _UNAVAILABLE,
            retry_after=retry if isinstance(retry, int) and retry > 0 else 30,
        )
    if kind.endswith("credit_limit"):
        return RelayRejection(
            402,
            RelayError.CREDITS_EXHAUSTED,
            message or "the user has no credits left for paid calls",
        )
    # Any other denial (a failed payment, a surface the account leaves out) is
    # one the user has to clear, so the agent is told to tell them, with the
    # auth service's reason.
    return RelayRejection(
        402,
        RelayError.CREDITS_EXHAUSTED,
        message or f"the user's account refuses paid calls ({kind or 'denied'})",
    )


def _keys(user_id: str) -> tuple[str, str, str]:
    """The fresh read, the last good one, and the counter a denial moves."""
    return (
        f"egress:paid_balance:{user_id}",
        f"egress:paid_balance:last:{user_id}",
        f"egress:paid_balance:fence:{user_id}",
    )


def _cache():
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    return cache if cache.enabled and cache.client else None


def _stored(balance: Balance) -> dict[str, Any]:
    return {
        "spendable": balance.spendable,
        "owed": balance.owed,
        "rate": balance.rate,
        "read_at": balance.read_at,
    }


def _loaded(value: Any) -> Balance | None:
    """A stored read, or None for anything that does not read as one, which
    is then a miss."""
    if not isinstance(value, Mapping) or value.get("read_at") is None:
        return None
    try:
        return Balance(
            value.get("spendable"), value.get("owed"), value.get("rate"), value.get("read_at")
        )
    except ValueError:
        return None


async def read_balance(user_id: str, *, fresh: bool = False) -> Balance:
    """What ``user_id`` may spend on paid calls: a read at most ``FRESH_S``
    old, else the auth service's answer; with no platform, no limit. Raises
    the relay's refusal when the service denies, or gives no verdict and no
    read from the last ``LAST_GOOD_S`` stands in for it.

    ``fresh`` asks the auth service even when a cached read is fresh, and
    on no verdict raises at once, with no retry and no fall back to an older
    read: it is for a check only a read begun now can answer, whose caller
    has a read to stand on. Its answer is cached as any read's is."""
    if not platform_client.platform_gating_active():
        return Balance(None)
    cache = _cache()
    fresh_key, last_key, fence_key = _keys(user_id)
    # The counter as this read found it, None when it could not be read and
    # nothing this read learns is written.
    fence: int | None = None
    if cache is not None:
        try:
            stored, counted = await cache.mget([fresh_key, fence_key], strict=True)
        except Exception:  # noqa: BLE001 - read the service, write nothing
            logger.warning("[egress_meter] could not read the cached balance of %s", user_id)
        else:
            cached = _loaded(stored)
            # Fresh by when the read began, on whichever worker made it.
            if not fresh and cached is not None and time.time() - cached.read_at <= FRESH_S:
                return cached
            fence = counted if isinstance(counted, int) else 0
            if isinstance(counted, int):
                # Renewed past any read, so it cannot expire mid-read and come
                # back from a denial at the value seen here; gone already, a
                # denial may have recreated it, and nothing is written.
                try:
                    if not await cache.client.expire(fence_key, _FENCE_TTL_S):
                        fence = None
                except Exception:  # noqa: BLE001 - read the service, write nothing
                    fence = None
    # Before the read: a call charged after this instant may be missing from
    # the figure, so ``reserve`` counts it against the balance as well.
    read_at = time.time()
    try:
        quota = await paid_call_quota(user_id, retry=not fresh)
    except HTTPException as e:
        refusal = quota_refusal(e)
        if cache is None or (fresh and refusal.code is RelayError.CREDIT_CHECK_UNAVAILABLE):
            raise refusal from e
        if refusal.code is not RelayError.CREDIT_CHECK_UNAVAILABLE:
            try:
                await cache.bump(fence_key, _FENCE_TTL_S, also_delete=(fresh_key, last_key))
            except Exception:  # noqa: BLE001 - the refusal stands either way
                logger.warning(
                    "[egress_meter] could not clear the cached balance of %s", user_id
                )
            raise refusal from e
        last = _loaded(await cache.get(last_key))
        if last is None or time.time() - last.read_at > LAST_GOOD_S:
            raise refusal from e
        logger.warning(
            "[egress_meter] credit check gave no verdict for %s; using the read from %.0fs ago",
            user_id,
            time.time() - last.read_at,
        )
        return last
    if quota is None:
        return Balance(None)
    balance = Balance(quota.spendable, quota.owed, quota.rate, read_at)
    if cache is not None and fence is not None:
        stored = _stored(balance)
        # Fresh for ``FRESH_S`` from when the read began, not from when it
        # answered; the TTL only collects the key, in the whole seconds
        # Redis keeps.
        fresh_for = FRESH_S - (time.time() - read_at)
        writes = [(last_key, stored, LAST_GOOD_S)]
        if fresh_for > 0:
            writes.append((fresh_key, stored, math.ceil(fresh_for)))
        # Only while the counter reads as it did: a denial since then cleared
        # both copies, and this older figure must not put them back.
        await cache.set_many_fenced(writes, counter=(fence_key, fence, _FENCE_TTL_S))
    return balance
