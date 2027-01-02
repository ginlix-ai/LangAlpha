"""Paid data as a page the agent wrote reads it, with nobody watching.

Each call is priced, held and charged at the relay exactly as the agent's own
is (``egress/metering``). What is added here is what an unattended caller
needs: the user's leave, which carries the most the page may spend in a day;
and one purchase per refresh, however many tabs, reloads and loops ask.

The leave is read from the user's own settings on every call, never taken from
the browser, and the limit goes to the relay signed into the call's token,
where the hold is refused once the page's last 24 hours would pass it.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Any

from src.server.database.metered_vendor_calls import page_spent
from src.server.database.user import get_user_preferences
from src.server.services.egress.errors import RelayRejection
from src.server.services.egress.paid_balance import read_balance
from src.server.services.egress.platform_accounts import platform_accounts
from src.server.services.egress.relay_jwt import PageBudget
from src.server.services.metered_charges import PAGE_TAG_PREFIX, user_credits
from src.server.services.page_read_errors import ReadFailed
from src.utils.cache.redis_cache import get_cache_client

if TYPE_CHECKING:
    from harness.config.core import MCPServerConfig
    from src.server.services.egress.metering import Meter

logger = logging.getLogger(__name__)

#: How old an answer may be before a page's read buys it again: what the page
#: asked for, within these, and ``DEFAULT_AGE_S`` when it did not say.
MIN_AGE_S = 15 * 60
MAX_AGE_S = 24 * 3600
DEFAULT_AGE_S = 3600
#: The longest one paid call may take: the slowest built-in's own limit, and
#: the relay's settling after it.
CALL_TIMEOUT_S = 130.0
#: Outlasts the call and the one retry for a missing grant.
_LOCK_TTL_MS = int((2 * CALL_TIMEOUT_S + 20) * 1000)
#: How long a second reader waits for the first one's answer.
_WAIT_S = 20.0
_POLL_S = 0.25

#: Where the app keeps what each page is allowed (``useAppScopes.ts``), and how
#: it writes the daily limit among a page's grants.
_GRANTS_KEY = "app_scopes"
_LIMIT = re.compile(r"paid:([1-9]\d{0,5})")

# Purchases under way on this worker, held so one whose reader left still
# finishes and keeps its answer. Execution context only.
_buying: set[asyncio.Task] = set()


def meter_of(config: MCPServerConfig) -> Meter | None:
    """What prices a built-in's calls; None for one that charges nothing."""
    account = platform_accounts().get(config.auth or "")
    return account.meter if account is not None else None


def page_tag(page: str) -> str:
    return PAGE_TAG_PREFIX + hashlib.sha256(page.encode()).hexdigest()[:32]


async def budget_for(user_id: str, page: str | None, grant: str) -> PageBudget | None:
    """What the user lets ``page`` spend, when they allowed it ``grant`` (a
    tool of one connector, as the app writes it); None when they have not."""
    if not page:
        return None
    row = await get_user_preferences(user_id, cached=False)
    grants = ((row or {}).get("other_preference") or {}).get(_GRANTS_KEY)
    held = grants.get(page) if isinstance(grants, Mapping) else None
    if not isinstance(held, list) or grant not in held:
        return None
    limits = [int(m[1]) for g in held if isinstance(g, str) and (m := _LIMIT.fullmatch(g))]
    return PageBudget(page_tag(page), min(limits)) if limits else None


async def spent(user_id: str, page: str) -> float:
    """What ``page`` spent over the last 24 hours, in our credits."""
    return await page_spent(user_id, page_tag(page))


def bounded(meter: Meter, tool: str, arguments: Mapping[str, Any]) -> dict[str, Any]:
    """A page's arguments as they are sent: at a cost known first, or refused."""
    try:
        sent = meter.bounded(tool, arguments)
        if refusal := meter.refusal(tool, sent):
            raise refusal
    except RelayRejection as e:
        raise ReadFailed("refused", e.detail, sent=False) from e
    return sent


async def quote(
    user_id: str, meter: Meter, tool: str, arguments: Mapping[str, Any]
) -> float | None:
    """The most one such call should cost this user in our credits; None when
    only the vendor's catalog says, or their rate cannot be read now. Raises
    ``ReadFailed`` for one a page may not make."""
    sent = bounded(meter, tool, arguments)
    if not user_credits(meter, 1) > 0:
        # Not free: with no price set, the relay refuses every call.
        raise ReadFailed("unavailable", f"{meter.label} has no price set here, so it is not called")
    try:
        price = user_credits(meter, meter.estimate(tool, sent, {}))
        return price * (await read_balance(user_id)).rate
    except RelayRejection:
        return None


def max_age(every_s: float | None) -> float:
    return DEFAULT_AGE_S if every_s is None else min(MAX_AGE_S, max(MIN_AGE_S, every_s))


def _key(user_id: str, connector: str, tool: str, arguments: Mapping[str, Any]) -> str:
    asked = json.dumps([user_id, connector, tool, arguments], sort_keys=True, default=str)
    return f"page_paid:{hashlib.sha256(asked.encode()).hexdigest()}"


async def buy_once(
    user_id: str,
    connector: str,
    tool: str,
    arguments: Mapping[str, Any],
    *,
    age_s: float,
    buy: Callable[[], Awaitable[dict[str, Any]]],
) -> dict[str, Any]:
    """The answer to one paid call, bought only when the last is over ``age_s`` old.

    An answer is kept for ``MAX_AGE_S`` and served to any of the user's pages
    that asks the same, charged to the one that bought it. So a page that
    refreshes often never costs one that seldom does its copy, and a refresh
    that fails leaves the last answer where it was. The attempt is written down
    before the call goes out and cleared by its answer. One that ends any other
    way (cut short, too large, the worker gone) may have been charged, so
    nothing is bought again for ``MIN_AGE_S``. Without Redis nothing says what
    was already bought, so nothing is.
    """
    cache = get_cache_client()
    key = _key(user_id, connector, tool, arguments)
    tried, lock, token = f"{key}:tried", f"lock:{key}", uuid.uuid4().hex
    unavailable = ReadFailed("failed", "paid data cannot be read right now")

    async def read(at: str, max_age_s: float) -> dict[str, Any] | None:
        try:
            entry = await cache.get_strict(at)
        except Exception as e:
            raise unavailable from e
        fresh = isinstance(entry, dict) and time.time() - entry["at"] < max_age_s
        return entry if fresh else None

    deadline = time.monotonic() + _WAIT_S
    while True:
        if kept := await read(key, age_s):
            return kept["answer"]
        acquired = await cache.acquire_lock(lock, token, _LOCK_TTL_MS)
        if acquired is None:
            raise unavailable
        if acquired:
            break
        if time.monotonic() >= deadline:
            raise ReadFailed("rate", f"{tool} is still being read")
        await asyncio.sleep(_POLL_S)

    async def purchase() -> dict[str, Any]:
        try:
            # Another reader's may have landed between the look and the lock.
            if kept := await read(key, age_s):
                return kept["answer"]
            if last := await read(tried, MIN_AGE_S):
                raise ReadFailed(last["code"], last["message"])
            attempt = {"at": time.time(), "code": "failed", "message": f"{tool} gave no answer"}
            if not await cache.set(tried, attempt, ttl=MIN_AGE_S):
                raise unavailable
            try:
                answer = await buy()
            except ReadFailed as e:
                if e.sent:
                    await cache.set(tried, {**attempt, "code": e.code, "message": str(e)}, ttl=MIN_AGE_S)
                else:
                    await cache.delete(tried)
                raise
            if await cache.set(key, {"at": time.time(), "answer": answer}, ttl=MAX_AGE_S):
                await cache.delete(tried)
            return answer
        finally:
            await cache.release_lock(lock, token)

    task = asyncio.ensure_future(purchase())
    _buying.add(task)
    task.add_done_callback(_done)
    return await asyncio.shield(task)


def _done(task: asyncio.Task) -> None:
    _buying.discard(task)
    if not task.cancelled() and (e := task.exception()) is not None and not isinstance(e, ReadFailed):
        logger.error("[PAGE_READ] a paid read failed", exc_info=e)
