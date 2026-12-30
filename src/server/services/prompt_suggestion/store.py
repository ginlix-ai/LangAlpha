"""Where a suggestion waits for the composer: Redis, a week, one per thread and
person. Lost with Redis, it costs the person nothing."""

from __future__ import annotations

from typing import Any, TypedDict

from src.server.ports.thread_lifecycle_feed import build_lifecycle_event, publish_user_event
from src.utils.cache.redis_cache import get_cache_client

#: Long enough for someone back after a weekend; a newer run outdates it sooner.
OFFER_TTL_S = 7 * 24 * 3600
#: How long a thread goes without a whole-thread call after one that missed
#: the cache, or took too long to answer.
PAUSE_TTL_S = 24 * 3600


class Suggestion(TypedDict):
    #: The run it follows: a client offers it only while that is the thread's latest.
    run_id: str
    text: str


def suggestion_key(thread_id: str, user_id: str) -> str:
    return f"prompt_suggestion:{thread_id}:{user_id}"


def paused_key(thread_id: str) -> str:
    return f"prompt_suggestion:paused:{thread_id}"


async def read(thread_id: str, user_id: str) -> Suggestion | None:
    """What still follows the thread's latest run. A run started since makes
    it an answer to an older message."""
    from src.server.database.runs import lifecycle as tl_db

    kept: Any = await get_cache_client().get(suggestion_key(thread_id, user_id))
    if not isinstance(kept, dict) or not kept.get("run_id") or not kept.get("text"):
        return None
    if await tl_db.get_latest_run_id(thread_id) != kept["run_id"]:
        return None
    return {"run_id": str(kept["run_id"]), "text": str(kept["text"])}


async def offer(thread_id: str, user_id: str, suggestion: Suggestion) -> None:
    """Keep it for a tab opened later, and tell the open ones. To the person
    alone, in a shared workspace too: it is written in their voice."""
    await get_cache_client().set(suggestion_key(thread_id, user_id), dict(suggestion), ttl=OFFER_TTL_S)
    event = build_lifecycle_event(type="prompt_suggestion", thread_id=thread_id, run_id=suggestion["run_id"])
    event["text"] = suggestion["text"]
    await publish_user_event(user_id, event)


async def pause(thread_id: str) -> None:
    """A whole-thread call was paid for in vain: none again for a day."""
    await get_cache_client().set(paused_key(thread_id), 1, ttl=PAUSE_TTL_S)


async def paused(thread_id: str) -> bool:
    """Raises with Redis out, when no suggestion could be shown either."""
    return bool(await get_cache_client().get_strict(paused_key(thread_id)))
