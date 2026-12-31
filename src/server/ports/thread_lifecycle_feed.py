"""User-scoped thread lifecycle events: the channels, the one event shape,
and the publish and subscribe every domain's own events go through.

One Redis channel per user (``user:events:{user_id}``) carries every thread's
lifecycle transitions to that user's open tabs. The channel is TRANSPORT, not
truth: ``run_settled`` rides the hook outbox (at-least-once, enqueued inside
the finalize transaction), and the feed endpoint's 30s DB reconcile backs it
up — every settle status is representable in the snapshot. The thread events
(title, pinned, subagents, deleted, archived, unarchived) are NOT: they have no snapshot
representation, so a dropped publish for those is repaired only by the
client's stream-cap reconnect, never by the reconcile.

``notification`` rides its own ``user_notification`` outbox job
(``services.notices``): a settle judged news, in the push's own words,
for the desktop app to show. It has no snapshot form either; a lost one is a
missed notice.

A pack's own events ride the same channel, typed ``<pack>.<name>``
(``build_pack_event``), and are as best-effort as the thread events.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from contextlib import asynccontextmanager
from dataclasses import asdict
from typing import Any, AsyncIterator, Dict, Optional

from src.server.contracts.notices import Notice, SettleNews
from src.server.contracts.pack_names import NAME_PART
from src.server.contracts.status import to_public
from src.server.database.conversation import thread_reach
from src.server.contracts.thread_lifecycle import interrupt_reason_for
from src.server.ports.workspace_status_pubsub import (
    ChannelWaitFn,
    subscribe_to_channel,
)
from src.utils.cache.redis_cache import get_cache_client

logger = logging.getLogger("src.server.services.thread_lifecycle_feed")

EVENT_VERSION = 1

# SSE event name the feed endpoint emits for every forwarded payload.
LIFECYCLE_EVENT = "thread_lifecycle"

#: On a shared workspace's run event: who sent the run, for each member's
#: feed connection to word it for its viewer; taken off before it is passed on.
SENDER_KEY = "sender"
#: On a shared workspace's event about a thread its starter keeps private:
#: that starter, the one member it is passed to; taken off before.
PRIVATE_TO_KEY = "private_to"
#: On a shared workspace's event about a thread: the workspace's access
#: revision when it was published, by which a feed connection that does not
#: reach the workspace knows whether that can have changed since it last
#: looked; taken off before it is passed on.
ACCESS_REVISION_KEY = "access_revision"
#: A thread was shared with its workspace or made private: passed to everyone
#: reaching the workspace, so a member with a now private thread open leaves it.
VISIBILITY_EVENT = "thread_visibility"


def user_events_channel(user_id: str) -> str:
    return f"user:events:{user_id}"


def shared_events_channel(org_id: str) -> str:
    """An organization's shared workspaces' events: every member's feed
    connection listens and passes on only those of the workspaces its
    account reaches at that moment (``services.shared_workspaces.feed``)."""
    return f"org:shared-events:{org_id}"


def build_lifecycle_event(
    *,
    type: str,
    thread_id: str,
    workspace_id: Optional[str] = None,
    run_id: Optional[str] = None,
    run_seq: Optional[int] = None,
    status: Optional[str] = None,
    interrupt_reason: Optional[str] = None,
    title: Optional[str] = None,
    pinned: Optional[bool] = None,
    updated_at: Optional[str] = None,
    last_seen_run_seq: Optional[int] = None,
    origin: Optional[str] = None,
    notification: Optional[Notice] = None,
) -> Dict[str, Any]:
    """The one wire shape (plan v6 §2.2). ``status`` is PUBLIC vocabulary.

    ``last_seen_run_seq`` is the seen pointer a settle carried over its run:
    a wakeup's check that ended without a reply and changed nothing, on a
    thread with nothing unseen before it. The client takes it as it takes
    any seen pointer, so the settle leaves no unseen dot.

    ``origin`` is where the run came from (``contracts.turn_kinds.run_origin``);
    ``notification`` is what a desktop shows of it, worded by the server.
    """
    event: Dict[str, Any] = {
        "v": EVENT_VERSION,
        "type": type,
        "thread_id": thread_id,
        "workspace_id": workspace_id,
        "run_id": run_id,
        "run_seq": run_seq,
        "status": status,
        "interrupt_reason": interrupt_reason_for(status or "", interrupt_reason),
    }
    if title is not None:
        event["title"] = title
    if pinned is not None:
        event["pinned"] = pinned
    if updated_at is not None:
        event["updated_at"] = updated_at
    if last_seen_run_seq is not None:
        event["last_seen_run_seq"] = last_seen_run_seq
    if origin is not None:
        event["origin"] = origin
    if notification is not None:
        event["notification"] = asdict(notification)
    return event


def build_pack_event(pack: str, name: str, fields: Mapping[str, Any]) -> Dict[str, Any]:
    """A pack's own event, typed ``<pack>.<name>``.

    No base type has a dot, so a pack's type never meets one of the base's,
    and a client that does not know the type ignores the event. The feed sets
    ``v`` and ``type``; the rest is the pack's.
    """
    for what, value in (("pack", pack), ("event", name)):
        if not isinstance(value, str) or not NAME_PART.fullmatch(value):
            raise ValueError(
                f"a feed event's {what} name is a lower-case identifier, not {value!r}"
            )
    reserved = sorted({"v", "type"} & set(fields))
    if reserved:
        raise ValueError(
            f"a pack's feed event cannot set {', '.join(reserved)}: the feed sets them"
        )
    return {"v": EVENT_VERSION, "type": f"{pack}.{name}", **fields}


def build_notification_event(
    *,
    thread_id: str,
    workspace_id: Optional[str],
    run_id: str,
    run_seq: Optional[int],
    status: str,
    interrupt_reason: Optional[str],
    news: SettleNews,
) -> Dict[str, Any]:
    """A settled run judged news (``services.notices.settle_news``), for a
    desktop to show, in the push's own words. ``status`` is the run's raw
    status; the event carries it public.

    The notice rides under ``notification``, as a start's does on
    ``run_started``: a top-level ``title`` is the thread's own on this feed.
    """
    return build_lifecycle_event(
        type="notification",
        thread_id=thread_id,
        workspace_id=workspace_id,
        run_id=run_id,
        run_seq=run_seq,
        status=to_public(status),
        interrupt_reason=interrupt_reason,
        origin=news.origin,
        notification=news.notice,
    )


async def publish_user_event_strict(
    user_id: Optional[str],
    event: Dict[str, Any],
    *,
    shared_org: Optional[str] = None,
) -> None:
    """Raising publisher — the outbox executor's transport.

    A Redis failure must SURFACE so the drainer's nack/backoff owns the retry;
    a swallowing publisher would ack-and-discard the settle event. Redis
    disabled by config is a clean no-op (nothing to retry into).

    ``shared_org`` names the organization of a shared workspace the event is
    about: it goes to that organization's channel instead of one person's.
    """
    cache = get_cache_client()
    if not cache.enabled or not cache.client:
        return
    route = await event_route(user_id, event, shared_org=shared_org)
    if route is not None:
        await cache.client.publish(route[0], json.dumps(route[1]))


async def event_route(
    user_id: Optional[str],
    event: Dict[str, Any],
    *,
    shared_org: Optional[str] = None,
    addressed: bool = False,
) -> Optional[tuple[str, Dict[str, Any]]]:
    """The channel an event goes out on, and the event as it goes there;
    None for one with nobody to tell. For a caller that publishes it inside
    a script of its own. ``addressed``: the caller read the thread's private
    starter itself and set ``PRIVATE_TO_KEY`` where it has one, so it is not
    read again."""
    if shared_org:
        return shared_events_channel(shared_org), (
            event if addressed else await _addressed(event)
        )
    if user_id:
        return user_events_channel(user_id), event
    return None


async def _addressed(event: Dict[str, Any]) -> Dict[str, Any]:
    """A shared workspace's event as its organization's feeds pass it on: one
    about a thread its starter keeps private names them (``PRIVATE_TO_KEY``),
    read once here rather than by every member's connection. A delete names
    them itself, since its row is gone by then. That read brings the
    workspace's access revision too, which spares the connections outside it
    a read of their reach each (``ACCESS_REVISION_KEY``)."""
    thread_id = event.get("thread_id")
    if (
        PRIVATE_TO_KEY in event
        or not isinstance(thread_id, str)
        or event.get("type") == VISIBILITY_EVENT
    ):
        return event
    starter, revision = await thread_reach.event_address(
        thread_id, event.get("workspace_id")
    )
    found = {PRIVATE_TO_KEY: starter, ACCESS_REVISION_KEY: revision}
    return event | {key: value for key, value in found.items() if value is not None}


async def publish_user_event(
    user_id: Optional[str],
    event: Dict[str, Any],
    *,
    shared_org: Optional[str] = None,
) -> None:
    """Best-effort publisher for advisory sites (start, title, delete)."""
    if not user_id and not shared_org:
        return
    try:
        await publish_user_event_strict(user_id, event, shared_org=shared_org)
    except Exception as exc:
        logger.debug(
            "user-feed publish failed (type=%s thread=%s): %s",
            event.get("type"),
            event.get("thread_id"),
            exc,
        )


# ---------------------------------------------------------------------------
# Subscription — the feed endpoint's transport
# ---------------------------------------------------------------------------

UserEventWaitFn = ChannelWaitFn


@asynccontextmanager
async def subscribe_to_user_events(
    user_id: str,
) -> AsyncIterator[Optional[UserEventWaitFn]]:
    """Subscribe to a user's event channel (see subscribe_to_channel)."""
    async with subscribe_to_channel(user_events_channel(user_id)) as wait:
        yield wait
