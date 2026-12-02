"""User-scoped thread lifecycle events: publish, subscribe, outbox executor.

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
"""

from __future__ import annotations

import json
import logging
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime
from typing import Any, AsyncIterator, Dict, Optional

from src.server.contracts.notices import Notice, SettleNews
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
    if shared_org:
        event = await _addressed(event)
        channel = shared_events_channel(shared_org)
    elif user_id:
        channel = user_events_channel(user_id)
    else:
        return
    await cache.client.publish(channel, json.dumps(event))


async def _addressed(event: Dict[str, Any]) -> Dict[str, Any]:
    """A shared workspace's event as its organization's feeds pass it on: one
    about a thread its starter keeps private names them (``PRIVATE_TO_KEY``),
    read once here rather than by every member's connection. A delete names
    them itself, since its row is gone by then."""
    thread_id = event.get("thread_id")
    if (
        PRIVATE_TO_KEY in event
        or not isinstance(thread_id, str)
        or event.get("type") == VISIBILITY_EVENT
    ):
        return event
    starter = await thread_reach.private_to(thread_id)
    return event if starter is None else {**event, PRIVATE_TO_KEY: starter}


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


async def publish_run_started(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    run_id: str,
    run_seq: Optional[int],
    origin: Optional[str] = None,
    notification: Optional[Notice] = None,
    shared_org: Optional[str] = None,
) -> None:
    """In a shared workspace the start goes to every member who reaches it,
    and a notice it carries only to its sender, on their own channel."""

    def started(notice: Optional[Notice]) -> Dict[str, Any]:
        return build_lifecycle_event(
            type="run_started",
            thread_id=thread_id,
            workspace_id=workspace_id,
            run_id=run_id,
            run_seq=run_seq,
            status="running",
            origin=origin,
            notification=notice,
        )

    if not shared_org:
        await publish_user_event(user_id, started(notification))
        return
    await publish_user_event(
        None, {**started(None), SENDER_KEY: user_id}, shared_org=shared_org
    )
    if notification is not None:
        await publish_user_event(user_id, started(notification))


async def publish_thread_title(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    title: str,
    updated_at: Optional[datetime | str] = None,
    shared_org: Optional[str] = None,
) -> None:
    """``updated_at`` is the title write's row timestamp — the event's version.

    Clients drop a title event not newer than their cached row, so a delayed
    generated-title event can't overwrite a manual rename that beat it.
    """
    await publish_user_event(
        user_id,
        build_lifecycle_event(
            type="thread_title",
            thread_id=thread_id,
            workspace_id=workspace_id,
            title=title,
            updated_at=(
                updated_at.isoformat()
                if isinstance(updated_at, datetime)
                else updated_at
            ),
        ),
        shared_org=shared_org,
    )


async def publish_thread_pinned(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    pinned: bool,
) -> None:
    """Pin hint: pin state lives only in list rows (the snapshot frame carries
    no ``is_pinned``, and unchanged frames are suppressed), so without an event
    other tabs never learn of a pin until an unrelated refetch."""
    await publish_user_event(
        user_id,
        build_lifecycle_event(
            type="thread_pinned",
            thread_id=thread_id,
            workspace_id=workspace_id,
            pinned=pinned,
        ),
    )


async def publish_thread_subagents(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    allowed: Optional[bool],
) -> None:
    """Subagent-switch hint: the switch lives only on the thread row, so a tab
    with the thread open learns of a flip made in another one only from this
    event or its next read of the thread."""
    event = build_lifecycle_event(
        type="thread_subagents", thread_id=thread_id, workspace_id=workspace_id
    )
    # Always present: null is the thread following the owner's default.
    event["subagents_allowed"] = allowed
    await publish_user_event(user_id, event)


async def publish_thread_tuning(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    reasoning_effort: Optional[str],
    fast_mode: Optional[bool],
) -> None:
    """Tuning hint: a thread's effort and fast mode live only on its row, so a
    tab with the thread open learns of a pick made in another one only from
    this event or its next read of the thread. A stale tab would otherwise
    send the level it still shows."""
    event = build_lifecycle_event(
        type="thread_tuning", thread_id=thread_id, workspace_id=workspace_id
    )
    # Always present: null is the thread following the user's Settings.
    event["reasoning_effort"] = reasoning_effort
    event["fast_mode"] = fast_mode
    await publish_user_event(user_id, event)


async def publish_thread_compacted(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    original_message_count: int,
    summary_text: str,
    shared_org: Optional[str] = None,
) -> None:
    """A summary written while the thread sat idle: no stream carries it, so
    a tab with the thread open learns of it only from this event or its next
    load, which would leave the old context showing as current meanwhile."""
    event = build_lifecycle_event(
        type="thread_compacted", thread_id=thread_id, workspace_id=workspace_id
    )
    event["original_message_count"] = original_message_count
    event["summary_text"] = summary_text
    await publish_user_event(user_id, event, shared_org=shared_org)


async def publish_thread_deleted(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    shared_org: Optional[str] = None,
    private_to: Optional[str] = None,
) -> None:
    event = build_lifecycle_event(
        type="thread_deleted",
        thread_id=thread_id,
        workspace_id=workspace_id,
    )
    if private_to is not None:
        event[PRIVATE_TO_KEY] = private_to
    await publish_user_event(user_id, event, shared_org=shared_org)


async def publish_thread_archived(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    shared_org: Optional[str] = None,
) -> None:
    """Prune hint: an archived thread leaves the snapshot's live/unseen sets.

    Advisory like every non-settle event — the archive's durable seen-stamp is
    what makes the row's later absence honest.
    """
    await publish_user_event(
        user_id,
        build_lifecycle_event(
            type="thread_archived",
            thread_id=thread_id,
            workspace_id=workspace_id,
        ),
        shared_org=shared_org,
    )


async def publish_thread_unarchived(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    shared_org: Optional[str] = None,
) -> None:
    """Reappearance hint: the row must leave other tabs' archived views and
    rejoin their live lists (via the refetch the event triggers)."""
    await publish_user_event(
        user_id,
        build_lifecycle_event(
            type="thread_unarchived",
            thread_id=thread_id,
            workspace_id=workspace_id,
        ),
        shared_org=shared_org,
    )


async def publish_automation_wait(
    *,
    user_id: Optional[str],
    thread_id: str,
    automation_execution_id: str,
    waiting: bool,
) -> None:
    """An automation firing joined (``waiting``) or left its thread's line.

    The one event that carries ``automation_execution_id``: a chat open on the
    thread shows or clears its notice for that firing rather than polling, and
    the skip it offers names it. Advisory like the other thread events: the
    chat reads the line again on load.
    """
    if waiting:
        event = build_lifecycle_event(type="automation_waiting", thread_id=thread_id)
    else:
        event = build_lifecycle_event(
            type="automation_waiting_ended", thread_id=thread_id
        )
    event["automation_execution_id"] = automation_execution_id
    await publish_user_event(user_id, event)


# ---------------------------------------------------------------------------
# Outbox executor — the strict run_settled path
# ---------------------------------------------------------------------------


async def _exec_user_feed(job: Dict[str, Any]) -> None:
    """Publish a settled run's lifecycle event from its outbox payload.

    Raises on transport failure (nack → backoff → dead at 5) — acceptable
    because the durable list fields remain the correctness backstop; the
    event is latency, not truth.
    """
    payload = job.get("payload") or {}
    user_id = payload.get("user_id")
    thread_id = payload.get("thread_id") or job.get("conversation_thread_id")
    if not user_id or not thread_id:
        # Malformed payload: ack (retrying can't repair it) — but leave a
        # trace, or enqueue-site bugs surface only as silently missing events.
        logger.warning(
            "user_feed outbox job missing user_id/thread_id — dropping "
            "(job=%s run_id=%s)",
            job.get("hook_outbox_id"),
            payload.get("run_id") or job.get("run_id"),
        )
        return
    shared_org = payload.get("shared_org_id")
    event = build_lifecycle_event(
        type="run_settled",
        thread_id=str(thread_id),
        workspace_id=payload.get("workspace_id"),
        run_id=str(payload.get("run_id") or job.get("run_id")),
        run_seq=payload.get("run_seq"),
        status=payload.get("status"),
        interrupt_reason=payload.get("interrupt_reason"),
        # A shared thread's seen pointer is each member's own, carried in
        # their rows; the next snapshot tells each member where theirs is.
        last_seen_run_seq=None if shared_org else payload.get("last_seen_run_seq"),
    )
    if shared_org:
        event[SENDER_KEY] = user_id
    await publish_user_event_strict(user_id, event, shared_org=shared_org)


def register_outbox_executors() -> None:
    """Bind the user_feed executor. Must run before the drainer starts."""
    from src.server.ports.outbox import register_hook_executor

    register_hook_executor("user_feed", _exec_user_feed)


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
