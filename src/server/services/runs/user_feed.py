"""A run's own events on its user's feed: the start, a best-effort hint for
open tabs, and the settle, which rides the hook outbox (``user_feed`` jobs)
so a Redis failure is retried rather than lost."""

from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from src.server.contracts.notices import Notice
from src.server.ports.thread_lifecycle_feed import (
    SENDER_KEY,
    build_lifecycle_event,
    publish_user_event,
    publish_user_event_strict,
)

# The feed's one log name, so its log lines read together whatever publishes.
logger = logging.getLogger("src.server.services.thread_lifecycle_feed")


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
