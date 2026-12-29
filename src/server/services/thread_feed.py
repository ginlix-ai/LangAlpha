"""A thread's own changes on its user's feed: its title, pin, switches,
delete and archive.

None has a form in the feed's snapshot, so the reconcile never repairs a lost
one: a tab learns of it at its next read of the thread or its reconnect.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from src.server.ports.thread_lifecycle_feed import (
    PRIVATE_TO_KEY,
    build_lifecycle_event,
    publish_user_event,
)


async def publish_thread_title(
    *,
    user_id: Optional[str],
    thread_id: str,
    workspace_id: Optional[str],
    title: str,
    updated_at: Optional[datetime | str] = None,
    shared_org: Optional[str] = None,
    handle: Optional[str] = None,
) -> None:
    """``updated_at`` is the title write's row timestamp — the event's version.

    Clients drop a title event not newer than their cached row, so a delayed
    generated-title event can't overwrite a manual rename that beat it.

    ``handle`` is the thread's handle, where it has one. A client takes it
    whatever the version says: a handle only ever goes from none to a
    placeholder to words, never back, so the title call's event carries the
    handle even when a rename made its title stale.
    """
    event = build_lifecycle_event(
        type="thread_title",
        thread_id=thread_id,
        workspace_id=workspace_id,
        title=title,
        updated_at=(
            updated_at.isoformat()
            if isinstance(updated_at, datetime)
            else updated_at
        ),
    )
    if handle:
        event["handle"] = handle
    await publish_user_event(user_id, event, shared_org=shared_org)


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
    speed: Optional[str],
    llm_model: Optional[str] = None,
) -> None:
    """Tuning hint: a thread's effort and speed live only on its row, so a
    tab with the thread open learns of a pick made in another one only from
    this event or its next read of the thread. A stale tab would otherwise
    send the level it still shows."""
    event = build_lifecycle_event(
        type="thread_tuning", thread_id=thread_id, workspace_id=workspace_id
    )
    # Always present: null is the thread following the user's Settings.
    event["reasoning_effort"] = reasoning_effort
    event["speed"] = speed
    # The phone app's name for it, from before Flex.
    event["fast_mode"] = None if speed is None else speed == "fast"
    # A hand-off can move the model alone. Without the hint an open
    # composer could send its old model straight back on the next turn.
    if llm_model is not None:
        event["llm_model"] = llm_model
    await publish_user_event(user_id, event)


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
