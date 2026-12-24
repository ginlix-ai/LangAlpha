"""Making a shared workspace's group chat, and its list.

A group chat is made by a member who may use bots there, while its
managers let members bring them (``member_bots``); once made it stays,
whatever either becomes, and everyone in the workspace reads and writes in
it. It is shared with the workspace from the start and never runs its
agent (``contracts.group_chat``). Its members learn of it on the
organization's feed, as of a thread shared with them.
"""

from __future__ import annotations

from collections import Counter
from typing import Any, Optional
from uuid import uuid4

from fastapi import HTTPException

from src.server.database import bot_seats as seats_db
from src.server.database.conversation import create_thread
from src.server.database.conversation.viewer_threads import group_chats_for_member
from src.server.database.workspace import get_workspace
from src.server.models.conversation import ThreadCreateResponse
from src.server.ports.thread_lifecycle_feed import (
    EVENT_VERSION,
    VISIBILITY_EVENT,
    publish_user_event,
)
from src.server.services import account
from src.server.services.bots import seats
from src.server.services.shared_workspaces import access

NOT_SHARED_WORKSPACE = "not_in_shared_workspace"


def _refuse(status: int, type_: str, message: str) -> HTTPException:
    return HTTPException(status_code=status, detail={"type": type_, "message": message})


async def _shared(caller: str, workspace_id: Optional[str]) -> access.Access:
    """The caller's access to the workspace, which must be shared."""
    workspace = await get_workspace(workspace_id) if workspace_id else None
    try:
        found = await access.workspace_access(workspace, caller)
    except (access.NoAccess, account.AccountSuspended):
        raise HTTPException(status_code=404, detail="Workspace not found") from None
    if not found.is_shared:
        raise _refuse(
            400, NOT_SHARED_WORKSPACE, "A group chat belongs to a shared workspace."
        )
    return found


async def create_group_chat(
    caller: str, workspace_id: Optional[str], title: str, *, platform: Optional[str] = None
) -> ThreadCreateResponse:
    """A new group chat titled ``title`` in a shared workspace the caller
    reaches. Refused for a workspace that is not shared (400), a person who
    may not use bots (403 ``bots_off``), and while the workspace's managers
    keep members' bots out (403 ``member_bots_off``)."""
    from src.server.services.thread_handles import issue_new

    found = await _shared(caller, workspace_id)
    if not await seats.may_act(caller):
        raise _refuse(
            403, "bots_off",
            "Group chats are made by people who use bots. Turn bots on in Settings first.",
        )
    if not found.shared.row.member_bots:
        seats.member_bots_off()
    title = " ".join(title.split())
    thread_id = str(uuid4())
    row = await create_thread(
        conversation_thread_id=thread_id,
        workspace_id=found.shared.workspace_id,
        current_status="completed",
        title=title,
        platform=platform,
        created_by=caller,
        group_chat=True,
    )
    await issue_new(thread_id, title)
    await publish_user_event(
        None,
        {
            "v": EVENT_VERSION,
            "type": VISIBILITY_EVENT,
            "thread_id": thread_id,
            "workspace_id": found.shared.workspace_id,
            "shared": True,
            "group_chat": True,
        },
        shared_org=found.org_id,
    )
    return ThreadCreateResponse(
        thread_id=thread_id,
        workspace_id=found.shared.workspace_id,
        title=title,
        group_chat=True,
        msg_type=row["msg_type"],
        subagents_allowed=row["subagents_allowed"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


async def _bot_counts(workspace_id: str) -> Counter:
    """How many bots were added to each chat, by the seats that count now. One
    on the whole workspace is in every chat, so it says nothing of any."""
    counted = await seats.counting(await seats_db.seats_on_workspace(workspace_id))
    return Counter(s["thread_id"] for s in counted if s["thread_id"] is not None)


async def list_group_chats(
    caller: str, workspace_id: str, *, limit: int, offset: int, archived: bool = False
) -> tuple[list[dict[str, Any]], int, dict[str, int]]:
    """The workspace's group chats as the caller sees them, newest activity
    first, each with its newest message and the caller's seen cursor; how
    many there are; and by chat, how many bots were added to it. None while
    the deployment has the feature off, as its chats' own routes answer 404
    then, and a list a client asks of it is not an error."""
    if not seats.may_read():
        return [], 0, {}
    found = await _shared(caller, workspace_id)
    rows, total = await group_chats_for_member(
        found.shared.workspace_id, caller, team_ids=found.team_ids,
        limit=limit, offset=offset, archived=archived,
    )
    if not rows:
        return rows, total, {}
    added = await _bot_counts(found.shared.workspace_id)
    ids = [str(r["conversation_thread_id"]) for r in rows]
    return rows, total, {t: added[t] for t in ids}
