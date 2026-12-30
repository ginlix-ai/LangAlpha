"""Workspace bots: made in a shared workspace by the people it lets make
them, changed, reset, moved and deleted by its editors (``shared_rights``),
and each person's private chat with one, opened here.

A workspace bot is a ``bots`` row of reach ``workspace`` whose ``user_id`` is
its workspace's holder, so every per-owner read in ``services/bots/service.py``
works on it given the holder, and it runs where every thread of the
workspace runs: on its computer, in its folder, with its memory. It has a
private chat with each person who opened one, a private thread of theirs
there, and a conversation for each group chat it was called in, made by the
first call (``database/shared_bots.py``); none before that. What its editors
do to it is in the organization's activity log.

Every refusal is an ``HTTPException`` whose ``detail`` carries ``type`` and
``message``.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any, NoReturn, Optional

from fastapi import HTTPException

from src.server.database import bots as bots_db
from src.server.database import pool
from src.server.database import shared_bots as db
from src.server.database import shared_workspaces as shared_db
from src.server.database import workspace_bot_calls as calls_db
from src.server.database.conversation import create_thread
from src.server.database.conversation.threads_write import BotConversation
from src.server.models.bot import BotUpdateIn
from src.server.models.workspace_bot import WorkspaceBotCreateIn, WorkspaceBotUpdateIn
from src.server.services import activity
from src.server.services.bots import service as bots
from src.server.services.bots.shared_rights import Viewer, refuse, viewer_for, workspace_not_found
from src.server.services.llm.thread_model import require_selectable_model
from src.server.services.shared_workspaces.access import SharedAccess
from src.server.services.thread_handles import issue_new
from src.server.utils.bounded import gather_bounded
from src.server.utils.pg_sanitize import normalize_uuid

logger = logging.getLogger(__name__)


def _not_found() -> NoReturn:
    refuse(404, "bot_not_found", "That bot was not found.")


def _busy() -> NoReturn:
    refuse(409, "bot_busy", "The bot is working. Try again once it has finished.")


def _handle_taken(handle: str) -> NoReturn:
    refuse(409, "handle_taken", f"This workspace already has a bot with the handle @{handle}.")


def _access_changed() -> NoReturn:
    refuse(
        409, "workspace_access_changed",
        "Workspace access changed. Review the current settings and try again.",
    )


def _holder(row: dict[str, Any]) -> str:
    return str(row["user_id"])


async def _find(viewer: Viewer, bot_id: str) -> tuple[dict[str, Any], SharedAccess]:
    """The workspace bot and the caller's access to its workspace; 404 for a bot of a workspace they do not reach, as for
    one that does not exist."""
    normalized = normalize_uuid(bot_id)
    row = await db.get_workspace_bot(normalized) if normalized else None
    shared = await viewer.access_to(row["workspace_id"]) if row else None
    if row is None or shared is None or shared.holder_id != str(row["user_id"]):
        _not_found()
    return row, shared


async def _editable(viewer: Viewer, bot_id: str) -> tuple[dict[str, Any], SharedAccess]:
    row, shared = await _find(viewer, bot_id)
    if not await viewer.may_edit(row):
        refuse(
            403, "not_bot_editor",
            "Only this workspace's managers and the bot's maker can change it.",
        )
    return row, shared


@asynccontextmanager
async def _held(
    row: dict[str, Any], access: SharedAccess, moved: Callable[[], NoReturn]
) -> AsyncIterator[None]:
    """Hold the bot in the workspace its editor's right was read in, against a
    move and a delete, until the caller's write lands. ``moved`` answers
    once it lives elsewhere, 404 once it is gone."""
    try:
        async with pool.get_db_connection() as conn, conn.transaction():
            await db.hold_for_chat(conn, row["bot_id"], access.holder_id, access.workspace_id)
            yield
    except db.BotGone:
        if await db.get_workspace_bot(row["bot_id"]) is None:
            _not_found()
        moved()


@asynccontextmanager
async def own_memory_write(viewer: Viewer, bot_id: str) -> AsyncIterator[str]:
    """The bot's id, held (``_held``) while an editor changes what it keeps
    for itself. That moves with it, so a save that meets a move is asked for
    again, by who may still edit it, and not dropped as the workspace's is."""
    row, access = await _editable(viewer, bot_id)
    async with _held(row, access, _access_changed):
        yield str(row["bot_id"])


async def out_rows(viewer: Viewer, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """``rows`` with what the workspace-bots routes add: ``workspace_name``
    (read in one statement for those ``db.list_in`` did not name) and
    ``can_edit`` (a manager's rights read once a workspace)."""
    unnamed = sorted({
        str(r["workspace_id"]) for r in rows if r.get("workspace_id") and "workspace_name" not in r
    })
    names = await db.workspace_names(unnamed)
    edits = await asyncio.gather(*(viewer.may_edit(r) for r in rows))
    return [
        {
            **r,
            "workspace_name": r["workspace_name"] if "workspace_name" in r
            else names.get(str(r["workspace_id"])),
            "can_edit": can,
        }
        for r, can in zip(rows, edits)
    ]


async def list_bots(
    viewer: Viewer, workspace_id: Optional[str] = None
) -> tuple[list[dict[str, Any]], list[str]]:
    """The bots of the shared workspaces the caller reaches (or of
    ``workspace_id`` alone), oldest first, and the workspaces of those they
    may make a bot in now."""
    if workspace_id is not None:
        shared = await viewer.access_to(normalize_uuid(workspace_id) or workspace_id)
        reached = [shared] if shared is not None else []
    else:
        await _know_all(viewer)
        reached = viewer.reached
    holders = {s.workspace_id: s.holder_id for s in reached}
    rows = [
        r for r in await db.list_in(sorted(holders))
        if holders.get(str(r["workspace_id"])) == str(r["user_id"])
    ]
    makes = await asyncio.gather(*(viewer.may_make(s) for s in reached))
    return rows, sorted(s.workspace_id for s, ok in zip(reached, makes) if ok)


async def get_bot(viewer: Viewer, bot_id: str) -> dict[str, Any]:
    return (await _find(viewer, bot_id))[0]


async def list_calls(
    viewer: Viewer, bot_id: str, *, before: Optional[str], limit: int
) -> tuple[list[dict[str, Any]], Optional[str]]:
    """A page of the calls to the bot, newest first, and the cursor of the
    next: only those from group chats of workspaces the caller reaches now,
    left out before the page is cut."""
    row, _shared = await _find(viewer, bot_id)
    if before is not None and not (before.isdecimal() and len(before) < 19):
        refuse(422, "invalid_cursor", "That page does not exist. Read the calls again.")
    await _know_all(viewer)
    calls = await calls_db.page(
        row["bot_id"], [s.workspace_id for s in viewer.reached],
        before=int(before) if before is not None else None, limit=limit + 1,
    )
    more, calls = len(calls) > limit, calls[:limit]
    return (
        [{**c, "outside": c["workspace_id"] != str(row["workspace_id"])} for c in calls],
        str(calls[-1]["post_seq"]) if more else None,
    )


async def _know_all(viewer: Viewer) -> None:
    """Read every shared workspace the caller reaches, in one statement."""
    viewer.knows(
        await shared_db.list_for_member(viewer.user_id, viewer.org_id, sorted(viewer.seat.team_ids))
    )


async def create_bot(viewer: Viewer, body: WorkspaceBotCreateIn) -> dict[str, Any]:
    """The bot, made by the caller where the workspace lets them make bots
    (403 ``bot_makers_managers`` otherwise). The model is checked against the
    maker's own; a caller whose plan cannot run it is answered by their
    turn, which may fall back to another."""
    shared = await viewer.require_make(normalize_uuid(body.workspace_id) or body.workspace_id)
    if body.model is not None:
        await require_selectable_model(viewer.user_id, body.model)
    settings = bots.checked_settings(body.settings)
    # Its editors write its description (``WorkspaceBotCreateIn``).
    settings.pop("keeps_description", None)
    bot_id = str(uuid.uuid4())
    try:
        async with pool.get_db_connection() as conn, conn.transaction():
            # The rule ``require_make`` read stands until this commits: a
            # change to who makes bots there, or to the maker's reach or
            # role, either waits or refuses this.
            await bots_db.hold_live_workspace(conn, shared.workspace_id)
            await shared_db.hold_access(conn, shared.workspace_id, shared.row.access_revision)
            await bots_db.insert_bot(
                conn,
                bot_id=bot_id,
                user_id=shared.holder_id,
                name=body.name,
                handle=body.handle,
                description=body.description,
                reach="workspace",
                workspace_id=shared.workspace_id,
                settings=settings,
                keeps_description=False,
                created_by=viewer.user_id,
                llm_model=body.model,
                reasoning_effort=body.effort,
            )
            row = await bots_db.get_bot(bot_id, shared.holder_id, conn=conn)
            assert row is not None
    except bots_db.HandleTaken as e:
        _handle_taken(e.handle)
    except bots_db.WorkspaceGone:
        workspace_not_found()
    except shared_db.AccessChanged:
        _access_changed()
    logger.info(
        "[bots] created workspace bot_id=%s ws=%s by %s",
        row["bot_id"], shared.workspace_id, viewer.user_id,
    )
    _record(viewer, activity.Action.WORKSPACE_BOT_CREATED, row, shared.workspace_id)
    return row


async def update_bot(viewer: Viewer, bot_id: str, body: WorkspaceBotUpdateIn) -> dict[str, Any]:
    """The fields a person's bot takes, applied as its update applies them,
    then the model and effort on it and every conversation of it."""
    row, _shared = await _editable(viewer, bot_id)
    sent = body.model_fields_set
    own = {k for k in ("name", "handle", "description", "settings") if k in sent}
    if "model" in sent and body.model is not None:
        await require_selectable_model(viewer.user_id, body.model)
    if own:
        update = BotUpdateIn.model_construct(_fields_set=own, **{k: getattr(body, k) for k in own})
        try:
            await bots.update_bot(_holder(row), row["bot_id"], update)
        except HTTPException as e:
            if isinstance(e.detail, dict) and e.detail.get("type") == "handle_taken":
                _handle_taken(body.handle or "")
            raise
    tuning = {
        column: getattr(body, field)
        for field, column in (("model", "llm_model"), ("effort", "reasoning_effort"))
        if field in sent
    }
    if tuning:
        # Every conversation of it, the private chats too: each runs on the
        # model its editors picked. Only while it still lives where the
        # caller was found its editor: a move since leaves it untouched.
        try:
            await db.set_tuning(row["bot_id"], _holder(row), str(row["workspace_id"]), **tuning)
        except db.BotGone:
            _not_found()
    changed = own | (sent & {"model", "effort"})
    if changed:
        _record(
            viewer, activity.Action.WORKSPACE_BOT_UPDATED, row, str(row["workspace_id"]),
            # Which fields, never what they say: a description is the
            # editors' own words.
            changed=sorted(changed),
        )
    return await get_bot(viewer, bot_id)


def _record(
    viewer: Viewer, action: activity.Action, row: dict[str, Any], workspace_id: str, **detail: Any
) -> None:
    """The act in the workspace's organization's activity log, the bot named
    as its workspace names it."""
    activity.record(
        viewer.user_id,
        action,
        resource=("bot", row["bot_id"]),
        workspace_id=workspace_id,
        detail={"name": row["name"], "handle": row["handle"], **detail},
    )


async def set_photo(
    viewer: Viewer, bot_id: str, read: Callable[[], Awaitable[bytes]]
) -> dict[str, Any]:
    """The bot with the photo ``read`` gives. The upload can take a while, so
    the caller's rights are read again once it is in and held as they stood
    then until the photo is written."""
    from src.server.services.bots import avatar

    row, shared = await _editable(viewer, bot_id)

    async def read_whole() -> bytes:
        nonlocal shared
        data = await read()
        _, shared = await _editable(await viewer_for(viewer.user_id, recheck=True), bot_id)
        return data

    async def hold(conn) -> None:
        await bots_db.hold_live_workspace(conn, shared.workspace_id)
        await shared_db.hold_access(conn, shared.workspace_id, shared.row.access_revision)

    try:
        await avatar.upload_photo(_holder(row), row["bot_id"], read_whole, hold=hold)
    except bots_db.WorkspaceGone:
        workspace_not_found()
    except shared_db.AccessChanged:
        _access_changed()
    _record(
        viewer, activity.Action.WORKSPACE_BOT_UPDATED, row, str(row["workspace_id"]),
        changed=["photo"],
    )
    return await get_bot(viewer, bot_id)


async def delete_bot(viewer: Viewer, bot_id: str) -> None:
    """Delete the bot as a person's bot is deleted: its conversations for
    group chats are archived, and its private chats stay as their people's private threads
    of the workspace, unmarked. The workspace's memory and folder stay."""
    row, _shared = await _editable(viewer, bot_id)
    await bots.delete_bot(_holder(row), row["bot_id"])
    logger.info("[bots] deleted workspace bot_id=%s by %s", row["bot_id"], viewer.user_id)
    _record(viewer, activity.Action.WORKSPACE_BOT_DELETED, row, str(row["workspace_id"]))


async def reset_conversation(viewer: Viewer, bot_id: str) -> dict[str, Any]:
    """Start the bot over in its group chats: archive its conversation for
    each, in one transaction, then end what archiving ends; a chat's next
    call starts a new one. The workspace's memory stays, and so does every
    private chat: each is its person's, not the editors' to clear. 409
    ``bot_busy`` while a turn runs in one of them or a call, a call's
    fallback answer or a message waits for it, which archiving would drop
    unanswered; nothing changes then."""
    row, shared = await _editable(viewer, bot_id)
    bot_id = row["bot_id"]
    try:
        async with pool.get_db_connection() as conn, conn.transaction():
            archived = await db.reset_chats(conn, bot_id, _holder(row))
            if archived is None:
                _not_found()
    except db.BotBusy:
        _busy()
    await _end_archived(shared, archived)
    logger.info("[bots] reset workspace bot_id=%s threads=%s", bot_id, len(archived))
    _record(
        viewer, activity.Action.WORKSPACE_BOT_UPDATED, row, shared.workspace_id,
        changed=["conversations"],
    )
    return await get_bot(viewer, bot_id)


async def _end_archived(shared: SharedAccess, archived: list[dict[str, str]]) -> None:
    """End what archiving the threads ``archived`` of the workspace ends,
    once their transaction has committed. One that fails is logged and
    refuses nothing: the bot is started over or moved already, and asking
    again finds nothing to archive."""
    from src.server.services.thread_archive import thread_archived

    async def end(thread: dict[str, str]) -> None:
        try:
            await thread_archived(user_id=shared.holder_id, **thread, shared_org=shared.org_id)
        except Exception:
            logger.exception(
                "[bots] archived thread=%s but could not end its work", thread["thread_id"]
            )

    await gather_bounded(end, archived)


async def move_bot(viewer: Viewer, bot_id: str, workspace_id: str) -> dict[str, Any]:
    """Move the bot to another shared workspace the caller may make bots in
    (404 ``workspace_not_found``, 403 ``bot_makers_managers``), as one of
    its editors. Its conversations for group chats stay behind archived, as
    a reset leaves them, its private chats as their people's private threads
    of the old workspace, and that workspace's memory with them. 409
    ``bot_busy`` while a turn or a queued call holds a conversation of it, as
    for a reset, 409 ``handle_taken`` where the new workspace has a bot of
    that handle."""
    row, here = await _editable(viewer, bot_id)
    target = await viewer.require_make(normalize_uuid(workspace_id) or workspace_id)
    if target.workspace_id == here.workspace_id:
        return row
    try:
        async with pool.get_db_connection() as conn, conn.transaction():
            archived = await db.move_bot(
                conn, row["bot_id"], here.holder_id, target.workspace_id, target.holder_id,
                target_revision=target.row.access_revision,
            )
            if archived is None:
                _not_found()
    except db.BotBusy:
        _busy()
    except bots_db.HandleTaken as e:
        _handle_taken(e.handle)
    except bots_db.WorkspaceGone:
        workspace_not_found()
    except shared_db.AccessChanged:
        _access_changed()
    await _end_archived(here, archived)
    logger.info(
        "[bots] moved workspace bot_id=%s ws=%s -> %s by %s",
        row["bot_id"], here.workspace_id, target.workspace_id, viewer.user_id,
    )
    _record(
        viewer, activity.Action.WORKSPACE_BOT_MOVED, row, target.workspace_id,
        from_workspace_id=here.workspace_id,
    )
    return await get_bot(viewer, row["bot_id"])


async def open_chat(viewer: Viewer, bot_id: str) -> dict[str, str]:
    """The caller's private chat with a workspace bot of a workspace they
    reach, made now when they have none: ``thread_id`` and
    ``workspace_id``. Idempotent, a race included
    (``uq_threads_bot_member_chat``). 404 ``bot_not_found`` for a bot of a
    workspace they do not reach, as for one that does not exist."""
    from src.server.database.shared_workspaces import is_holder

    normalized = normalize_uuid(bot_id)
    bot = (await db.callees([normalized])).get(normalized) if normalized else None
    if bot is None or is_holder(viewer.user_id) or await viewer.access_to(bot["workspace_id"]) is None:
        _not_found()
    member = viewer.user_id
    found = await db.private_chat_of(normalized, member)
    if found is not None:
        return found
    workspace_id = str(bot["workspace_id"])
    thread_id = str(uuid.uuid4())
    try:
        async with pool.get_db_connection() as conn, conn.transaction():
            tuning = await db.hold_for_chat(conn, normalized, bot["holder_id"], workspace_id)
            await create_thread(
                conversation_thread_id=thread_id,
                workspace_id=workspace_id,
                current_status="completed",
                title=bot["name"],
                llm_model=tuning.get("llm_model"),
                reasoning_effort=tuning.get("reasoning_effort"),
                # Started by them and kept private, so it reads as their
                # private thread of the workspace.
                created_by=member,
                bot=BotConversation(normalized, member_id=member),
                conn=conn,
            )
            await issue_new(thread_id, bot["name"], conn=conn)
    except db.BotGone:
        _not_found()
    except Exception as e:
        if not db.lost_chat_race(e):
            raise
        # Another open won and committed; its insert waited it out.
        found = await db.private_chat_of(normalized, member)
        if found is None:
            raise
        return found
    logger.info("[bots] opened private chat bot_id=%s thread_id=%s", normalized, thread_id)
    return {"thread_id": thread_id, "workspace_id": workspace_id}


async def memory_of(viewer: Viewer, bot_id: str) -> tuple[str, str]:
    """Where the bot's memory is: its workspace's memory tier, held by the
    workspace's holder, which every turn there carries. Anyone the workspace
    reaches reads it; its editors write it through :func:`memory_write`."""
    _row, shared = await _find(viewer, bot_id)
    return shared.holder_id, shared.workspace_id


def _moved() -> NoReturn:
    refuse(
        409, "bot_moved",
        "The bot has moved to another workspace, whose memory this is not. "
        "Open its memory again to edit it there.",
    )


def require_unchanged(changed_at: Optional[str], read_at: Optional[str]) -> None:
    """The bot saves to its memory from every chat at once, an editor's draft
    open or not: a draft of what it held before replaces nothing."""
    if changed_at != read_at:
        refuse(
            409, "memory_changed",
            "The bot's memory changed since you read it. Read it again and save your changes to that.",
        )


@asynccontextmanager
async def memory_write(
    viewer: Viewer, bot_id: str, workspace_id: str
) -> AsyncIterator[tuple[str, str]]:
    """Hold the bot in ``workspace_id``, the workspace whose memory its
    editor read, while the caller writes that memory: the holder and the
    workspace. 409 ``bot_moved`` once it lives elsewhere, read now or under
    the bot's row, which a move waits for until the write lands; 404 for a
    bot gone or out of the caller's reach."""
    row, shared = await _editable(viewer, bot_id)
    expected = normalize_uuid(workspace_id)
    if expected != shared.workspace_id:
        _moved()
    async with _held(row, shared, _moved):
        yield shared.holder_id, shared.workspace_id
