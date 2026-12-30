"""Workspace bots: ``/api/v1/workspace-bots``.

The bots that live in shared workspaces, made by whoever a workspace lets
make them and changed by its editors (``services/bots/shared_rights.py``),
and for everyone the workspace reaches to open their private chat with one
(``/{bot_id}/chat``). Every route answers 404, as a path that does not
exist would, while the deployment or the caller has ``workspace_bots`` off.
All are for the person's own session; a write reads their account fresh.
"""

from __future__ import annotations

from typing import Annotated, Any, Optional

from fastapi import APIRouter, Depends, Query, Request

from harness.core.paths import MEMORY_INDEX_FILENAME
from src.server import runtime
from src.server.utils.store_files import (
    aget,
    coerce_str,
    require_store,
    stored_text,
    workspace_memory,
    write_text,
)
from src.server.app.bots import _MEMORY_KEY, _PHOTO_FORM, _out, _read_photo
from src.server.models.bot import BotMemoryFile, BotMemoryFileIn, BotMemoryOut
from src.server.models.workspace_bot import (
    BotCall,
    BotCallCaller,
    BotCallChat,
    WorkspaceBotCallsOut,
    WorkspaceBotChatOut,
    WorkspaceBotCreateIn,
    WorkspaceBotMemoryIn,
    WorkspaceBotMemoryOut,
    WorkspaceBotMoveIn,
    WorkspaceBotOut,
    WorkspaceBotsMayMake,
    WorkspaceBotsOut,
    WorkspaceBotUpdateIn,
    WorkspaceRef,
)
from src.server.services.bots import memory as bot_memory
from src.server.services.bots import shared
from src.server.services.bots.shared_rights import Viewer, viewer_for
from src.server.utils.api import CurrentUserId

router = APIRouter(prefix="/api/v1/workspace-bots", tags=["Bots"])


async def _reader(user_id: CurrentUserId) -> Viewer:
    return await viewer_for(user_id)


async def _writer(user_id: CurrentUserId) -> Viewer:
    return await viewer_for(user_id, recheck=True)


Reader = Annotated[Viewer, Depends(_reader)]
Writer = Annotated[Viewer, Depends(_writer)]


def _bot_out(row: dict[str, Any]) -> WorkspaceBotOut:
    """A row as :func:`shared.out_rows` gives it."""
    return WorkspaceBotOut(
        **dict(_out(row)),
        workspace=WorkspaceRef(workspace_id=str(row["workspace_id"]), name=row["workspace_name"]),
        can_edit=row["can_edit"],
        llm_model=row["llm_model"],
        reasoning_effort=row["reasoning_effort"],
    )


async def _one(viewer: Viewer, row: dict[str, Any]) -> WorkspaceBotOut:
    return _bot_out((await shared.out_rows(viewer, [row]))[0])


@router.get("", response_model=WorkspaceBotsOut)
async def list_workspace_bots(
    viewer: Reader, workspace_id: Optional[str] = Query(None, max_length=64)
) -> WorkspaceBotsOut:
    """The bots of the shared workspaces the caller reaches, or of
    ``workspace_id`` alone, oldest first. ``may_make`` names the workspaces the caller may make a bot in now,
    which the web needs before any bot exists."""
    rows, makes = await shared.list_bots(viewer, workspace_id)
    return WorkspaceBotsOut(
        bots=[_bot_out(r) for r in await shared.out_rows(viewer, rows)],
        may_make=WorkspaceBotsMayMake(workspace_ids=makes),
    )


@router.post("", status_code=201, response_model=WorkspaceBotOut)
async def create_workspace_bot(body: WorkspaceBotCreateIn, viewer: Writer) -> WorkspaceBotOut:
    """Make a bot in a shared workspace the caller reaches. 404
    ``workspace_not_found`` for one they do not reach, 403
    ``bot_makers_managers`` where only its managers make bots, 409
    ``handle_taken`` for a handle another of its bots has."""
    return await _one(viewer, await shared.create_bot(viewer, body))


@router.get("/{bot_id}", response_model=WorkspaceBotOut)
async def get_workspace_bot(bot_id: str, viewer: Reader) -> WorkspaceBotOut:
    return await _one(viewer, await shared.get_bot(viewer, bot_id))


@router.patch("/{bot_id}", response_model=WorkspaceBotOut)
async def update_workspace_bot(
    bot_id: str, body: WorkspaceBotUpdateIn, viewer: Writer
) -> WorkspaceBotOut:
    """The fields sent, its model and effort included. 403
    ``not_bot_editor`` for anyone but its workspace's managers and its maker."""
    return await _one(viewer, await shared.update_bot(viewer, bot_id, body))


@router.post("/{bot_id}/avatar", response_model=WorkspaceBotOut, openapi_extra=_PHOTO_FORM)
async def upload_workspace_bot_avatar(
    bot_id: str, viewer: Writer, request: Request
) -> WorkspaceBotOut:
    """The bot's photo, as ``POST /bots/{bot_id}/avatar`` takes one."""
    return await _one(
        viewer, await shared.set_photo(viewer, bot_id, lambda: _read_photo(request))
    )


@router.delete("/{bot_id}", status_code=204)
async def delete_workspace_bot(bot_id: str, viewer: Writer) -> None:
    """Deletes the bot and archives its conversations for group chats. Its private chats stay
    as their people's threads, and the workspace's memory stays."""
    await shared.delete_bot(viewer, bot_id)


@router.post("/{bot_id}/reset", response_model=WorkspaceBotOut)
async def reset_workspace_bot(bot_id: str, viewer: Writer) -> WorkspaceBotOut:
    """Starts the bot over in every group chat, archiving its conversation
    for each; the memory and everyone's private chats stay. 409 ``bot_busy``
    while a call or a turn is open in one."""
    return await _one(viewer, await shared.reset_conversation(viewer, bot_id))


@router.post("/{bot_id}/move", response_model=WorkspaceBotOut)
async def move_workspace_bot(
    bot_id: str, body: WorkspaceBotMoveIn, viewer: Writer
) -> WorkspaceBotOut:
    """Moves the bot to another shared workspace the caller may make bots
    in. Its conversations and the old workspace's memory stay there without
    it. 409 ``bot_busy`` while a call or a turn is open, 409
    ``handle_taken`` where the new workspace has a bot of its handle."""
    return await _one(viewer, await shared.move_bot(viewer, bot_id, body.workspace_id))


@router.post("/{bot_id}/chat", response_model=WorkspaceBotChatOut)
async def open_workspace_bot_chat(bot_id: str, viewer: Reader) -> WorkspaceBotChatOut:
    """The caller's private chat with the bot, made the first time: theirs
    alone to read and send in, each turn billed to them. Idempotent. 404
    ``bot_not_found`` for a bot of a workspace they do not reach."""
    return WorkspaceBotChatOut(**await shared.open_chat(viewer, bot_id))


@router.get("/{bot_id}/calls", response_model=WorkspaceBotCallsOut)
async def list_workspace_bot_calls(
    bot_id: str,
    viewer: Reader,
    before: Optional[str] = Query(None, max_length=32),
    limit: int = Query(30, ge=1, le=100),
) -> WorkspaceBotCallsOut:
    """The calls to the bot from group chats the caller can open now, newest
    first, each with what came of it and the bot's answers there. A call in a
    chat they cannot open is left out, and counted nowhere."""
    calls, cursor = await shared.list_calls(viewer, bot_id, before=before, limit=limit)
    return WorkspaceBotCallsOut(
        calls=[
            BotCall(
                chat=BotCallChat(
                    **{k: c[k] for k in BotCallChat.model_fields}
                ),
                caller=BotCallCaller(user_id=c["caller_id"], name=c["caller_name"]),
                **{k: c[k] for k in BotCall.model_fields if k not in ("chat", "caller")},
            )
            for c in calls
        ],
        next_cursor=cursor,
    )


@router.get("/{bot_id}/memory", response_model=WorkspaceBotMemoryOut)
async def read_workspace_bot_memory(bot_id: str, viewer: Reader) -> WorkspaceBotMemoryOut:
    """The bot's memory: its workspace's memory file, which every turn there
    carries; empty before anything writes one. ``workspace_id`` is the
    workspace it is, for a write to name."""
    holder, workspace_id = await shared.memory_of(viewer, bot_id)
    store = require_store(runtime.store)
    item = await aget(store, workspace_memory(holder, workspace_id), MEMORY_INDEX_FILENAME)
    value = item.value if item is not None and isinstance(item.value, dict) else {}
    return WorkspaceBotMemoryOut(
        content=stored_text(value),
        modified_at=coerce_str(value.get("modified_at")) or None,
        workspace_id=workspace_id,
    )


@router.put("/{bot_id}/memory", response_model=WorkspaceBotMemoryOut)
async def write_workspace_bot_memory(
    bot_id: str, body: WorkspaceBotMemoryIn, viewer: Writer
) -> WorkspaceBotMemoryOut:
    """Replace the workspace's memory file (the bot's editors), while the
    bot still lives in ``workspace_id``: 409 ``bot_moved`` once it has moved,
    held against a move until the write lands, and 409 ``memory_changed`` once
    anything was saved there since ``modified_at``. 413 past 256 KiB."""
    store = require_store(runtime.store)
    async with shared.memory_write(viewer, bot_id, body.workspace_id) as (holder, workspace_id):
        value = await write_text(
            store, workspace_memory(holder, workspace_id), MEMORY_INDEX_FILENAME, body.content,
            check=lambda changed_at: shared.require_unchanged(changed_at, body.modified_at),
        )
    return WorkspaceBotMemoryOut(
        content=value["content"], modified_at=value["modified_at"], workspace_id=workspace_id
    )


@router.get("/{bot_id}/own-memory", response_model=BotMemoryOut)
async def read_workspace_bot_own_memory(bot_id: str, viewer: Reader) -> BotMemoryOut:
    """What the bot keeps for itself, taught by its editors; it moves with
    the bot. ``/memory`` is the workspace's, which stays."""
    return await bot_memory.read(str((await shared.get_bot(viewer, bot_id))["bot_id"]))


@router.put("/{bot_id}/own-memory", response_model=BotMemoryFile)
async def write_workspace_bot_own_memory(
    bot_id: str, body: BotMemoryFileIn, viewer: Writer
) -> BotMemoryFile:
    """Replace one file (the bot's editors). 409 ``memory_changed`` once it
    was saved since ``modified_at``; 413 past 256 KiB."""
    async with shared.own_memory_write(viewer, bot_id) as held:
        return await bot_memory.write(held, body.key, body.content, body.modified_at)


@router.delete("/{bot_id}/own-memory/file", status_code=204)
async def delete_workspace_bot_own_memory_file(
    bot_id: str, viewer: Writer, key: Annotated[str, _MEMORY_KEY]
) -> None:
    """Delete one file, and the index's lines that link to it (its editors)."""
    async with shared.own_memory_write(viewer, bot_id) as held:
        await bot_memory.delete(held, key)


@router.delete("/{bot_id}/own-memory", status_code=204)
async def clear_workspace_bot_own_memory(bot_id: str, viewer: Writer) -> None:
    """Delete everything the bot keeps for itself (its editors)."""
    async with shared.own_memory_write(viewer, bot_id) as held:
        await bot_memory.clear(held)
