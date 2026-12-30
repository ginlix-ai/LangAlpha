"""``la groups``: the group chats a bot was called in, read by the bot, and who is in one.

Who asks is the bot whose conversation the command runs in, as the command
filed it (``CliCall.thread_id``). Any of one person's agents could file
another's, so between them this is a rule, not a boundary; the token says
whose computer it is, and nothing here reads past that person's own bots.
A workspace bot runs on its shared workspace's computer, whose token holds
``groups:read`` while the workspace holds a bot, and reads as the bot
itself, whoever's turn filed the command: the chats of its own workspace it
was called in (``shared_calls.readable``).
Every route answers 404, as a path that does not exist would, while the
deployment has ``bots_in_shared_workspaces`` off, and for a workspace bot
while the deployment or its workspace's organization has ``workspace_bots``
off.
"""

from __future__ import annotations

from typing import Annotated, Any, NoReturn, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from src.server.contracts.group_chat import GroupBot
from src.server.database.conversation import get_thread_auth_meta
from src.server.database.shared_workspaces import is_holder
from src.server.dependencies.principal import GroupsReadPrincipal, filed_call, forbidden
from src.server.models.bot import conversation_bot_id
from src.server.services.bots import seats
from src.server.services.thread_posts import bot_reads
from src.server.services.thread_posts import files as post_files
from src.server.services.thread_posts.bot_reach import Unreached
from src.server.utils.http_headers import INERT_FILE_HEADERS

router = APIRouter(prefix="/api/v1/group-chats", tags=["Bots"])

#: What each refusal answers; any other is a 403.
_STATUS = {
    "invalid_request": 422,
    "group_chat_not_found": 404,
    "message_not_found": 404,
    "file_not_found": 404,
}


async def _require_workspace_bots(workspace_id: str) -> None:
    """A holder's token holds ``groups:read`` while bots live in its
    workspace, which says nothing of the switches: 404 while the deployment
    or the workspace's organization has workspace bots off, as their routes
    answer, and 503 while the organization's cannot be read."""
    from src.server.database.shared_workspaces import get_shared_workspace
    from src.server.services.account import AccountUnknown
    from src.server.services.bots import shared_calls

    if not shared_calls.deployment_on():
        raise HTTPException(status_code=404, detail="Not Found")
    row = await get_shared_workspace(workspace_id)
    allowed = await shared_calls.org_allows(row) if row is not None else False
    if allowed is None:
        raise AccountUnknown()
    if not allowed:
        raise HTTPException(status_code=404, detail="Not Found")


async def _calling_bot(request: Request, principal: GroupsReadPrincipal) -> GroupBot:
    if not seats.may_read():
        raise HTTPException(status_code=404, detail="Not Found")
    call = filed_call(request.scope)
    meta = await get_thread_auth_meta(call.thread_id) if call and call.thread_id else None
    bot_id = conversation_bot_id(meta)
    if meta is None or bot_id is None or meta["user_id"] != principal.user_id:
        raise forbidden(
            "`la groups` reads the group chats of the bot that runs it, so it works only in a "
            "bot's own conversation.",
            "not_a_bot_conversation",
        )
    workspace_id = str(meta["workspace_id"])
    if is_holder(principal.user_id):
        await _require_workspace_bots(workspace_id)
    # A workspace bot reads as itself: what it may read is the same for
    # every turn of it, so no turn's caller is bound to the command.
    return GroupBot(
        bot_id, principal.user_id, workspace_id=workspace_id, shared=is_holder(principal.user_id)
    )


CallingBot = Annotated[GroupBot, Depends(_calling_bot)]


def _refuse(e: Unreached) -> NoReturn:
    raise HTTPException(
        status_code=_STATUS.get(e.code, 403), detail={"type": e.code, "message": e.message}
    ) from None


@router.get("")
async def list_group_chats(bot: CallingBot) -> dict[str, Any]:
    return await bot_reads.list_chats(bot)


@router.get("/messages")
async def read_messages(
    bot: CallingBot,
    chat: Optional[str] = Query(None, max_length=300),
    writer: Optional[str] = Query(None, alias="from", max_length=300),
    grep: Optional[str] = Query(None, max_length=1000),
    context: Optional[int] = None,
    since: Optional[str] = Query(None, max_length=64),
    until: Optional[str] = Query(None, max_length=64),
    after: Optional[str] = Query(None, max_length=32),
    before: Optional[str] = Query(None, max_length=32),
    around: Optional[str] = Query(None, max_length=32),
    files: bool = False,
    limit: Optional[int] = None,
) -> dict[str, Any]:
    try:
        return await bot_reads.read_messages(
            bot, chat, writer=writer, grep=grep, context=context, since=since, until=until,
            after=after, before=before, around=around, with_files=files, limit=limit,
        )
    except Unreached as e:
        _refuse(e)


@router.get("/members")
async def list_members(bot: CallingBot, chat: str = Query(..., max_length=300)) -> dict[str, Any]:
    try:
        return await bot_reads.chat_members(bot, chat)
    except Unreached as e:
        _refuse(e)


@router.get("/files")
async def list_message_files(
    bot: CallingBot, message: str = Query(..., max_length=300)
) -> dict[str, Any]:
    try:
        return {"files": await bot_reads.message_files(bot, message)}
    except Unreached as e:
        _refuse(e)


@router.get("/files/{file_id}/content")
async def read_file(bot: CallingBot, file_id: str) -> StreamingResponse:
    try:
        found = post_files.bytes_of(await bot_reads.readable_file(bot, file_id))
    except Unreached as e:
        _refuse(e)
    return StreamingResponse(
        await post_files.stream(found, 0, found.size),
        media_type="application/octet-stream",
        headers={"Content-Length": str(found.size), **INERT_FILE_HEADERS},
    )
