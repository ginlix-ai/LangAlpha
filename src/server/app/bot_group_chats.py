"""``la groups``: the group chats a bot was called in, read by the bot.

Who asks is the bot whose conversation the command runs in, as the command
filed it (``CliCall.thread_id``). Any of one person's agents could file
another's, so between them this is a rule, not a boundary; the token says
whose computer it is, and nothing here reads past that person's own bots.
Every route answers 404, as a path that does not exist would, while the
deployment has ``bots_in_shared_workspaces`` off.
"""

from __future__ import annotations

from typing import Annotated, Any, NoReturn, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from src.server.contracts.group_chat import GroupBot
from src.server.database.conversation import get_thread_auth_meta
from src.server.dependencies.principal import ReadPrincipal, computer_call, forbidden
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


async def _calling_bot(request: Request, principal: ReadPrincipal) -> GroupBot:
    if not seats.may_read():
        raise HTTPException(status_code=404, detail="Not Found")
    call = computer_call(request.scope)
    if call is not None and call.call_id is not None and call.thread_id is None:
        raise HTTPException(
            status_code=503,
            detail={
                "type": "call_unknown",
                "message": "Cannot tell which conversation this command runs in. Run it again.",
            },
        )
    meta = await get_thread_auth_meta(call.thread_id) if call and call.thread_id else None
    if meta is None or not meta["bot_id"] or meta["user_id"] != principal.user_id:
        raise forbidden(
            "`la groups` reads the group chats of the bot that runs it, so it works only in a "
            "bot's own conversation.",
            "not_a_bot_conversation",
        )
    return GroupBot(str(meta["bot_id"]), principal.user_id, workspace_id=str(meta["workspace_id"]))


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
