"""Bots: ``/api/v1/bots``.

Every route answers 404, as a path that does not exist would, unless the
``bots`` feature is on for the caller. Reads take any credential that may
read the person's threads; making, changing and deleting a bot, and the
names suggested for one, are for the person's own session.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from typing import Annotated, Any, Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from python_multipart.exceptions import FormParserError
from starlette.datastructures import UploadFile
from starlette.formparsers import MultiPartException, MultiPartParser
from starlette.requests import ClientDisconnect

from src.config.settings import HOST_MODE
from src.server.app.threads.items import thread_list_item
from src.server.database.pool import DATABASE_UNAVAILABLE
from src.server.dependencies.principal import ReadPrincipal, ReadUserId
from src.server.models.bot import (
    BotCreateIn,
    BotLastMessage,
    BotMemoryFile,
    BotMemoryFileIn,
    BotMemoryOut,
    BotOptionsOut,
    BotProfileOption,
    BotOut,
    BotSeat,
    BotSettings,
    BotsOut,
    BotSuggestIn,
    BotSuggestOut,
    BotUpdateIn,
    SharedBotInfo,
    settings_of,
)
from src.server.models.conversation import WorkspaceThreadsListResponse
from src.server.models.thread_usage import (
    BOT_THREADS_DEFAULT,
    BOT_THREADS_MAX,
    BotUsageResponse,
    BotUsageSort,
)
from src.server.services.bots import avatar as bot_avatar
from src.server.services.bots import memory as bot_memory
from src.server.services.bots import seats
from src.server.services.automation_excerpt import plain_excerpt
from src.server.services.bots import service as bots
from src.server.services.bots.suggest import pooled_bot_names, suggest_bot_names
from src.server.utils.api import CurrentUserId, database_unavailable
from src.server.utils.thread_stamp import typed_words
from src.utils.cache.throttle import throttle

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/bots", tags=["Bots"])


async def _gate(user_id: str) -> str:
    if not await bots.enabled(user_id):
        raise HTTPException(status_code=404, detail="Not Found")
    return user_id


async def _reader(user_id: ReadUserId) -> str:
    return await _gate(user_id)


async def _owner(user_id: CurrentUserId) -> str:
    return await _gate(user_id)


async def _seater(user_id: CurrentUserId) -> str:
    # Seating is using bots, so it is the person's own feature
    # (``seats.may_act``), which needs bots on too.
    if not await seats.may_act(user_id):
        raise HTTPException(status_code=404, detail="Not Found")
    return user_id


Reader = Annotated[str, Depends(_reader)]
Owner = Annotated[str, Depends(_owner)]
Seater = Annotated[str, Depends(_seater)]

# Names asked of the model: each is a model call the client alone decides to
# make. A person in the New bot dialog asks once, then a handful of times more
# for other names or styles, across a few dialogs; well under this.
_SUGGEST_CALLS = 40
_SUGGEST_WINDOW_S = 600


def _settings(row: dict[str, Any]) -> BotSettings:
    """The bot's settings as it runs here: a stored profile that no longer
    runs reads as ``general``, the one its turns run with (``running_name``),
    so the settings show what the bot does rather than the default's packs.
    The stored name stays and runs again once its pack does."""
    settings = settings_of(row)
    if settings.profile is None:
        return settings
    running = bots.profiles_module().running_name(settings.profile)
    if running == settings.profile:
        return settings
    return settings.model_copy(update={"profile": running})


def _last_message(row: dict[str, Any]) -> Optional[BotLastMessage]:
    """The bot's reply in its latest turn with words, else what the person
    typed in it, or its newer answer in a group chat, as one line."""
    reply = plain_excerpt(row.get("last_reply_text") or "")
    said = "" if reply else plain_excerpt(typed_words(row.get("last_user_text") or ""))
    if not (reply or said):
        return None
    return BotLastMessage(
        author="bot" if reply else "user",
        text=reply or said,
        at=row["last_turn_at"],
    )


def _out(row: dict[str, Any]) -> BotOut:
    conversation = row.get("conversation")
    return BotOut(
        bot_id=row["bot_id"],
        name=row["name"],
        handle=row["handle"],
        description=row["description"],
        reach=row["reach"],
        workspace_id=row.get("workspace_id"),
        settings=_settings(row),
        thread_id=row.get("thread_id"),
        thread_workspace_id=(
            str(conversation["workspace_id"]) if conversation is not None else None
        ),
        conversation=thread_list_item(conversation) if conversation is not None else None,
        seats=[BotSeat.model_validate(s) for s in row.get("seats", ())],
        shared=SharedBotInfo.model_validate(row["shared"]) if row.get("shared") else None,
        last_message=_last_message(row),
        last_message_pending=bool(row.get("last_message_pending")),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


async def _out_seated(user_id: str, row: dict[str, Any]) -> BotOut:
    return _out((await seats.with_seats(user_id, [row]))[0])


@router.get("", response_model=BotsOut)
async def list_bots(principal: ReadPrincipal) -> BotsOut:
    """The caller's bots and those of the shared workspaces they reach
    (``shared``), the latest active first. A workspace bot's conversation is
    the caller's own private chat with it (none before they open one), its
    senders named as a shared thread's are (``conversation.shared``). A
    computer's token, which reaches no shared workspace's thread, lists the caller's own."""
    from src.server.services.shared_workspaces.viewer import name_thread_senders

    user_id = await _gate(principal.user_id)
    rows = await bots.list_bots(user_id, workspace_bots=principal.computer_id is None)
    seated = {
        r["bot_id"]: r
        for r in await seats.with_seats(user_id, [r for r in rows if not r.get("shared")])
    }
    out = [_out(seated.get(r["bot_id"], r)) for r in rows]
    conversations = [b.conversation for b in out if b.shared and b.conversation]
    if conversations:
        await name_thread_senders(conversations, user_id)
    return BotsOut(bots=out)


@router.get("/options", response_model=BotOptionsOut)
async def bot_options(user_id: Reader) -> BotOptionsOut:
    """What a bot can be set to here: its profiles (``general`` at least)
    with each one's tool words and switches, the default profile, and
    whether and what photo can be stored."""
    agent_profiles = bots.profiles_module()
    return BotOptionsOut(
        profiles=[
            BotProfileOption(
                name=p.name,
                tool_words=list(agent_profiles.tool_words(p.name)),
                switches=list(agent_profiles.switches(p.name)),
            )
            for p in agent_profiles.profiles()
        ],
        default_profile=agent_profiles.default_profile(),
        photo_upload=bot_avatar.storage.is_storage_enabled(),
        photo_max_bytes=bot_avatar.MAX_BYTES,
        photo_types=list(bot_avatar.ALLOWED_TYPES),
    )


@router.post("/suggest", response_model=BotSuggestOut)
async def suggest_bots(body: BotSuggestIn, user_id: Owner) -> BotSuggestOut:
    """Three names with handles free for the caller, and the workspace the
    bot's work seems to belong in. Empty when no suggestion could be made,
    so the person types a name. None is one in ``avoid``. With neither a
    description nor a note, three names from the style's fixed list and no
    workspace, with no model call, which is the one kind not counted
    against ``_SUGGEST_CALLS``."""
    if not body.description and not body.note:
        return await pooled_bot_names(user_id, style=body.style, avoid=body.avoid)
    if not await throttle(f"bot_suggest:{user_id}", _SUGGEST_CALLS, _SUGGEST_WINDOW_S):
        raise HTTPException(
            status_code=429,
            detail={
                "type": "rate_limited",
                "message": "Too many name suggestions. Please wait a few minutes.",
            },
            headers={"Retry-After": str(_SUGGEST_WINDOW_S)},
        )
    if HOST_MODE != "oss":
        # The credit gate a turn takes: a refused caller mints no model call
        # here, and types a name as after any failed call.
        from src.server.dependencies.usage_limits import enforce_credit_limit
        from src.server.services.account import own_access

        try:
            await enforce_credit_limit(user_id, byok=(await own_access(user_id)).any)
        except HTTPException:
            return BotSuggestOut()
    return await suggest_bot_names(
        user_id, body.description, note=body.note, style=body.style, avoid=body.avoid
    )


@router.post("", status_code=201, response_model=BotOut)
async def create_bot(body: BotCreateIn, user_id: Owner) -> BotOut:
    return _out(await bots.create_bot(user_id, body))


@router.get("/{bot_id}", response_model=BotOut)
async def get_bot(bot_id: str, user_id: Reader) -> BotOut:
    return await _out_seated(user_id, await bots.get_bot(user_id, bot_id))


@router.patch("/{bot_id}", response_model=BotOut)
async def update_bot(bot_id: str, body: BotUpdateIn, user_id: Owner) -> BotOut:
    """The bot's own fields. Its model and effort are its conversation
    thread's: change them with ``PATCH /threads/{thread_id}``."""
    return await _out_seated(user_id, await bots.update_bot(user_id, bot_id, body))


#: What a photo's form carries beyond the photo: its boundaries and the part's
#: headers, a few hundred bytes from a browser.
_FORM_OVERHEAD = 64 * 1024
_PHOTO_BODY_MAX = bot_avatar.MAX_BYTES + _FORM_OVERHEAD


class _BodyTooLarge(MultiPartException):
    """Raised from the body's stream, as the parser's own errors are, so it
    closes what it spooled."""


def _close_spooled(parser: MultiPartParser) -> None:
    """Close every file ``parser`` spooled. Starlette closes them on its own
    error only, not on python-multipart's, a disconnect or a cancel, and a
    body cut off inside a part parses to a form without that part's file, so
    ``form.close()`` misses it. Only the parser's private list holds them all;
    it is read with a default, so a Starlette that renames it leaves them to
    the garbage collector, and ``test_bots_avatar_body`` fails."""
    for spooled in getattr(parser, "_files_to_close_on_error", ()):
        spooled.close()


async def _read_photo(request: Request) -> bytes:
    """The ``file`` field of the request's multipart form, read no further
    than ``_PHOTO_BODY_MAX``: refused before any is read when the declared
    length is over it. The route takes the request rather than an
    ``UploadFile``, which FastAPI would spool whole before the route's
    dependencies, the credential included, are checked."""
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > _PHOTO_BODY_MAX:
        bot_avatar.refuse_too_large()
    if not request.headers.get("content-type", "").startswith("multipart/form-data"):
        bot_avatar.refuse(400, "avatar_form", "Send the photo as the form field file.")

    async def capped() -> AsyncIterator[bytes]:
        total = 0
        async for chunk in request.stream():
            total += len(chunk)
            if total > _PHOTO_BODY_MAX:
                raise _BodyTooLarge("too large")
            yield chunk

    parser = MultiPartParser(request.headers, capped(), max_files=1, max_fields=8)
    form = None
    try:
        try:
            form = await parser.parse()
        except _BodyTooLarge:
            bot_avatar.refuse_too_large()
        # Starlette raises its own error for a form it reads wrong, while the
        # parser beneath raises its own for bytes that are no form at all.
        except (MultiPartException, FormParserError, ClientDisconnect):
            bot_avatar.refuse(400, "avatar_form", "Send the photo as the form field file.")
        file = form.get("file")
        if not isinstance(file, UploadFile):
            bot_avatar.refuse(400, "avatar_form", "Send the photo as the form field file.")
        return await file.read(bot_avatar.MAX_BYTES + 1)
    finally:
        _close_spooled(parser)
        if form is not None:
            await form.close()


_PHOTO_FORM = {
    "requestBody": {
        "required": True,
        "content": {
            "multipart/form-data": {
                "schema": {
                    "type": "object",
                    "required": ["file"],
                    "properties": {"file": {"type": "string", "format": "binary"}},
                }
            }
        },
    }
}


@router.post("/{bot_id}/avatar", response_model=BotOut, openapi_extra=_PHOTO_FORM)
async def upload_bot_avatar(bot_id: str, user_id: Owner, request: Request) -> BotOut:
    """The bot's photo, the multipart form field ``file``: a JPEG, PNG, GIF or
    WebP of at most 5 MiB, checked by its bytes. 503
    ``photo_upload_unavailable`` while the deployment stores no files, 413
    ``avatar_too_large``, 400 ``avatar_type``, or ``avatar_form`` for a body
    that is not such a form. Back to a character is a settings write of one
    (``PATCH``)."""
    row = await bot_avatar.upload_photo(user_id, bot_id, lambda: _read_photo(request))
    return await _out_seated(user_id, row)


@router.delete("/{bot_id}", status_code=204)
async def delete_bot(bot_id: str, user_id: Owner) -> None:
    """Archives the bot's conversation and deletes the bot; the threads it
    handed work to stay where they are."""
    await bots.delete_bot(user_id, bot_id)


async def _own_bot(user_id: str, bot_id: str) -> str:
    return str((await bots.get_bot(user_id, bot_id))["bot_id"])


_MEMORY_KEY = Query(min_length=1, max_length=512, description="The file's ``key``.")


@router.get("/{bot_id}/memory", response_model=BotMemoryOut)
async def read_bot_memory(bot_id: str, user_id: Owner) -> BotMemoryOut:
    """What the bot keeps for itself: how it does its job, apart from what
    every agent of the person knows."""
    return await bot_memory.read(await _own_bot(user_id, bot_id))


@router.put("/{bot_id}/memory", response_model=BotMemoryFile)
async def write_bot_memory(bot_id: str, body: BotMemoryFileIn, user_id: Owner) -> BotMemoryFile:
    """Replace one file. 409 ``memory_changed`` once the bot or anyone saved
    it since ``modified_at``; 413 past 256 KiB."""
    return await bot_memory.write(
        await _own_bot(user_id, bot_id), body.key, body.content, body.modified_at
    )


@router.delete("/{bot_id}/memory/file", status_code=204)
async def delete_bot_memory_file(
    bot_id: str, user_id: Owner, key: Annotated[str, _MEMORY_KEY]
) -> None:
    """Delete one file, and the index's lines that link to it."""
    await bot_memory.delete(await _own_bot(user_id, bot_id), key)


@router.delete("/{bot_id}/memory", status_code=204)
async def clear_bot_memory(bot_id: str, user_id: Owner) -> None:
    """Delete everything the bot keeps for itself."""
    await bot_memory.clear(await _own_bot(user_id, bot_id))


@router.get("/{bot_id}/threads", response_model=WorkspaceThreadsListResponse)
async def list_bot_threads(
    bot_id: str,
    user_id: Reader,
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
    sort_by: Literal["created_at", "updated_at"] = Query("created_at"),
) -> WorkspaceThreadsListResponse:
    """The threads the bot handed work to, newest first (or by ``updated_at``
    the latest active), as the thread list's items."""
    rows, total = await bots.bot_work_threads(
        user_id, bot_id, limit=limit, offset=offset, sort_by=sort_by
    )
    return WorkspaceThreadsListResponse(
        threads=[thread_list_item(r) for r in rows],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get("/{bot_id}/usage", response_model=BotUsageResponse)
async def get_bot_usage(
    bot_id: str,
    user_id: Reader,
    sort: BotUsageSort = Query(
        "tokens",
        description="Which threads are named first. By `recent`, one with no usage "
        "yet counts from when it was made.",
    ),
    limit: int = Query(BOT_THREADS_DEFAULT, ge=1, le=BOT_THREADS_MAX),
) -> BotUsageResponse:
    """Everything the bot has used: its conversation and every thread it
    handed work to, summed as one, with each thread's share. The sums
    cover every thread, those past ``limit`` too."""
    try:
        return await bots.bot_usage(user_id, bot_id, sort=sort, limit=limit)
    except DATABASE_UNAVAILABLE as e:
        raise database_unavailable(f"reading usage of bot {bot_id}", logger, e)


_SEAT_THREAD = Query(
    None,
    description="A chat of the workspace (a thread shared with it); "
    "without it, the whole workspace.",
)


@router.put("/{bot_id}/seats/{workspace_id}", response_model=BotOut)
async def seat_bot(
    bot_id: str, workspace_id: str, user_id: Seater, thread_id: Optional[str] = _SEAT_THREAD
) -> BotOut:
    """Put the bot in a shared workspace the caller reaches, where its
    members see it and the caller can call it: the whole workspace, which
    takes it out of each chat it was in there, or with ``thread_id`` one
    chat, which takes it off the whole workspace and keeps the other chats
    it is in. Doing it again changes nothing. 404 ``workspace_not_found``
    for a workspace that is not shared or that the caller does not reach,
    404 for a thread not shared with it; 403 ``member_bots_off`` while its
    managers do not let members bring their bots."""
    return _out(await seats.seat_bot(user_id, bot_id, workspace_id, thread_id))


@router.delete("/{bot_id}/seats/{workspace_id}", status_code=204)
async def unseat_bot(
    bot_id: str, workspace_id: str, user_id: Seater, thread_id: Optional[str] = _SEAT_THREAD
) -> None:
    """Take the bot out of a shared workspace and each of its chats, or with
    ``thread_id`` out of that chat alone, whether or not the caller still
    reaches it. Nothing to take out is no error."""
    await seats.unseat_bot(user_id, bot_id, workspace_id, thread_id)
