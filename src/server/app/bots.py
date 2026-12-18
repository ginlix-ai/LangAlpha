"""Bots: ``/api/v1/bots``.

Every route answers 404, as a path that does not exist would, unless the
``bots`` feature is on for the caller. Reads take any credential that may
read the person's threads; making, changing and deleting a bot, and the
names suggested for one, are for the person's own session.
"""

from __future__ import annotations

import logging
from typing import Annotated, Any, Optional

from fastapi import APIRouter, Depends, HTTPException, Query

from src.config.settings import HOST_MODE
from src.server.app.threads.items import thread_list_item
from src.server.dependencies.principal import ReadUserId
from src.server.models.bot import (
    BotCreateIn,
    BotOut,
    BotSeat,
    BotsOut,
    BotSuggestIn,
    BotSuggestOut,
    BotUpdateIn,
    settings_of,
)
from src.server.models.conversation import WorkspaceThreadsListResponse
from src.server.services.bots import seats
from src.server.services.bots import service as bots
from src.server.services.bots.suggest import pooled_bot_names, suggest_bot_names
from src.server.utils.api import CurrentUserId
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


def _out(row: dict[str, Any]) -> BotOut:
    conversation = row.get("conversation")
    return BotOut(
        bot_id=row["bot_id"],
        name=row["name"],
        handle=row["handle"],
        description=row["description"],
        reach=row["reach"],
        workspace_id=row.get("workspace_id"),
        settings=settings_of(row),
        thread_id=row.get("thread_id"),
        thread_workspace_id=(
            str(conversation["workspace_id"]) if conversation is not None else None
        ),
        conversation=thread_list_item(conversation) if conversation is not None else None,
        seats=[BotSeat.model_validate(s) for s in row.get("seats", ())],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


async def _out_seated(user_id: str, row: dict[str, Any]) -> BotOut:
    return _out((await seats.with_seats(user_id, [row]))[0])


@router.get("", response_model=BotsOut)
async def list_bots(user_id: Reader) -> BotsOut:
    rows = await seats.with_seats(user_id, await bots.list_bots(user_id))
    return BotsOut(bots=[_out(r) for r in rows])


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


@router.delete("/{bot_id}", status_code=204)
async def delete_bot(bot_id: str, user_id: Owner) -> None:
    """Archives the bot's conversation and deletes the bot; the threads it
    handed work to stay where they are."""
    await bots.delete_bot(user_id, bot_id)


@router.get("/{bot_id}/threads", response_model=WorkspaceThreadsListResponse)
async def list_bot_threads(
    bot_id: str,
    user_id: Reader,
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
) -> WorkspaceThreadsListResponse:
    """The threads the bot handed work to, newest first, as the thread
    list's items."""
    rows, total = await bots.bot_work_threads(user_id, bot_id, limit=limit, offset=offset)
    return WorkspaceThreadsListResponse(
        threads=[thread_list_item(r) for r in rows],
        total=total,
        limit=limit,
        offset=offset,
    )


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
