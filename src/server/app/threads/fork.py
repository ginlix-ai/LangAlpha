"""POST /api/v1/threads/{thread_id}/fork — start a new chat from a turn of this one."""

from typing import Optional
from uuid import UUID

from fastapi import Body, HTTPException
from fastapi.encoders import jsonable_encoder

from src.config import env
from src.config.settings import HOST_MODE
from src.server.database.conversation import threads_read
from src.server.dependencies.principal import ReadPrincipal, RunPrincipal, refuse_computer
from src.server.models.conversation import ThreadForkRequest
from src.server.models.transcript import SideChatCreated, SideChatSummary
from src.server.services.forks import CUTS, ForkRequest, fork_thread
from src.server.services.forks.model import SIDE_CHAT, LatestStep
from src.server.services.shared_workspaces.access import thread_access, turn_access

from ._deps import router
from .crud import get_thread


@router.post("/{thread_id}/fork", status_code=201)
async def fork_thread_endpoint(
    thread_id: str, request: ThreadForkRequest, principal: RunPrincipal
):
    """A new thread carrying on from this one's state at ``turn_index``,
    showing the turns before it from here. It runs nothing: the caller sends
    the fork's first message as any other. Answers the new thread as
    ``GET /{thread_id}`` reads it, with ``turns_borrowed`` (the turns it shows
    from the chats it came from) and, for a ``before_turn`` cut, the cut
    turn's message as ``prefill``."""
    refuse_computer(principal, "A computer's token cannot copy a chat")
    # A group chat has no turns to carry on from.
    await turn_access(thread_id, principal.user_id)
    await _admit(thread_id, principal.user_id, request.platform)
    result = await fork_thread(
        ForkRequest(
            source_thread_id=thread_id,
            cut=CUTS[request.cut](request.turn_index),
            user_id=principal.user_id,
            title=request.title,
            platform=request.platform,
        )
    )
    return {
        "thread": jsonable_encoder(await get_thread(result.thread_id, principal.user_id)),
        "turns_borrowed": result.turns_borrowed,
        "prefill": result.prefill,
    }


@router.post("/{thread_id}/side-chat", status_code=201, response_model=SideChatCreated)
async def start_side_chat(
    thread_id: str, principal: RunPrincipal, creation_key: UUID | None = Body(None, embed=True)
):
    """Freeze the current conversation for an independent panel chat."""
    refuse_computer(principal, "A computer's token cannot copy a chat")
    if not env.SIDE_CHAT_CREATION_ENABLED:
        raise HTTPException(503, "Starting side chats is temporarily disabled.")
    # A group chat has no conversation to freeze.
    await turn_access(thread_id, principal.user_id)
    await _admit(thread_id, principal.user_id, "web")
    result = await fork_thread(ForkRequest(
        source_thread_id=thread_id,
        cut=LatestStep(),
        creation_key=str(creation_key) if creation_key else None,
        kind=SIDE_CHAT,
        user_id=principal.user_id,
        platform="web",
        title="Side chat",
    ))
    return {"thread_id": result.thread_id}


@router.get("/{thread_id}/side-chats", response_model=list[SideChatSummary])
async def list_side_chats(thread_id: str, principal: ReadPrincipal):
    """Only the caller's own asides, even when the parent is shared."""
    meta = await threads_read.get_thread_auth_meta(thread_id)
    await thread_access(thread_id, principal.user_id, meta=meta)
    return await threads_read.get_side_chats(
        thread_id, str(meta["workspace_id"]), principal.user_id
    )


async def _admit(thread_id: str, user_id: str, platform: Optional[str]) -> None:
    """The credit gate ``POST /threads`` applies, with the same account, byok
    and surface: a quota-blocked account mints no durable rows through a copy
    either. After the access check, so a refusal never tells a reader who
    cannot see the chat that it exists."""
    if HOST_MODE == "oss":
        return
    from src.server.dependencies.usage_limits import enforce_credit_limit
    from src.server.services.account import own_access
    from src.server.services.shared_workspaces.turn import TurnIdentity

    meta = await threads_read.get_thread_auth_meta(thread_id)
    await thread_access(thread_id, user_id, meta=meta)
    identity = await TurnIdentity.of(user_id, str(meta["user_id"]))
    await enforce_credit_limit(
        identity.recorded_as, byok=(await own_access(user_id)).any, surface=platform
    )
