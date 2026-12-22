"""Search for the command palette: threads by title, what was said in them
(turns, subagents' reports, group chats' posts), files by path, and a hit's
text for the preview pane.

A person's surface: a computer's token is refused whatever its scopes, and
its agent finds threads through the list and read routes ``la`` calls. It
reads the person's own workspaces and the shared workspaces they reach at the
time of the search, never one they have lost.
"""

import logging
from typing import Annotated, Optional, get_args
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import AwareDatetime

from src.server.dependencies.principal import ReadPrincipal, refuse_computer
from src.server.models.search import SearchResponse, TurnPreview
from src.server.services.search import query as search_service
from src.server.services.search.text import MAX_QUERY_CHARS, Kind
from src.server.services.shared_workspaces.feed import reach_of
from src.server.utils.api import handle_api_exceptions
from src.utils.cache.throttle import throttle

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/search", tags=["Search"])

_KINDS: tuple[Kind, ...] = get_args(Kind)
_WINDOW_S = 10


def _searcher(bucket: str, per_window: int):
    """The user id of a person searching, ``per_window`` calls to a bucket
    each ``_WINDOW_S`` seconds, every worker counting together."""

    async def dependency(principal: ReadPrincipal) -> str:
        refuse_computer(principal, "Search is for people; a computer's token cannot search")
        if not await throttle(f"{bucket}:{principal.user_id}", per_window, _WINDOW_S):
            raise HTTPException(
                status_code=429,
                detail="Too many searches. Please wait a few seconds.",
                headers={"Retry-After": str(_WINDOW_S)},
            )
        return principal.user_id

    return dependency


# A palette searches as the user types, debounced. Previews count apart,
# since moving through the results asks for one per row.
SearchingUserId = Annotated[str, Depends(_searcher("search", 60))]
PreviewingUserId = Annotated[str, Depends(_searcher("search_preview", 60))]


async def _reached(user_id: str) -> list[str]:
    """The shared workspaces the person reaches now; none, reading nothing
    more, for an account that can have none."""
    reach = await reach_of(user_id)
    return sorted(reach.workspace_ids) if reach else []


def _kinds(raw: Optional[str]) -> list[Kind]:
    if raw is None:
        return list(_KINDS)
    named = {k.strip() for k in raw.split(",")} - {""}
    if not named or not named <= set(_KINDS):
        raise HTTPException(
            status_code=422,
            detail=f"kinds takes a comma-separated list of {', '.join(_KINDS)}",
        )
    return [k for k in _KINDS if k in named]


@router.get("", response_model=SearchResponse)
@handle_api_exceptions("search", logger)
async def search(
    user_id: SearchingUserId,
    q: str = Query(..., max_length=MAX_QUERY_CHARS * 4),
    limit: int = Query(8, ge=1, le=50),
    kinds: Optional[str] = Query(
        None, description="any of threads, turns, files, comma-separated (default all)"
    ),
    cursor: Optional[str] = Query(None, max_length=1024),
    workspace_id: Optional[UUID] = Query(None, description="search inside this workspace"),
    thread_id: Optional[UUID] = Query(
        None, description="search inside this thread (what was said in it only)"
    ),
    tasks: bool = Query(
        True, description="false leaves out what subagents reported, which no conversation shows"
    ),
    since: Optional[AwareDatetime] = Query(
        None,
        description="ISO 8601 with an offset: only threads updated, words said and "
        "files changed at or after it. Sent again with a cursor, as q is.",
    ),
    until: Optional[AwareDatetime] = Query(None, description="as since, before it"),
):
    q = q.strip()
    if not 1 <= len(q) <= MAX_QUERY_CHARS:
        raise HTTPException(
            status_code=422, detail=f"q must be 1 to {MAX_QUERY_CHARS} characters"
        )
    if since and until and since >= until:
        raise HTTPException(status_code=422, detail="since must be before until")
    try:
        return await search_service.search(
            user_id,
            q,
            kinds=_kinds(kinds),
            limit=limit,
            cursor=cursor,
            workspace_id=str(workspace_id) if workspace_id else None,
            thread_id=str(thread_id) if thread_id else None,
            tasks=tasks,
            shared=await _reached(user_id),
            since=since,
            until=until,
        )
    except search_service.BadSearch as e:
        raise HTTPException(status_code=422, detail=str(e)) from None
    except search_service.SearchTimedOut:
        raise HTTPException(
            status_code=503, detail="Search took too long; try more specific words"
        ) from None


@router.get("/preview", response_model=TurnPreview)
@handle_api_exceptions("search preview", logger)
async def search_preview(
    user_id: PreviewingUserId,
    thread_id: UUID = Query(...),
    turn_index: Optional[int] = Query(None, ge=0, le=2**31 - 1),
    message_id: Optional[str] = Query(
        None, min_length=1, max_length=256,
        description="with turn_index: a message sent while that turn was running",
    ),
    task_id: Optional[str] = Query(None, min_length=1, max_length=64),
    post_id: Optional[UUID] = Query(None, description="a group chat's message or comment"),
    q: str = Query(
        "", max_length=MAX_QUERY_CHARS * 4,
        description="cut each side around its first match of this",
    ),
):
    if task_id and post_id:
        raise HTTPException(status_code=422, detail="task_id and post_id name one hit each")
    found = await search_service.preview(
        user_id,
        str(thread_id),
        turn_index,
        message_id=message_id,
        task_id=task_id,
        post_id=str(post_id) if post_id else None,
        q=q,
        shared=await _reached(user_id),
    )
    if found is None:
        raise HTTPException(status_code=404, detail="Not found")
    return found
