"""Messages in a shared workspace's group chats, and the bots in a shared
workspace.

A message belongs to no turn: a member's, which may call a bot of theirs in
the chat, or the bot's answer. Every route answers 404, as a path that does
not exist would, while the deployment has ``bots_in_shared_workspaces``
off. Reading (the messages, the seated bots) and writing a message for
everyone need no more than reaching the chat does, so a member with no
bots of their own takes part (``seats.may_read``); calling a bot needs
their own ``bots`` too (``seats.may_act``). Where a bot sits is its owner's
to change (``app/bots.py``); a manager turns members' bots off for the
whole workspace. Reads take any credential that may read the caller's
threads; a message is the person's own session's. A message's files open
for whoever reads the chat (``thread_posts.files``).
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, NoReturn, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from src.server.app.drive_http import byte_range, etag_of, http_error
from src.server.database.drive.records import DriveError
from src.server.dependencies.principal import ReadUserId
from src.server.models.bot import BotOwner, WorkspaceBot, WorkspaceBotsOut, stored_look
from src.server.models.thread_post import (
    ThreadCommentsOut,
    ThreadPost,
    ThreadPostCallsOut,
    ThreadPostIn,
    ThreadPostsOut,
    ThreadSpotsOut,
)
from src.server.services.bots import seats
from src.server.models.chat_attachment import served_type
from src.server.services.thread_posts import files as post_files
from src.server.services.thread_posts import service as posts
from src.server.utils.api import CurrentUserId
from src.server.utils.http_headers import INERT_FILE_HEADERS

router = APIRouter(tags=["Bots"])


def _not_found() -> NoReturn:
    raise HTTPException(status_code=404, detail="Not Found")


async def _reader(user_id: ReadUserId) -> str:
    if not seats.may_read():
        _not_found()
    return user_id


async def _writer(user_id: CurrentUserId) -> str:
    if not seats.may_read():
        _not_found()
    return user_id


Reader = Annotated[str, Depends(_reader)]
Writer = Annotated[str, Depends(_writer)]


def _workspace_bot(seat: dict[str, Any]) -> WorkspaceBot:
    return WorkspaceBot(
        bot_id=seat["bot_id"],
        name=seat["bot_name"],
        handle=seat["bot_handle"],
        owner=BotOwner(user_id=seat["owner_id"], name=seat.get("owner_name")),
        mine=seat["mine"],
        added_at=seat["added_at"],
        place=seat["place"],
        chat_count=seat["chat_count"],
        avatar=stored_look({"avatar": seat.get("bot_look")}),
    )


@router.get(
    "/api/v1/shared-workspaces/{workspace_id}/bots", response_model=WorkspaceBotsOut
)
async def list_workspace_bots(
    workspace_id: str,
    user_id: Reader,
    thread_id: Optional[str] = Query(
        None, description="A thread of the workspace; only the bots that may be called there."
    ),
) -> WorkspaceBotsOut:
    """The bots in a shared workspace the caller reaches, oldest seat first,
    each in the whole workspace or in some of its chats, while its seat
    counts; none while its managers do not let members bring their bots.
    With ``thread_id``, the ones that may be called in that thread; 404 for
    a thread the caller cannot open."""
    allowed, found = await seats.workspace_bots(user_id, workspace_id, thread_id)
    return WorkspaceBotsOut(member_bots=allowed, bots=[_workspace_bot(s) for s in found])


@router.post("/api/v1/threads/{thread_id}/posts", status_code=201, response_model=ThreadPost)
async def create_post(thread_id: str, body: ThreadPostIn, user_id: Writer) -> ThreadPost:
    """A message in a group chat, for everyone, or with ``bot_id`` calling a
    bot of the caller's there (on the whole workspace, or in this chat;
    with ``join_bot`` put in this chat by the post itself when it is in
    neither); with ``parent_id`` a comment on that message, with ``quote``
    quoting a post of the same place. With ``spot`` a message on a place in
    a file of the chat, whose comments are about it; with ``workspace_file``
    a message carrying a copy of a file of the shared workspace, on a place
    in it when it names one. Sent again with the same ``request_key``, the
    first post comes back. 409 ``not_a_group_chat`` on any other thread."""
    return (await posts.post_as_member(user_id, thread_id, body)).post


@router.get("/api/v1/threads/{thread_id}/posts", response_model=ThreadPostsOut)
async def list_posts(
    thread_id: str,
    user_id: Reader,
    before: Optional[str] = Query(None, description="A post of the chat; the page before it."),
    limit: int = Query(50, ge=1, le=200),
) -> ThreadPostsOut:
    """A page of the chat's messages, oldest first, comments left out: the
    newest, or those before ``before``, with whether older ones are left.
    The newest page also names the messages with comments by others the
    caller has not seen."""
    page = await posts.read_posts(user_id, thread_id, before=before, limit=limit)
    return ThreadPostsOut(
        posts=page.posts, has_more=page.has_more, unseen_comments=page.unseen_comments
    )


@router.get("/api/v1/threads/{thread_id}/post-calls", response_model=ThreadPostCallsOut)
async def list_open_calls(thread_id: str, user_id: Reader) -> ThreadPostCallsOut:
    """The bots at work in the chat: each call its bot has yet to finish
    with, oldest first. A call leaves the list when the bot's turn ends,
    answered or not."""
    return ThreadPostCallsOut(calls=await posts.open_calls(user_id, thread_id))


@router.get(
    "/api/v1/threads/{thread_id}/posts/{post_id}/comments", response_model=ThreadCommentsOut
)
async def list_comments(
    thread_id: str,
    post_id: str,
    user_id: Reader,
    before: Optional[str] = Query(None, description="A comment on it; the page before that."),
    limit: int = Query(50, ge=1, le=200),
) -> ThreadCommentsOut:
    """A message of the chat and a page of its comments, oldest first: the
    newest, or those before ``before``. 404 ``post_not_found`` for a post
    that is no top-level message of the chat."""
    post, found, has_more = await posts.read_comments(
        user_id, thread_id, post_id, before=before, limit=limit
    )
    return ThreadCommentsOut(post=post, posts=found, has_more=has_more)


class ThreadPostFileLink(BaseModel):
    url: Optional[str] = None
    expires_at: Optional[datetime] = None


@router.get(
    "/api/v1/threads/{thread_id}/posts/{post_id}/files/{file_id}/link",
    response_model=ThreadPostFileLink,
)
async def file_link(
    thread_id: str,
    post_id: str,
    file_id: str,
    user_id: Reader,
    download: bool = Query(False, description="Download it rather than open it."),
) -> ThreadPostFileLink:
    """A short-lived signed address for a file on a message of the chat,
    named as the file; it downloads when asked to, or when its type is one
    a browser could run. ``url`` is null where the server holds the bytes;
    ``/content`` serves them either way. 404 ``post_not_found`` or
    ``file_not_found``."""
    link = await post_files.file_link(user_id, thread_id, post_id, file_id, download=download)
    return ThreadPostFileLink(url=link.url, expires_at=link.expires_at)


@router.get("/api/v1/threads/{thread_id}/posts/{post_id}/files/{file_id}/content")
async def file_content(
    thread_id: str,
    post_id: str,
    file_id: str,
    request: Request,
    user_id: Reader,
    download: bool = Query(False, description="Download it rather than open it."),
) -> Response:
    """The bytes of a file on a message of the chat, wherever they are held,
    streamed, one byte range at a time when asked (206, or 416 for one past
    its end); served inert, under a type a browser runs nothing of. Its
    ETag is the file's id, as a post's file never changes."""
    found = await post_files.file_bytes(user_id, thread_id, post_id, file_id)
    headers = {
        "ETag": f'"{found.file_id}"',
        "Accept-Ranges": "bytes",
        "Content-Disposition": post_files.disposition(
            found.name, found.mime_type, download=download
        ),
        # Only the reader's browser keeps them.
        "Cache-Control": "private, max-age=3600",
        **INERT_FILE_HEADERS,
    }
    if etag_of(request.headers.get("if-none-match")) == found.file_id:
        return Response(status_code=304, headers=headers)
    span = None
    if_range = request.headers.get("if-range")
    if if_range is None or etag_of(if_range) == found.file_id:
        try:
            span = byte_range(request.headers.get("range"), found.size)
        except DriveError as e:
            raise http_error(e, {"Content-Range": f"bytes */{found.size}"}) from None
    start, end = span if span is not None else (0, found.size)
    headers["Content-Length"] = str(end - start)
    status = 200
    if span is not None:
        status = 206
        headers["Content-Range"] = f"bytes {start}-{end - 1}/{found.size}"
    return StreamingResponse(
        await post_files.stream(found, start, end),
        status_code=status,
        media_type=served_type(found.mime_type),
        headers=headers,
    )

@router.get(
    "/api/v1/threads/{thread_id}/posts/{post_id}/files/{file_id}/spots",
    response_model=ThreadSpotsOut,
)
async def list_file_spots(
    thread_id: str, post_id: str, file_id: str, user_id: Reader
) -> ThreadSpotsOut:
    """Every message on a place in a file of the chat and the comments on
    each, oldest first, at most 500."""
    return ThreadSpotsOut(posts=await post_files.spots(user_id, thread_id, post_id, file_id))


@router.get("/api/v1/threads/{thread_id}/posts/{post_id}/files/{file_id}/page")
async def file_page(
    thread_id: str,
    post_id: str,
    file_id: str,
    user_id: Reader,
    inject: str = Query(..., max_length=16, description="comments or view."),
) -> Response:
    """An HTML file on a message of the chat, its text with the page bridge
    first in its head, for the app's sandboxed frame; served inert, as a
    Drive page's ``content?inject=``. 409 ``not_a_page`` or ``not_text``,
    413 ``too_large``."""
    found = await post_files.page(user_id, thread_id, post_id, file_id, inject)
    return Response(
        content=found.content,
        media_type="text/html; charset=utf-8",
        headers={
            "ETag": found.etag,
            "Cache-Control": "private, no-cache",
            "Content-Security-Policy": "sandbox; default-src 'none'",
            "X-Content-Type-Options": "nosniff",
        },
    )


class SavedFile(BaseModel):
    path: str


@router.post(
    "/api/v1/threads/{thread_id}/posts/{post_id}/files/{file_id}/save",
    response_model=SavedFile,
)
async def save_file(thread_id: str, post_id: str, file_id: str, user_id: Writer) -> SavedFile:
    """Write a file on a message of the chat into the shared workspace's
    folder, under its name or, past a file of that name, the first
    numbered one free; the path it took. 409 while the computer is not
    running, as an upload is refused."""
    return SavedFile(path=await post_files.save(user_id, thread_id, post_id, file_id))
