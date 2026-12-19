"""Messages in a shared workspace's group chats.

Every member who reaches a group chat writes in it. A member's message may
call one of their bots whose seat covers the chat, on the whole workspace
or in that chat (``services/bots/seats.py``); the bot answers with a post
under its own name, written as its owner (:func:`write_bot_post`). One that
calls no bot is for everyone, and nobody answers it. Every read applies
the thread's rule (``access.thread_access``), and each post goes out on the
feed to whoever reaches the chat (``thread_post``).

A post moves the chat's activity time, so it rises in its list, and is
unread to every member but its writer (``database.thread_posts``). A post
may be a comment on one of the chat's top-level messages, and may quote a
post of its own place; a bot called from comments answers there. The
chat's own page leaves comments out and sums them up on their message. A
member's post may carry the caller's uploads as its files, taken over in
its transaction (``database.thread_posts``); everyone who reaches the chat
opens them (``thread_posts.files``). A comment on a place in a file (a spot)
is a message of the chat naming the file and the place, and what follows it
its comments; the file is one of the chat's, or a copy the message carries
of a workspace file. A bot's post may carry files from its own workspace
(``thread_posts.stored_files``).

Every refusal to a route is an ``HTTPException`` whose ``detail`` carries
``type`` and ``message``.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, NoReturn, Optional

from fastapi import HTTPException

from src.server.contracts.group_chat import GroupBot, is_group_chat
from src.server.database import thread_post_calls as calls_db
from src.server.database import thread_posts as posts_db
from src.server.database.conversation import get_thread_auth_meta
from src.server.models.thread_post import (
    ThreadPost,
    ThreadPostCall,
    ThreadPostIn,
    UnseenComments,
    called_bot,
    post_comments,
    thread_post,
)
from src.server.ports.thread_lifecycle_feed import (
    build_lifecycle_event,
    publish_user_event,
)
from src.server.services.bots import seats
from src.server.services.chat_attachments import (
    POSTGRES_HELD_MAX_BYTES_PER_USER,
    TOO_MANY_HELD_BYTES,
)
from src.server.services.shared_workspaces import access
from src.server.services.store_multipart import STORE_UNREACHABLE, StoreUnreachable
from src.server.services.thread_posts import placing, stored_files
from src.server.utils.pg_sanitize import normalize_uuid

logger = logging.getLogger(__name__)

#: Why a bot may not post in a thread now (:func:`bot_may_post`) or read it
#: (:func:`bot_may_read`, ``not_called``), or in the comments it named
#: (``message_not_found``), or quoting what it named
#: (``quote_not_found``), or with the files it carries (``files_held_full``).
BotRefusal = Literal[
    "thread_not_found", "not_seated", "not_called", "message_not_found",
    "quote_not_found", "files_held_full",
]


class BotMayNotPost(Exception):
    def __init__(self, reason: BotRefusal) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Posted:
    post: ThreadPost
    #: False when a retry's ``request_key`` found the post written first.
    created: bool


def _refuse(status: int, type: str, message: str) -> NoReturn:
    raise HTTPException(status_code=status, detail={"type": type, "message": message})


_thread_not_found = seats.thread_not_found


def _not_seated(shared: Optional[access.SharedAccess]) -> NoReturn:
    if shared is not None and not shared.row.member_bots:
        seats.member_bots_off()
    _refuse(
        403,
        "bot_not_seated",
        "That bot is not in this chat. Add it here, or call a bot that is.",
    )


async def reach_chat(caller: str, thread_id: str) -> tuple[str, access.Access]:
    """The chat's workspace and the caller's access to it, or the access
    check's refusal as every thread route answers it; 409
    ``not_a_group_chat`` for a thread of any other kind. A group chat is
    always shared with its workspace, so reaching the workspace is reaching
    the chat."""
    meta = await get_thread_auth_meta(thread_id)
    if meta is None:
        _thread_not_found()
    if not is_group_chat(meta):
        await access.thread_access(thread_id, caller, meta=meta)
        _refuse(
            409,
            "not_a_group_chat",
            "Messages and bots belong to group chats. Send this thread's agent a message instead.",
        )
    found = await access.shared_access(
        str(meta["workspace_id"]), meta["user_id"], caller, noun="Thread"
    )
    return str(meta["workspace_id"]), found


def _post_not_found(message: str) -> NoReturn:
    _refuse(404, "post_not_found", message)


def _attachment_unavailable() -> NoReturn:
    _refuse(
        409,
        "attachment_unavailable",
        "A file attached to this message is no longer available to send: it expired, was "
        "removed, or went with another message. Remove it and attach it again.",
    )


def _refuse_member(refusal: posts_db.Refusal, shared: Optional[access.SharedAccess]) -> NoReturn:
    """A member's post refused under its locks."""
    if refusal == "thread":
        _thread_not_found()
    if refusal == "seat":
        _not_seated(shared)
    if refusal == "member_bots_off":
        seats.member_bots_off()
    if refusal == "not_your_bot":
        _refuse(
            403,
            "not_your_bot",
            "Only a bot's owner can call it for now. Call one of your own bots.",
        )
    if refusal == "attachment_unavailable":
        _attachment_unavailable()
    if refusal == "empty":
        _refuse(422, "empty_post", "Write something or attach a file to post.")
    if refusal == "spot_file_not_found":
        _refuse(
            409,
            "spot_file_elsewhere",
            "That file is not in this chat. Open it from its message and comment there.",
        )
    if refusal == "anchor_too_large":
        _refuse(422, "anchor_too_large", "That place in the file is too large to pin. Pick less of it.")
    if refusal == "held_bytes":
        _refuse(409, "files_held_full", TOO_MANY_HELD_BYTES)
    if refusal in ("parent_not_found", "quote_not_found"):
        _post_not_found(
            "The message you comment on or quote is not in this chat. Read the chat again."
        )
    if refusal == "comment_on_comment":
        _refuse(
            409,
            "comment_on_comment",
            "Comments go under a message, not under another comment. Comment on its message.",
        )
    _refuse(
        409,
        "quote_elsewhere",
        "Quote a post of the same place: in the chat a message, in comments the message "
        "or one of its comments.",
    )


async def _publish(
    post: ThreadPost, workspace_id: str, org_id: str, *, request_key: Optional[str] = None
) -> None:
    """The post on the feed as ``thread_post``: on a shared workspace's
    organization channel, whose connections pass it to those who reach the
    thread. A comment carries its message's new summary (``parent``), read
    after the commit so it holds every comment committed by then. A
    member's post carries its ``request_key``, by which its sender's page
    knows it for the message it is still sending: the event may get there
    before the request's answer."""
    event = build_lifecycle_event(
        type="thread_post", thread_id=post.thread_id, workspace_id=workspace_id
    )
    event["group_chat"] = True
    event["post"] = post.model_dump(mode="json")
    if request_key:
        event["request_key"] = request_key
    if post.parent_id:
        summary = (await posts_db.comment_summaries([post.parent_id])).get(post.parent_id)
        comments = post_comments(summary)
        event["parent"] = {
            "post_id": post.parent_id,
            "comments": comments.model_dump(mode="json") if comments else None,
        }
    await publish_user_event(None, event, shared_org=org_id)


def _nudge() -> None:
    """After a call commits: the drainer claims its job now, not at its next
    poll."""
    try:
        from src.server.ports.outbox import nudge

        nudge()
    except Exception:
        logger.debug("[thread_posts] outbox nudge failed", exc_info=True)


async def post_as_member(caller: str, thread_id: str, body: ThreadPostIn) -> Posted:
    """The caller's message in a group chat they reach. With ``body.bot_id``
    it calls that bot, one of theirs whose seat covers the chat, which needs
    the caller's own bots on (404 otherwise, as the routes answer while it
    is off); with ``body.join_bot`` the bot is put in this chat first when
    no seat of it covers the chat. With ``body.parent_id`` it is a comment
    on that message, with ``body.quote`` it quotes a post of its place (404
    ``post_not_found``, 409 ``comment_on_comment`` or ``quote_elsewhere``
    otherwise). ``body.attachment_ids`` become its files, all of them or
    none (409 ``attachment_unavailable``). ``body.spot`` opens comments on a
    place in a file of the chat (409 ``spot_file_elsewhere``);
    ``body.workspace_file`` copies a file of the shared workspace onto the
    message, its first file, stored before the transaction. A
    ``request_key`` the caller already posted with in this chat returns
    that post, handed to nobody again, before any upload or file is looked
    at."""
    workspace_id, found = await reach_chat(caller, thread_id)
    assert found.shared is not None
    thread_id = normalize_uuid(thread_id) or thread_id
    if body.request_key is not None:
        first = await posts_db.by_request_key(thread_id, caller, "member", body.request_key)
        if first is not None:
            return Posted(thread_post(first), created=False)
    calls = None
    if body.bot_id is not None:
        if not await seats.may_act(caller):
            raise HTTPException(status_code=404, detail="Not Found")
        if (calls := normalize_uuid(body.bot_id)) is None:
            _not_seated(found.shared)
    parent_id = quote_id = None
    if body.parent_id is not None and (parent_id := normalize_uuid(body.parent_id)) is None:
        _refuse_member("parent_not_found", found.shared)
    if body.quote is not None and (quote_id := normalize_uuid(body.quote.post_id)) is None:
        _refuse_member("quote_not_found", found.shared)
    uploads = [normalize_uuid(a) for a in body.attachment_ids]
    if None in uploads:
        _attachment_unavailable()
    spot = None
    if body.spot is not None:
        if (spot_file := normalize_uuid(body.spot.file_id)) is None:
            _refuse_member("spot_file_not_found", found.shared)
        spot = posts_db.SpotIn(file_id=spot_file, anchor=body.spot.anchor)
    new_files: tuple[posts_db.NewFile, ...] = ()
    if body.workspace_file is not None:
        copy = await stored_files.workspace_copy(caller, workspace_id, body.workspace_file.path)
        try:
            new_files = tuple(await stored_files.store([copy]))
        except StoreUnreachable:
            raise HTTPException(status_code=503, detail=STORE_UNREACHABLE) from None
        if body.workspace_file.anchor is not None:
            spot = posts_db.SpotIn(file_id=new_files[0].file_id, anchor=body.workspace_file.anchor)
    new = posts_db.NewPost(
        thread_id=thread_id,
        workspace_id=workspace_id,
        author=posts_db.Member(caller, calls=calls, join=body.join_bot),
        reach=posts_db.Reach(found.owner_id, found.shared.org_id, found.team_ids),
        text=body.text,
        request_key=body.request_key,
        parent_id=parent_id,
        quote_post_id=quote_id,
        quote_text=body.quote.text if body.quote else None,
        attachment_ids=tuple(dict.fromkeys(u for u in uploads if u)),
        new_files=new_files,
        max_held_bytes=POSTGRES_HELD_MAX_BYTES_PER_USER,
        spot=spot,
    )
    try:
        written = await _written(new)
    except posts_db.PostRefused as refused:
        _refuse_member(refused.reason, found.shared)
    post = thread_post(written.row)
    if written.created:
        if calls:
            _nudge()
        await _publish(post, workspace_id, found.shared.org_id, request_key=body.request_key)
        placing.place_soon(post)
        logger.info(
            "[thread_posts] member post=%s thread=%s bot=%s", post.post_id, thread_id, calls
        )
    return Posted(post, written.created)


async def _written(post: posts_db.NewPost) -> posts_db.Written:
    """``write_post``, deleting the files the server stored for it once it
    is sure no post took them: refused, or a retry that found the first
    post. A write whose end is unknown (its commit's answer lost) keeps
    them, as the post may hold them."""
    try:
        written = await posts_db.write_post(post)
    except posts_db.PostRefused:
        await stored_files.discard(post.new_files)
        raise
    if not written.created:
        await stored_files.discard(post.new_files)
    return written


@dataclass(frozen=True)
class PostsPage:
    #: Oldest first.
    posts: list[ThreadPost]
    has_more: bool
    unseen_comments: list[UnseenComments]


async def _page(
    thread_id: str, *, before: Optional[str], limit: int, parent: Optional[str] = None
) -> tuple[list[ThreadPost], bool]:
    """A page of one place, its messages' comment lines read in one
    statement. 404 ``post_not_found`` for a ``before`` that is no post of
    that place."""
    if before is not None:
        before = normalize_uuid(before)
        if before is None or not await posts_db.has_post(thread_id, before, parent=parent):
            _post_not_found("No post with that id here. Read the posts again without before.")
    rows, has_more = await posts_db.page(thread_id, limit=limit, before_post=before, parent=parent)
    summaries = {} if parent else await posts_db.comment_summaries([r["post_id"] for r in rows])
    return [thread_post(r, summaries.get(r["post_id"])) for r in rows], has_more


async def read_posts(
    caller: str, thread_id: str, *, before: Optional[str] = None, limit: int = 50
) -> PostsPage:
    """A page of the top-level messages of a group chat the caller reaches:
    the newest ``limit`` written before the post ``before``, or the newest;
    oldest first, whether older ones are left, and on the newest page the
    messages with comments by others the caller has not seen."""
    await reach_chat(caller, thread_id)
    thread_id = normalize_uuid(thread_id) or thread_id
    posts, has_more = await _page(thread_id, before=before, limit=limit)
    unseen = [] if before is not None else await posts_db.unseen_comments(thread_id, caller)
    return PostsPage(posts, has_more, [UnseenComments(**u) for u in unseen])


async def read_comments(
    caller: str, thread_id: str, post_id: str, *, before: Optional[str] = None, limit: int = 50
) -> tuple[ThreadPost, list[ThreadPost], bool]:
    """A top-level message of a group chat the caller reaches, with a page
    of its comments as :func:`read_posts` pages. 404 ``post_not_found`` for
    a post that is no top-level message of the chat."""
    await reach_chat(caller, thread_id)
    thread_id = normalize_uuid(thread_id) or thread_id
    parent = await posts_db.top_post(thread_id, post_id)
    if parent is None:
        _post_not_found("No message with that id in this chat. Read the chat again.")
    posts, has_more = await _page(thread_id, before=before, limit=limit, parent=parent["post_id"])
    summary = (await posts_db.comment_summaries([parent["post_id"]])).get(parent["post_id"])
    return thread_post(parent, summary), posts, has_more


async def open_calls(caller: str, thread_id: str) -> list[ThreadPostCall]:
    """The calls in a group chat the caller reaches that their bots have yet
    to finish with, whoever's bots they are."""
    await reach_chat(caller, thread_id)
    return [
        ThreadPostCall(
            post_id=row["post_id"],
            answered_in=row["answered_in"],
            bot=bot,
            state="waiting" if row["waits"] else "working",
            since=row["created_at"],
        )
        for row in await calls_db.open_calls(thread_id)
        if (bot := called_bot(row)) is not None
    ]


async def bot_may_post(
    bot_id: str, owner_id: str, thread_id: str, *, unknown_raises: bool = False
) -> Optional[BotRefusal]:
    """Why ``owner_id``'s bot may not post in the thread now, or None when
    it may: the thread is a group chat and the bot's seat covers it and
    counts (``seats._counts``, its owner's reach of the chat included). Its
    owner may post there, and the bot posts for them. With ``unknown_raises``, an
    owner's account that cannot be read raises ``AccountUnknown`` instead of
    reading as no seat, for a job that retries rather than drops what it
    carries."""
    meta = await get_thread_auth_meta(thread_id)
    if not is_group_chat(meta):
        return "thread_not_found"
    seat = await seats.seat_counts(
        bot_id, str(meta["workspace_id"]), thread_id, unknown_raises=unknown_raises
    )
    if seat is None or seat["owner_id"] != owner_id:
        return "not_seated"
    return None


async def bot_may_read(bot_id: str, owner_id: str, thread_id: str) -> Optional[BotRefusal]:
    """Why ``owner_id``'s bot may not read the thread now, or None when it
    may: it may post there, and a member's post in it has called the bot,
    which makes the chat one it is part of."""
    if refusal := await bot_may_post(bot_id, owner_id, thread_id):
        return refusal
    if not await posts_db.was_called(bot_id, normalize_uuid(thread_id)):
        return "not_called"
    return None


_BOT_REFUSALS: dict[posts_db.Refusal, BotRefusal] = {
    "thread": "thread_not_found",
    "seat": "not_seated",
    "parent_not_found": "message_not_found",
    "comment_on_comment": "message_not_found",
    "quote_not_found": "quote_not_found",
    "quote_elsewhere": "quote_not_found",
    "held_bytes": "files_held_full",
}


async def write_bot_post(
    bot: GroupBot,
    thread_id: str,
    text: str,
    *,
    request_key: Optional[str] = None,
    unknown_raises: bool = False,
    parent_id: Optional[str] = None,
    quote_id: Optional[str] = None,
    files: Sequence[str] = (),
) -> Posted:
    """The bot's post in the thread, under its name and handle as they are
    now, written as its owner, and sent out on the feed; answering the call
    ``bot.answers`` when it names one; with ``parent_id`` a comment on that
    top-level message; with ``quote_id`` quoting that post whole; with ``files``, paths in ``bot.workspace_id`` (where
    its turn runs) that it carries (``stored_files.bot_files``). Raises
    ``BotMayNotPost`` with :func:`bot_may_post`'s reason, checked where the
    post is written, ``message_not_found`` for a parent that is no top-level
    message of the thread, ``quote_not_found`` for a quoted post that is
    gone or of another place, ``files_held_full`` when Postgres holds too
    much of the owner's already, and ``stored_files.NotRead`` for a file that may
    not go. A ``request_key`` the owner already used in the thread returns
    that post before any file is read. ``unknown_raises`` as
    :func:`bot_may_post` takes it."""
    meta = await get_thread_auth_meta(thread_id)
    if not is_group_chat(meta):
        raise BotMayNotPost("thread_not_found")
    owner = await seats.seat_of(bot.owner_id, unknown_raises=unknown_raises)
    if owner is None:
        raise BotMayNotPost("not_seated")
    workspace_id = str(meta["workspace_id"])
    thread_id = normalize_uuid(thread_id) or thread_id
    new_files: tuple[posts_db.NewFile, ...] = ()
    if files:
        if request_key is not None and (
            first := await posts_db.by_request_key(thread_id, bot.owner_id, "bot", request_key)
        ):
            return Posted(thread_post(first), created=False)
        if bot.workspace_id is None:
            raise stored_files.NotRead(files[0], "unavailable")
        read = await stored_files.bot_files(bot.owner_id, bot.workspace_id, files)
        try:
            new_files = tuple(await stored_files.store(read, bots=True))
        except StoreUnreachable:
            raise stored_files.NotRead(files[0], "unavailable") from None
    new = posts_db.NewPost(
        thread_id=thread_id,
        workspace_id=workspace_id,
        author=bot,
        reach=posts_db.Reach(str(meta["user_id"]), owner.org_id, tuple(owner.team_ids)),
        text=text,
        request_key=request_key,
        parent_id=parent_id,
        quote_post_id=quote_id,
        new_files=new_files,
        max_held_bytes=POSTGRES_HELD_MAX_BYTES_PER_USER,
    )
    try:
        written = await _written(new)
    except posts_db.PostRefused as refused:
        if refused.reason not in _BOT_REFUSALS:
            raise ValueError(f"a bot's post refused: {refused.reason}") from None
        raise BotMayNotPost(_BOT_REFUSALS[refused.reason]) from None
    post = thread_post(written.row)
    if written.created:
        await _publish(post, workspace_id, owner.org_id)
        placing.place_soon(post)
        logger.info(
            "[thread_posts] bot post=%s thread=%s bot=%s", post.post_id, thread_id, bot.bot_id
        )
    return Posted(post, written.created)
