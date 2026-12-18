"""``send_message`` to a group chat, for a bot called in one.

A bot that answers in messages posts in a group chat it was called in with
target ``group:<handle>`` (:func:`post_to_group`, from ``conversation``), or
under a message there with ``group:<handle>#<number>``, and may quote any
message by its number. Which bot and whose is the ``GroupBot`` the turn
runner binds the tool with, never the model's or module state, and the rule
for posting is the write's own (``thread_posts.service.bot_may_post``). What
the bot reads of a group chat is ``la groups`` (``thread_posts.bot_reads``).

A post is written as the bot's owner under the bot's name
(``write_bot_post``), keyed by the call as ``message_agent`` keys a message,
so a retried call writes one post. Its files are paths in the workspace the
turn runs in, read from its computer by the rules a download takes, all or
none of them.
"""

from __future__ import annotations

import logging
from typing import Any, Optional

from src.server.contracts.group_chat import (
    GROUP_CHAT,
    GROUP_PREFIX,
    GroupBot,
    group_address,
    group_ref,
    message_address,
)
from src.server.contracts.message_refs import NotQuotable, message_ref
from src.tools.messaging.tools import (
    MAX_FILES,
    MAX_PATH_CHARS,
    MAX_TEXT_CHARS,
    status_text,
    text_too_long,
)

logger = logging.getLogger(__name__)

#: The artifact on a post's result, which the bot's chat draws as where it
#: answered.
THREAD_POST = "thread_post"


def _failed(code: str, message: str) -> tuple[str, None]:
    return status_text("failed", code, message), None



def call_key(config: Any, state: Optional[dict], tool_call_id: str) -> Optional[str]:
    """A post's request key, from the call that writes it: a provider may
    use one call id again in a later turn, so it is joined to the model
    message that made the call, as ``message_agent`` keys its messages."""
    from src.tools.agent_messages.tool import calling_message_id, message_id_for

    made_by = calling_message_id((state or {}).get("messages"), tool_call_id)
    run_id = ((config or {}).get("configurable") or {}).get("run_id")
    return message_id_for(made_by, run_id, tool_call_id)


def not_a_group() -> tuple[str, None]:
    """A target that is no group chat's address, where only one's is."""
    return _failed(
        "invalid_request",
        f"A target here is a {GROUP_CHAT}'s address, {GROUP_PREFIX}<handle>; omit it to post in "
        "this conversation.",
    )


async def _quoted(bot: GroupBot, reached: Any, quote: str) -> Optional[dict[str, Any]]:
    """The post of the chat ``quote`` names, quotable where ``reached`` posts: a
    message by a message, and by a comment its own message or another comment
    on it. Raises ``Unreached`` saying which target can quote it. None for
    the bot's own call with nothing by others since: it stands right above
    the answer already."""
    from src.server.database import thread_posts as posts_db
    from src.server.services.thread_handles import quoted_number
    from src.server.services.thread_posts.bot_reach import Unreached, refused

    try:
        number = await quoted_number(group_ref(quote), reached.handle, reached.thread_id)
    except NotQuotable as e:
        raise Unreached("invalid_request", str(e)) from None
    post = await posts_db.numbered(reached.thread_id, number)
    if post is None:
        raise refused("message_not_found", message_ref(reached.handle, number))
    if reached.top_id in (post["parent_id"], post["post_id"]) or (
        reached.top_id is None and post["parent_id"] is None
    ):
        own_call = str(post["to_bot_id"] or "") == bot.bot_id
        if own_call and not await posts_db.moved_on(post, bot.bot_id, reached.top_id):
            return None
        return post
    if post["parent_id"]:
        what = f"a comment on #{post['parent_number']}"
        target = message_address(reached.handle, post["parent_number"])
    else:
        what = f"not in the comments on #{reached.top_number}"
        target = group_address(reached.handle)
    raise Unreached(
        "invalid_request",
        f"#{number} is {what}, so nothing was sent. To quote it, use target {target}.",
    )


def _not_read(e: Any) -> tuple[str, None]:
    """A file a post could not carry, said so the bot can fix the call."""
    from src.server.services.report_back.agent_message import quote_name
    from src.server.services.thread_posts.stored_files import (
        BOT_FILE_MAX_BYTES,
        BOT_FILES_MAX_BYTES,
    )

    if e.why == "unavailable":
        return _failed(
            "unavailable",
            "Your files could not be read just now, so nothing was sent. "
            "Try again shortly, or send the text alone.",
        )
    path = f'"{quote_name(e.path)}"'
    if e.why == "too_large":
        return _failed(
            "invalid_request",
            f"With {path} the files go past the limit of {BOT_FILE_MAX_BYTES // 2**20} MB each "
            f"and {BOT_FILES_MAX_BYTES // 2**20} MB in all, so nothing was sent.",
        )
    return _failed(
        "invalid_request",
        f"There is no file you can send at {path}, so nothing was sent.",
    )


async def post_to_group(
    bot: GroupBot,
    target: str,
    text: str,
    files: list[str] | None,
    request_key: Optional[str],
    *,
    quote: Optional[str] = None,
    files_workspace_id: Optional[str] = None,
) -> tuple[str, dict[str, Any] | None]:
    """Post ``text`` in the group chat ``target`` names as ``bot``, under
    the message its number names (a comment's, under that comment's
    message), quoting the post ``quote``, with ``files`` from the workspace
    its turn runs in; what the model reads, and the ``thread_post`` artifact
    of a post written."""
    from src.server.database.agent_messages import read_thread
    from src.server.services.report_back.agent_message import quote_name
    from src.server.services.thread_posts.bot_reach import Unreached, reach, refused
    from src.server.services.thread_posts.service import BotMayNotPost, write_bot_post
    from src.server.services.thread_posts.stored_files import NotRead
    from src.server.utils.pg_sanitize import strip_pg_nul_str

    # Postgres takes no NUL in text, so it is dropped before the checks.
    text = strip_pg_nul_str(text) or ""
    paths = [p.strip() for p in files or [] if isinstance(p, str) and p.strip()]
    if paths and (files_workspace_id or "").strip():
        return _failed(
            "invalid_request",
            f"A {GROUP_CHAT} takes files from Home only, so nothing was sent. Put the file in "
            "Home and omit workspace_id.",
        )
    if not text.strip() and not paths:
        return _failed("invalid_request", "Nothing to send: pass the message as text.")
    if len(text) > MAX_TEXT_CHARS:
        return _failed("invalid_request", text_too_long(text))
    if len(paths) > MAX_FILES:
        return _failed(
            "invalid_request", f"{len(paths)} files given; a message carries at most {MAX_FILES}."
        )
    if too_long := [p for p in paths if len(p) > MAX_PATH_CHARS]:
        return _failed(
            "invalid_request",
            f"A file path is {len(too_long[0])} characters; the limit is {MAX_PATH_CHARS}.",
        )
    try:
        reached = await reach(bot, target)
        quoted = await _quoted(bot, reached, quote) if quote else None
        posted = await write_bot_post(
            bot,
            reached.thread_id,
            text,
            request_key=request_key,
            parent_id=reached.top_id,
            quote_id=quoted["post_id"] if quoted else None,
            files=list(dict.fromkeys(paths)),
        )
    except Unreached as e:
        return _failed(e.code, e.message)
    except BotMayNotPost as refusal:
        if refusal.reason == "quote_not_found" and quoted:
            e = refused("message_not_found", message_ref(reached.handle, quoted["number"]))
        else:
            e = refused(refusal.reason, group_ref(target))
        return _failed(e.code, e.message)
    except NotRead as e:
        return _not_read(e)
    thread = await read_thread(reached.thread_id) or {}
    workspace_name = thread.get("workspace_name")
    chat = group_address(reached.handle)
    where = chat if reached.top_number is None else (
        f"the comments on {message_address(reached.handle, reached.top_number)}"
    )
    sent = f"status: sent\nto: {where}, as {message_ref(reached.handle, posted.post.number)}"
    if posted.post.files:
        sent += "\nfiles: " + ", ".join(f'"{quote_name(f.name)}"' for f in posted.post.files)
    return (
        sent,
        {
            "type": THREAD_POST,
            "post_id": posted.post.post_id,
            "thread_id": reached.thread_id,
            "thread_handle": reached.handle,
            "thread_title": thread.get("title") or reached.title,
            "workspace_name": workspace_name,
            "parent_post_id": reached.top_id,
            # The bot's own chat draws the files it sent from these.
            "files": [
                {"file_id": f.file_id, "name": f.name, "mime_type": f.mime_type, "size": f.size}
                for f in posted.post.files
            ],
        },
    )
