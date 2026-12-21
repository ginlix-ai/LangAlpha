"""A call's answer when the bot never posted one: its turn's final text.

A turn that answers a call in a bot's conversation is stamped at its start
(``MENTION_RUN_META``, the call), and so is a turn that continues it
(``carry.carried_mention``). When it completes, its finalize writes a
``mention_fallback`` job in the same transaction, ``bot_call_fallback`` for
a call delivered as ``bot_call`` (``hook_jobs.CALL_HOOK``)
(``hook_jobs.build_finalize_jobs``), and this executor posts the turn's
final text where the call is answered, unless a post of the bot's answers
it (``answers_post_id``, written from ``GroupBot.answers``). That is how a
bot that gives one answer a turn answers, as a chat app's bot does; a turn
that failed or was stopped posts nothing. A turn that also took in words
owed an answer elsewhere, such as its owner's private message, posts
nothing either, as its text may carry them: the call goes to the bot once
more, for a turn of its own.

Everything it decides by is in Postgres (the run's row, its checkpoint, the
chat's posts), so any worker may run it, and the post's request key is the
call's and the bot's: a second job for it finds the first post and writes
none. The bot is the conversation's, as a call may go to several.
"""

from __future__ import annotations

import logging
from typing import Any, Optional

from langchain_core.messages import AIMessage, ToolMessage

from src.llms.reply_end import noted_text, replies, whole_text
from src.server.contracts.group_chat import GroupBot
from src.server.database import thread_posts as posts_db
from src.server.database.conversation import get_thread_auth_meta
from src.server.database.runs.hook_jobs import CALL_FALLBACK_HOOK, MENTION_FALLBACK_HOOK
from src.server.database.shared_workspaces import is_holder
from src.server.models.thread_post import POST_MAX
from src.server.utils.assistant_content import is_close_out_reply
from src.server.utils.pg_sanitize import strip_pg_nul_str

logger = logging.getLogger(__name__)


def final_text(messages: list[Any]) -> str:
    """The text of the turn's last model message, when it is an answer: one
    that calls no tool, under a note when it stopped short. A plan's
    close-out runs after the answer and is hidden, so it is read past."""
    last = messages[-1] if messages else None
    written = replies(messages)
    reply = next(written, None)
    # Only one that ends this turn: past a new question lies an old answer.
    if isinstance(last, ToolMessage) and reply and is_close_out_reply(reply[-1]):
        reply = next(written, None)
    elif not isinstance(last, AIMessage):
        return ""
    if not reply or reply[-1].tool_calls:
        return ""
    # Postgres takes no NUL in text; a text of nothing else is no answer.
    return noted_text(reply[-1], (strip_pg_nul_str(whole_text(reply)) or "").strip())


def clipped(text: str) -> str:
    return text if len(text) <= POST_MAX else text[: POST_MAX - 6].rstrip() + " [...]"


async def _final_text(thread_id: str, run_id: str) -> Optional[str]:
    from src.server.services.history.reader import CheckpointHistoryReader

    state = await CheckpointHistoryReader.get_instance().aget_run_state(thread_id, run_id)
    if state is None:
        return None
    return final_text(list((state.values or {}).get("messages") or ()))


async def execute(job: dict) -> None:
    from src.server.services.thread_posts.service import BotMayNotPost, write_bot_post

    payload = job.get("payload") or {}
    run_id, thread_id = str(payload["run_id"]), str(payload["thread_id"])
    post_id = str(payload["post_id"])
    call = await posts_db.get_post(post_id)
    meta = await get_thread_auth_meta(thread_id)
    bot_id = str(meta.get("bot_id") or "") if meta else ""
    if call is None or bot_id not in {b["bot_id"] for b in call.get("to_bots") or ()}:
        return
    # The bot's owner is its conversation's, which the turn's sender is not
    # for a workspace bot: its caller sends each of its turns.
    owner_id = str(meta["user_id"])
    caller = str(call["user_id"]) if call.get("user_id") else None
    shared = is_holder(owner_id)
    source_id = str(call["thread_id"])
    if shared and meta["bot_chat_id"] != source_id:
        # Only the bot's conversation for that chat answers its calls, as
        # their delivery reads it (``report_back.mention``).
        return
    bot = GroupBot(
        bot_id,
        owner_id,
        answers=post_id,
        caller=caller if shared or caller != owner_id else None,
        shared=shared,
    )
    if await posts_db.answered(bot.bot_id, post_id):
        return
    if payload.get("mixed"):
        again = await posts_db.call_again(post_id, bot.bot_id, source_id)
        logger.info("[mention_fallback] run %s took in other words; call sent again: %s", run_id, again)
        return
    text = await _final_text(thread_id, run_id)
    if not text:
        logger.info("[mention_fallback] run %s ended with no answer to post", run_id)
        return
    # A call from comments, or on a spot, is answered under its message.
    parent_id = call.get("parent_id") or call.get("spot_root_id") or None
    try:
        # An owner's account that cannot be read raises, which retries the
        # job, rather than reading as a seat lost and dropping the answer.
        posted = await write_bot_post(
            bot,
            source_id,
            clipped(text),
            request_key=posts_db.fallback_key(post_id, bot.bot_id),
            unknown_raises=True,
            parent_id=parent_id,
            # The bot could not choose to: others wrote since, so the answer
            # says which call it answers.
            quote_id=post_id if await posts_db.moved_on(call, bot.bot_id, parent_id) else None,
        )
    except BotMayNotPost as refused:
        if refused.reason == "access_changed":
            # Nobody judged it as it is now: the job asks again.
            raise
        logger.info(
            "[mention_fallback] run %s posts nothing to %s: %s", run_id, source_id, refused.reason
        )
        return
    logger.info(
        "[mention_fallback] run %s posted %s to %s", run_id, posted.post.post_id, source_id
    )


def register_outbox_executors() -> None:
    from src.server.ports.outbox import register_hook_executor

    # One executor for both: the old type's rows are a person's call to their
    # own one bot, which it reads the same (``hook_jobs.CALL_HOOK``).
    register_hook_executor(MENTION_FALLBACK_HOOK, execute)
    register_hook_executor(CALL_FALLBACK_HOOK, execute)
