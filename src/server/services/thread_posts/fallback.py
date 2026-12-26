"""A call's answer when the bot never posted one: its turn's final text.

A turn that answers a call in a bot's conversation is stamped at its start
(``MENTION_RUN_META``, the call), and so is a turn that continues it
(``carry.carried_mention``). When it completes, its finalize writes a
``mention_fallback`` job in the same transaction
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
call's: a second job for it finds the first post and writes none.
"""

from __future__ import annotations

import logging
from typing import Any, Optional

from langchain_core.messages import AIMessage, ToolMessage

from src.llms.reply_end import noted_text, replies, whole_text
from src.server.contracts.group_chat import GroupBot
from src.server.database import thread_posts as posts_db
from src.server.database.runs.hook_jobs import MENTION_FALLBACK_HOOK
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
    if call is None or not call.get("to_bot_id"):
        return
    bot = GroupBot(str(call["to_bot_id"]), str(payload["user_id"]), answers=post_id)
    source_id = str(call["thread_id"])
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
            request_key=f"{posts_db.FALLBACK_KEY}{post_id}",
            unknown_raises=True,
            parent_id=parent_id,
            # The bot could not choose to: others wrote since, so the answer
            # says which call it answers.
            quote_id=post_id if await posts_db.moved_on(call, bot.bot_id, parent_id) else None,
        )
    except BotMayNotPost as refused:
        logger.info(
            "[mention_fallback] run %s posts nothing to %s: %s", run_id, source_id, refused.reason
        )
        return
    logger.info(
        "[mention_fallback] run %s posted %s to %s", run_id, posted.post.post_id, source_id
    )


def register_outbox_executors() -> None:
    from src.server.ports.outbox import register_hook_executor

    register_hook_executor(MENTION_FALLBACK_HOOK, execute)
