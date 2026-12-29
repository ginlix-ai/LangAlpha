"""Predicting a person's next message after a completed turn, the
``prompt_suggestion`` outbox job.

Best effort throughout: nobody asked for a suggestion, so any failure drops it
with a log line, and a job is worked once: one handed out again, its worker
gone, may already have paid for its call. It holds nothing on the thread:
a message sent meanwhile starts its turn as always, and the suggestion, whose
run is then no longer the latest, is thrown away.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Coroutine
from contextlib import AsyncExitStack
from typing import Any

from fastapi import HTTPException

from harness.agent.middleware.compaction import CacheCold, NoCompaction, Replied
from src.llms.claude_code import ClaudeTurnFailed
from src.server.handlers.thread_maintenance import _recorded, _resolver, _thread_agent
from src.server.services.computer_manager import SandboxNotRunning, attach_only
from src.server.services.features import user_feature_enabled
from src.server.services.persistence.between_turns import BetweenTurns, charged_beside
from src.server.services.prompt_suggestion import store
from src.server.services.prompt_suggestion.context import FEATURE, Context
from src.server.services.prompt_suggestion.digest import digest, member_names
from src.server.services.prompt_suggestion.prompt import (
    digest_prompt,
    digest_system_prompt,
    offerable,
    thread_prompt,
)

logger = logging.getLogger(__name__)

# Under the job's lease, so no other worker takes it up while it runs.
_TIMEOUT_S = 45.0
#: The least of a thread call's prompt the cache must have given back.
_MIN_READ_SHARE = 0.5
#: How often a call still going looks for a run started since.
_POLL_S = 2.0


class _Skip(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


async def execute(job: dict[str, Any]) -> None:
    payload = job.get("payload") or {}
    thread_id, run_id, user_id = (str(payload[k]) for k in ("thread_id", "run_id", "user_id"))
    context: Context = payload["context"]
    try:
        async with asyncio.timeout(_TIMEOUT_S):
            # A claim another build handed back unworked is not counted.
            if job["attempts"] - (payload.get("waited") or 0) > 1:
                raise _Skip("worked_before")
            await _still_latest(thread_id, run_id)
            await _has_composer(thread_id, user_id)
            # The turn stamped its choice as it began, maybe long ago.
            if not await user_feature_enabled(user_id, FEATURE):
                raise _Skip("turned_off")
            # Read for the digest too, which with Redis out has nowhere to go.
            if await store.paused(thread_id) and context != "digest":
                raise _Skip("paused")
            reply = await _predict(thread_id, run_id, user_id, context, payload.get("reply_payer"))
            text = offerable(reply)
            if text is None:
                raise _Skip("nothing_to_offer")
            await _has_composer(thread_id, user_id)
            await _still_latest(thread_id, run_id)
            await store.offer(thread_id, user_id, {"run_id": run_id, "text": text})
    except _Skip as skip:
        _log("skip", thread_id, context, skip.reason)
    except CacheCold as cold:
        _log("skip", thread_id, context, f"cache_{cold.reason}")
    except NoCompaction:
        _log("skip", thread_id, context, "compaction_off")
    except ClaudeTurnFailed as failed:
        _log("skip", thread_id, context, f"claude_code_{failed.kind}")
    except SandboxNotRunning:
        _log("skip", thread_id, context, "computer_stopped")
    except HTTPException as e:
        _log("skip", thread_id, context, f"refused_{e.status_code}")
    except TimeoutError:
        _log("skip", thread_id, context, "timeout")
        if context != "digest":
            # Likely paid for, and the next turn's would take as long.
            await store.pause(thread_id)
    except Exception:
        logger.warning("[Suggestion] failed thread_id=%s", thread_id, exc_info=True)
    else:
        _log("offered", thread_id, context, "-")


def _log(event: str, thread_id: str, context: Context, reason: str) -> None:
    logger.info("[Suggestion] %s context=%s reason=%s thread_id=%s", event, context, reason, thread_id)


async def _still_latest(thread_id: str, run_id: str) -> None:
    from src.server.database.runs import lifecycle as tl_db

    if str(await tl_db.get_latest_run_id(thread_id)) != run_id:
        raise _Skip("superseded")


async def _unless_superseded(ask: Coroutine[Any, Any, Replied], thread_id: str, run_id: str) -> Replied:
    """``ask``'s answer, given up once a newer run starts: a Claude Code call
    holds one of the computer's CLI slots, which that run may be waiting for."""
    task = asyncio.ensure_future(ask)
    try:
        while not (await asyncio.wait({task}, timeout=_POLL_S))[0]:
            await _still_latest(thread_id, run_id)
        return task.result()
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def _has_composer(thread_id: str, user_id: str) -> None:
    """Refused as a request of theirs is where they no longer reach the
    thread, a member who left a shared workspace since the turn, say."""
    from src.server.database.conversation import threads_read
    from src.server.services.shared_workspaces.access import thread_access

    meta = await threads_read.get_thread_auth_meta(thread_id)
    await thread_access(thread_id, user_id, meta=meta)
    if meta and meta["is_side_chat"]:
        raise _Skip("side_chat")


async def _predict(
    thread_id: str, run_id: str, user_id: str, context: Context, reply_payer: str | None
) -> str:
    if context == "digest":
        return await _from_digest(thread_id, run_id, user_id, reply_payer)
    try:
        replied = await _unless_superseded(_from_thread(thread_id, user_id, reply_payer), thread_id, run_id)
    except CacheCold as cold:
        if context == "auto_thread" and cold.reason == "unreported":
            return await _from_digest(thread_id, run_id, user_id, reply_payer)
        raise
    if replied.cached_tokens < _MIN_READ_SHARE * replied.input_tokens:
        logger.warning(
            "[Suggestion] cache miss thread_id=%s input=%d cached=%d",
            thread_id, replied.input_tokens, replied.cached_tokens,
        )
        await store.pause(thread_id)
    return replied.text


async def _app_language(user_id: str) -> str | None:
    """What the person set the app to, for a conversation that shows no
    language of theirs. Read now, not off the run: they may have changed it."""
    from src.server.database.user import get_user

    return (await get_user(user_id) or {}).get("locale")


async def _named_among_others(messages: list[Any], user_id: str) -> str | None:
    """The name the sender tags in ``messages`` give the user, where another
    member wrote too. Compaction may have left none of the user's own."""
    from src.server.services.shared_workspaces.turn import member_sender

    names = member_names(messages)
    if not names.keys() - {user_id}:
        return None
    return names.get(user_id) or (await member_sender(user_id)).name


async def _from_digest(thread_id: str, run_id: str, user_id: str, reply_payer: str | None) -> str:
    from src.server import runtime
    from src.server.services.history.reader import CheckpointHistoryReader

    if runtime.llm_service is None:
        raise _Skip("no_model")
    state = await CheckpointHistoryReader.get_instance().aget_run_state(thread_id, run_id)
    messages = ((state.values if state else None) or {}).get("messages") or []
    settings = runtime.agent_config.prompt_suggestions
    text = digest(
        messages, user_id=user_id, exchange_count=settings.digest_exchanges, tokens=settings.digest_tokens
    )
    if not text:
        raise _Skip("no_answer")
    return await runtime.llm_service.complete(
        user_id=user_id,
        system_prompt=digest_system_prompt(
            await _app_language(user_id), shared=bool(member_names(messages).keys() - {user_id})
        ),
        user_prompt=digest_prompt(text),
        slot="background",
        waited_on=True,
        reasoning_effort="low",
        between_turns=BetweenTurns(thread_id, "prompt_suggestion", reply_payer),
    )


async def _from_thread(thread_id: str, user_id: str, reply_payer: str | None) -> Replied:
    """One more message on the thread's own request, built as its next turn's
    would be, on the model and account the thread runs on or not at all."""
    from src.server.services.llm import thread_model
    from src.server.services.thread_agent import thread_route

    meta, route = await thread_route(thread_id, user_id)
    config = await thread_model.resolve_turn_config(
        user_id,
        thread_id,
        named=None,
        held=meta.get("llm_model"),
        fall_back=False,
        clear_dead=False,
        resolve=await _resolver(user_id, thread_id, meta, route),
    )
    language = await _app_language(user_id)
    async with AsyncExitStack() as held:
        with attach_only():
            agent = await _thread_agent(
                thread_id, "prompt_suggestion", config=config, user_id=user_id, held=held, route=route
            )
            asked = thread_prompt(language, await _named_among_others(agent.messages, user_id))
            async with _recorded(agent, "prompt_suggestion", charged=charged_beside(reply_payer)):
                return await agent.reply(asked)


def register_outbox_executors() -> None:
    from src.server.database.runs.hook_jobs import PROMPT_SUGGESTION_HOOK
    from src.server.ports.outbox import register_hook_executor

    register_hook_executor(PROMPT_SUGGESTION_HOOK, execute)
