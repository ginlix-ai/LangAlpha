"""One question answered beside a finished Claude Code turn, off the session's
prompt cache: what ``Reply`` is to an API thread.

The question goes as the CLI's side question (what its ``/btw`` sends), from a
launch of its own resumed on the session. The CLI sends the session's own
prompt, tools and messages with the question behind them, so the request opens
on what the turn cached, on the account the turn ran on. It runs no tool and
records nothing in the session. The CLI's own ``--prompt-suggestions`` sends
the same prefix, but its prompt is written for coding and rules out questions.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Mapping
from typing import TYPE_CHECKING, Any

from claude_agent_sdk import ClaudeSDKClient, RateLimitEvent

from harness.agent.claude_code.cli import launch, received
from harness.agent.claude_code.compaction import (
    cache_ttl,
    end_launch,
    meter,
    session_usage,
)
from harness.agent.claude_code.session import CheckpointSessionStore, SessionPin, SessionRecords
from harness.agent.claude_code.tools_bridge import SERVER, ToolResults
from harness.agent.middleware.compaction import CacheCold, Replied, warm

if TYPE_CHECKING:
    from harness.agent.claude_code.cli import RuntimeSpec
    from harness.agent.claude_code.launcher import Launcher
    from harness.agent.claude_code.plan import PlanWatch

logger = logging.getLogger(__name__)

#: How long the CLI may take to have our tools, and then to answer.
_TOOLS_S, _ANSWER_S = 10.0, 30.0


def unless_warm(records: SessionRecords, rules: Mapping[str, Any], *, model: str, effort: str | None, now: float) -> None:
    """Raise ``CacheCold`` unless the session's last request was cached, on
    ``model`` at ``effort``, and is recent: by the CLI's own records of it, and
    by what the turn's end kept (``ClaudeTurn.reading``), whose clock is this
    server's and not the computer's."""
    entries = records.get("entries") or []
    usage, ran_on = session_usage(entries)
    if usage is None:
        raise CacheCold("no_answer")
    if (ran_on, rules.get("model"), rules.get("effort")) != (model, model, effort):
        raise CacheCold("request_changed")
    if warm.expired(rules.get("requested_at"), cache_ttl(entries), now):
        raise CacheCold("expired")
    cached = (usage.get("cache_read_input_tokens") or 0) + (usage.get("cache_creation_input_tokens") or 0)
    if not warm.mostly_cached(cached, cached + (usage.get("input_tokens") or 0)):
        raise CacheCold("not_cached")


async def ask(
    spec: RuntimeSpec, pin: SessionPin, launcher: Launcher, question: str, *,
    plan: PlanWatch, thread_key: str, identity: str, records: SessionRecords,
) -> Replied:
    """Claude's answer to ``question``, "" when it gave none: a refused
    request, or one that called a tool. A used-up plan stops the launch as it
    stops a turn's."""
    prepared, client, _ = await launch(
        spec, pin, launcher, thread_key=thread_key, identity=identity, records=records,
        store=CheckpointSessionStore(), results=ToolResults(), query=_nothing(), plan=plan,
    )
    heard = asyncio.create_task(_hear(client, plan))
    try:
        async with asyncio.timeout(_TOOLS_S):
            await _tools_there(client, len(pin["tools"]))
        answer = await _control(client, {"subtype": "side_question", "question": question}, _ANSWER_S)
        counts = await _control(client, {"subtype": "get_usage", "skip_behaviors": True}, _TOOLS_S)
        used = (counts.get("session") or {}).get("model_usage") or {}
        # Before the close, which a cancellation can end first.
        await meter(spec, used)
    finally:
        heard.cancel()
        await asyncio.shield(end_launch(client, launcher, prepared))
    read = sum(c.get("cacheReadInputTokens") or 0 for c in used.values())
    sent = sum((c.get("inputTokens") or 0) + (c.get("cacheCreationInputTokens") or 0) for c in used.values()) + read
    # What the CLI wrote itself, an error's text say, it marks synthetic.
    text = "" if answer.get("synthetic") else str(answer.get("response") or "").strip()
    logger.info("[ClaudeCode] aside: %d in, %d cached", sent, read)
    return Replied(text, sent, read)


async def _nothing() -> AsyncIterator[dict[str, Any]]:
    """No prompt: the CLI resumes the session and waits. ``None`` would have
    it carry on an interrupted turn."""
    return
    yield {}  # pragma: no cover


async def _tools_there(client: ClaudeSDKClient, count: int) -> None:
    """Wait until the CLI holds the session's tools. It answers before that
    too, on a request with none, which reads nothing of the cache; and it
    lists no server at all until ours has connected."""
    while True:
        servers = (await client.get_mcp_status()).get("mcpServers") or []
        ours: Mapping[str, Any] = next((s for s in servers if s.get("name") == SERVER), {})
        if ours.get("status") == "connected" and len(ours.get("tools") or []) == count:
            return
        await asyncio.sleep(0.02)


async def _control(client: ClaudeSDKClient, request: dict[str, Any], timeout: float) -> dict[str, Any]:
    """A control request the SDK has no method for. A wait past ``timeout`` is
    a ``TimeoutError``, which the SDK's own, set to end later, is not."""
    query = client._query  # noqa: SLF001 - pinned exactly, as the transport's internals are
    if query is None:
        raise RuntimeError("the CLI is not connected")
    async with asyncio.timeout(timeout):
        return await query._send_control_request(request, timeout=timeout + 5) or {}  # noqa: SLF001


async def _hear(client: ClaudeSDKClient, plan: PlanWatch) -> None:
    """Keep what the CLI reports of the Claude plan, as a turn does."""
    try:
        async for message in received(client):
            if isinstance(message, RateLimitEvent):
                plan.seen(message)
    except Exception:  # noqa: BLE001 - the question's own request fails with the CLI
        logger.debug("[ClaudeCode] the aside's stream ended", exc_info=True)
