"""Answers a call its reply was cut off in, instead of running it."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable

from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ToolCallRequest
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.types import Command

from harness.agent.limits import REFUSAL_KEY
from src.llms.reply_end import EarlyEnd, unfinished_call

logger = logging.getLogger(__name__)

_NOT_RUN: dict[EarlyEnd, str] = {
    "length": (
        "Not run: your reply reached its output limit inside this call, so its "
        "arguments are incomplete. Call again with less in one call; build a long "
        "file over several calls."
    ),
    "refusal": "Not run: this reply was stopped before it finished.",
}


class UnfinishedCallMiddleware(AgentMiddleware):
    """Refuses a tool call whose arguments never finished.

    It goes outside the middleware that acts on a call before its tool runs,
    beside ``TimeUpToolStopMiddleware`` and for the same reason. The call stays
    in history with its answer, so the model sees what it sent and why nothing
    came of it. Tagged as a refusal, which ends a run that keeps repeating one
    (``RepeatCallGuardMiddleware``). Approvals never see such a call
    (``runnable_calls``).

    On a Claude Code turn the CLI answers a call it could not parse itself, so
    only a whole one at the very limit comes here, refused as on any turn.
    """

    # Async only, as ``TimeUpToolStopMiddleware``'s is.
    async def awrap_tool_call(
        self,
        request: ToolCallRequest,
        handler: Callable[[ToolCallRequest], Awaitable[ToolMessage | Command]],
    ) -> ToolMessage | Command:
        call = request.tool_call
        state = request.state if isinstance(request.state, dict) else {}
        reply = next(
            (m for m in reversed(state.get("messages") or ()) if isinstance(m, AIMessage)), None
        )
        end = unfinished_call(reply, call.get("id")) if reply is not None else None
        if end is None:
            return await handler(request)
        logger.warning("[UnfinishedCall] %s not run: the reply ended by %s", call.get("name"), end)
        return ToolMessage(
            content=_NOT_RUN[end],
            tool_call_id=call.get("id"),
            name=call.get("name", ""),
            status="error",
            additional_kwargs={REFUSAL_KEY: "unfinished"},
        )
