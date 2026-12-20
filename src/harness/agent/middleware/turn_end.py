"""Ending the run on a tool result: a bot's final message, a quiet wake turn.

A tool marks a result that ends the turn by setting ``ENDS_TURN`` in its
artifact. The turn ends once that result's step is done: the step's other
calls still ran, and no model call follows. The Claude Code runtime reads the
same predicates (``RuntimeSpec.ends_turn`` and ``ends_round``).

A step that brought the user's reply to a pause (``USER_REPLIED``: an answer
to ``AskUserQuestion``, a declined hand-off, a rejected order) goes on: what
they said is new to answer.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from langchain.agents.middleware.types import AgentMiddleware, hook_config
from langchain_core.messages import ToolMessage

from harness.agent.middleware.repeat_guard import tool_rounds
from harness.agent.wire import ENDS_TURN, USER_REPLIED


def _marked(message: Any, key: str) -> bool:
    if not isinstance(message, ToolMessage):
        return False
    artifact = message.artifact
    return isinstance(artifact, Mapping) and artifact.get(key) is True


def ends_turn(message: Any) -> bool:
    """Whether ``message`` is a tool result whose artifact sets ``ENDS_TURN``."""
    return _marked(message, ENDS_TURN)


def ending_round(messages: Sequence[Any]) -> bool:
    """Whether the last round of tool calls ends the turn.

    Only a round with nothing after its results: anything there is something
    new to answer.
    """
    latest = next(tool_rounds(messages), None)
    if latest is None:
        return False
    results = latest[1]
    return any(ends_turn(m) for m in results) and not any(_marked(m, USER_REPLIED) for m in results)


def _messages(state: Any) -> Sequence[Any]:
    messages = state.get("messages") if isinstance(state, dict) else None
    return messages or ()


class TurnEndGuardMiddleware(AgentMiddleware):
    """Ends the run after a step whose results end the turn.

    Before the model rather than from the tool, as ``RepeatCallGuardMiddleware``
    does: a ``Command(goto=END)`` from a tool is one branch beside the tool
    node's own edge back to the model, which is called anyway. Placed ahead
    of the credit gate, steering and the context rows, so a model call that
    never happens takes in no steer or report and writes no row. What arrived
    during the step is taken in by the next turn, or by this run if the
    background orchestrator re-enters it to hand that over.
    """

    @hook_config(can_jump_to=["end"])
    async def abefore_model(self, state: Any, runtime: Any = None) -> dict[str, Any] | None:
        return {"jump_to": "end"} if ending_round(_messages(state)) else None

    @hook_config(can_jump_to=["end"])
    def before_model(self, state: Any, runtime: Any = None) -> dict[str, Any] | None:
        return {"jump_to": "end"} if ending_round(_messages(state)) else None


__all__ = ["TurnEndGuardMiddleware", "ending_round", "ends_turn"]
