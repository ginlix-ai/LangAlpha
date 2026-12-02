"""Calls the user approved in advance, recorded when the model proposes them.

A subclass reads its own setting after a model call and records which of the
calls it holds need no card. The tool reads the record from the thread state
when it runs, never the setting: a tool that paused re-runs from the top on
resume, so a setting changed while its card was pending would otherwise skip
an answer the user already gave. A Claude Code turn holds a call of a tool in
``held_tools`` until this hook has run, as a langalpha turn's calls run after
it.
"""

from typing import Annotated, Any

from langchain.agents.middleware import AgentMiddleware, AgentState
from langchain.agents.middleware.types import PrivateStateAttr
from typing_extensions import NotRequired


class PreapprovedCallsState(AgentState):
    # Every model call proposing a held call rewrites this list, and only
    # those tools read it, so an id left from an earlier model call can only
    # meet a tool that never looks.
    preapproved_calls: NotRequired[Annotated[list[str], PrivateStateAttr]]


class PreapprovalMiddleware(AgentMiddleware):
    """Records which of a model call's calls of ``held_tools`` need no card."""

    state_schema = PreapprovedCallsState
    held_tools: frozenset[str] = frozenset()


def preapproved(state: dict[str, Any], tool_call_id: str) -> bool:
    """Whether this call was approved in advance when the model proposed it."""
    return tool_call_id in (state.get("preapproved_calls") or ())
