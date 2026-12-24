"""The Chief of Staff's hand-off tool: how Home's agent gives a workspace's analyst work.

Each workspace has its own agent, its analyst, and the Chief of Staff in Home
hands work to them rather than doing it in their folders. A hand-off names
its workspace, or in a bot's conversation goes to the one the bot hands work
to: a new one is created first with ``la workspaces create``, which asks the
user in the app unless they let it create workspaces without asking, so the
user agrees to the workspace before any work is handed to it.
Listing, reading, stopping and deleting workspaces and threads go through
``la`` too, from the agent's Bash.
"""

from typing import Annotated, Any

from langchain.tools import InjectedState
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import tool
from langgraph.types import Command
from pydantic import BaseModel, model_validator

from harness.agent.middleware.preapproval import preapproved
from src.llms.reasoning import DelegatedEffort
from src.server.contracts.handoff_keys import BOT_HANDS_TO_CONFIG_KEY
from src.tools.agent_messages.target import thread_ref
from src.tools.secretary._commands import (
    HANDOFF_TOOL_NAME,
    InjectedToolCallId,
    error_command,
)
from src.tools.secretary.dispatch import dispatch


class _DelegateInput(BaseModel):
    """The tool's arguments, as its signature names them, read from a saved
    call under the names it was made under too: a call paused on its card
    across a rename is run again with its saved arguments."""

    question: str
    workspace_id: str | None = None
    target: str | None = None
    report_back: bool = True
    model: str | None = None
    effort: DelegatedEffort | None = None
    state: Annotated[dict, InjectedState]
    tool_call_id: Annotated[str, InjectedToolCallId] = ""

    @model_validator(mode="before")
    @classmethod
    def _earlier_names(cls, data: Any) -> Any:
        if not isinstance(data, dict) or "thread_id" not in data:
            return data
        named = dict(data)
        earlier = named.pop("thread_id")
        if named.get("target") is None:
            named["target"] = earlier
        return named


@tool(HANDOFF_TOOL_NAME, args_schema=_DelegateInput)
async def delegate_to_analyst(
    question: str,
    config: RunnableConfig,
    state: Annotated[dict, InjectedState],
    workspace_id: str | None = None,
    target: str | None = None,
    report_back: bool = True,
    model: str | None = None,
    effort: DelegatedEffort | None = None,
    tool_call_id: Annotated[str, InjectedToolCallId] = "",
) -> Command:
    """Hand work to a workspace's analyst, who does it there in the background unless the user declines.

    Needs workspace_id or target, except in a bot's conversation that hands
    work to a workspace, where leaving both out hands off there. A workspace
    that does not exist yet is created with `la workspaces create` first.

    Args:
        question: The task, written for the analyst, who does not see this conversation.
        workspace_id: The workspace whose analyst starts a new thread. Ignored with target. Omit it in a bot's conversation to use the workspace the bot hands work to.
        target: An analyst's conversation to continue, by its handle. A thread id or a link to it also works. While it is mid-turn, the analyst takes the task in before its next step, or as its next turn if that one ends first.
        report_back: Leave True to be told when the analyst finishes, is stopped or fails.
            False only when the user asks for no report, or will follow the work in that
            workspace themselves.
        model: A model name from `la models list`. Pass one only when the user asks for a
            model or a skill's procedure names one; it stays the thread's model for later
            turns. Omitted, the turn runs the thread's own model, or the user's default on
            a new thread. A thread mid-turn takes it only into a turn already running that
            model, and otherwise refuses it until that turn ends.
        effort: Reasoning effort for this and later turns on the analyst's thread.
            Omit to keep the thread's own effort or the user's default. A level the
            model lacks runs at the next one below, and the result says which.
            A thread mid-turn refuses a named effort until that turn ends.

    Returns:
        The analyst's thread and its handle, which target and `la` take; still running. Its report_back field says whether a report-back is coming.
    """
    if not target:
        # A bot's conversation hands to its workspace; dispatch checks it as
        # it checks a named one.
        workspace_id = workspace_id or (config.get("configurable") or {}).get(
            BOT_HANDS_TO_CONFIG_KEY
        )
        if not workspace_id:
            return error_command(
                "No workspace named. Pass workspace_id, or target to continue "
                "a thread. For work no workspace covers, create one with "
                "`la workspaces create` first, then hand off to it.",
                tool_call_id,
            )
    # Read as message_agent reads its target, so a link to the thread works too.
    thread = (thread_ref(target) or target) if target else None
    return await dispatch(
        question, config, workspace_id, thread, report_back, tool_call_id,
        preapproved=preapproved(state, tool_call_id), model=model, effort=effort,
    )


CHIEF_OF_STAFF_TOOLS = [delegate_to_analyst]
