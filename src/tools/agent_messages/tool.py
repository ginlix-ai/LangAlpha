"""``message_agent``: a main agent's own words to the agent of another of the
user's conversations.

Bound to every main agent, analyst and Chief of Staff alike, never to a
subagent, which answers its parent and has no thread of its own. The two
descriptions differ only in the reach sentence; the server checks the reach
itself (``services/agent_messages.py``). The model reads one line; the web
draws the message's slip from the artifact beside it.
"""

from __future__ import annotations

import logging
import uuid
from typing import Annotated, Any, Optional

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, InjectedToolCallId, StructuredTool
from langgraph.prebuilt import InjectedState
from pydantic import BaseModel, Field

from src.tools.agent_messages.target import thread_ref

logger = logging.getLogger(__name__)

TOOL_NAME = "message_agent"

#: The longest message a call takes: past it the schema refuses the call.
MESSAGE_MAX = 20_000

_SUMMARY = """\
Send a message to the agent in another of the user's conversations. Use it to report to a conversation that asked for your result, or to ask or tell another conversation something it needs. Your reply here does not reach it, so nothing arrives unless you send it."""

_ANALYST_REACH = """\
Reaches the conversations on this computer, the user's Chief of Staff conversations, and the conversation that started this turn or saved the automation running it. It does not reach the user."""

_CHIEF_OF_STAFF_REACH = """\
Reaches the user's other Chief of Staff conversations, and the conversation that started this turn or saved the automation running it, not an analyst's. It does not reach the user."""

_REST = """\
An idle conversation starts a turn to read the message, so send only what is worth that turn.

Args:
    to: The conversation's handle or thread id (`../.agents/threads.jsonl` lists both), or a link to it.
    message: What to say, complete on its own: the reader starts without this conversation.

Returns:
    Whether it was sent, not an answer.

An answer, if the reader sends one, arrives as a message in this conversation, mid-turn if you are still working, so carry on or end the turn."""

#: The description each role reads.
DESCRIPTIONS = {
    "analyst": f"{_SUMMARY}\n\n{_ANALYST_REACH} {_REST}",
    "chief_of_staff": f"{_SUMMARY}\n\n{_CHIEF_OF_STAFF_REACH} {_REST}",
}

#: What the model reads back, by the server's refusal.
_SENT = "Sent to thread {to}."
_NOT_SENT = {
    "not_found": "Not sent: no conversation has the thread id {to}; ../.agents/threads.jsonl lists them.",
    "self": "Not sent: {to} is this conversation.",
    "other_computer": "Not sent: that conversation is on another computer, which messages do not reach.",
    "analyst_thread": "Not sent: that is an analyst's conversation. Use delegate_to_analyst to give it work.",
    "archived": "Not sent: that conversation is archived or deleted.",
    "bad_target": 'Not sent: "to" is not a handle, a thread id or a link to a conversation.',
    "loop_limit": (
        "Not sent: these two conversations have exchanged {n} messages since the user "
        "last wrote in either, the most allowed. Leave the rest to the user."
    ),
    "failed": "Not sent: the message could not be stored. Try again.",
}

# A call's message id, so a call run again sends once.
_MESSAGE_NS = uuid.UUID("9c3e5f1a-7b2d-4e80-a6c4-1d8f0b2e7a53")


def message_id_for(
    model_message_id: str | None, run_id: str | None, tool_call_id: str | None
) -> str | None:
    """The id of the message a call sends: from the model message that made
    the call, which a Retry running the saved call again under a new run
    keeps, joined to the call id, since a provider may reuse call ids across
    turns; from the run when the model message has no id. None with neither,
    and the send then takes a random one."""
    origin = model_message_id or run_id
    if not origin or not tool_call_id:
        return None
    return str(uuid.uuid5(_MESSAGE_NS, f"{origin}:{tool_call_id}"))


def calling_message_id(messages: Any, tool_call_id: str | None) -> str | None:
    """The id of the model message among ``messages`` that made the call."""
    if not tool_call_id or not isinstance(messages, list):
        return None
    for message in reversed(messages):
        calls = getattr(message, "tool_calls", None) or []
        if any(call.get("id") == tool_call_id for call in calls):
            return getattr(message, "id", None) or None
    return None


class MessageAgentInput(BaseModel):
    to: str
    message: str = Field(min_length=1, max_length=MESSAGE_MAX)
    tool_call_id: Annotated[str, InjectedToolCallId]
    state: Annotated[Optional[dict], InjectedState] = None


def result_line(refusal: str | None, to: str | None) -> str:
    """The line the model reads for a send that went, or was refused."""
    from src.server.services.agent_messages import PAIR_LIMIT

    if refusal is None:
        return _SENT.format(to=to)
    return _NOT_SENT[refusal].format(to=to, n=PAIR_LIMIT)


def _artifact(result: Any) -> dict[str, Any]:
    """What the app reads of a send (``agent_messages.SendResult``)."""
    return {
        "thread_id": result.thread_id,
        "status": "sent" if result.sent else "not_sent",
        "reason": result.refusal,
        "message_id": result.message_id,
        "title": result.title,
        "workspace_name": result.workspace_name,
        "home": result.home,
    }


def build_message_agent_tool(role: str) -> BaseTool:
    """The tool for a main agent of ``role``, which picks its description and
    the reach the server checks."""

    async def message_agent(
        to: str,
        message: str,
        tool_call_id: str,
        config: RunnableConfig,
        state: Optional[dict] = None,
    ) -> tuple[str, dict[str, Any]]:
        from src.server.services import agent_messages, thread_handles
        from src.server.services.turn_origin import CONFIG_KEY
        from src.server.utils.pg_sanitize import normalize_uuid

        configurable = (config or {}).get("configurable") or {}
        user_id = configurable.get("user_id")
        sender = configurable.get("thread_id")
        run_id = configurable.get("run_id")
        ref = thread_ref(to)
        made_by = calling_message_id((state or {}).get("messages"), tool_call_id)
        message_id = message_id_for(made_by, run_id, tool_call_id) or str(uuid.uuid4())
        # A thread id names itself; a handle, bare or as the link the agent
        # writes for a thread, is resolved, and shown as it resolved.
        target, handle = normalize_uuid(ref), None

        def unknown_handle() -> tuple[str, dict[str, Any]]:
            refused = agent_messages.SendResult(None, "not_found")
            why = thread_handles.unknown(ref)
            return f"Not sent: {why[:1].lower()}{why[1:]}", _artifact(refused)

        if target is None and ref is not None and user_id:
            found = await thread_handles.resolve(str(user_id), ref)
            if found is None:
                return unknown_handle()
            target, handle = found.thread_id, found.handle
        if not user_id or not sender:
            result = agent_messages.SendResult(target, "failed")
        else:
            try:
                result = await agent_messages.send(
                    user_id=str(user_id),
                    role=role,
                    sender_thread_id=str(sender),
                    run_id=str(run_id) if run_id else None,
                    origin=configurable.get(CONFIG_KEY),
                    target_thread_id=target,
                    text=message,
                    message_id=message_id,
                )
            except Exception:
                logger.warning(
                    f"[AGENT_MESSAGE] Sending from {sender} to {to!r} failed", exc_info=True
                )
                result = agent_messages.SendResult(target, "failed")
        if handle is not None and result.refusal == "not_found":
            # A handle resolves across the shared workspaces the user reaches;
            # one the send cannot find reads as one that names nothing, so
            # neither its existence nor its thread id is given away.
            return unknown_handle()
        shown = result.thread_id
        if result.refusal in (None, "self") and result.thread_id:
            # Shown to the agent as every thread is, by its handle.
            shown = handle or await thread_handles.shown_one(result.thread_id)
        return result_line(result.refusal, shown), _artifact(result)

    return StructuredTool.from_function(
        coroutine=message_agent,
        name=TOOL_NAME,
        description=DESCRIPTIONS[role],
        args_schema=MessageAgentInput,
        response_format="content_and_artifact",
    )
