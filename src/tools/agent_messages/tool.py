"""``message_agent``: a main agent's own words to the agent of another of the
user's conversations.

Bound to every main agent, analyst and Chief of Staff alike, never to a
subagent, which answers its parent and has no thread of its own. Both
reach every conversation and bot of the user's; the Chief of Staff's
description adds that a new task for an analyst goes through
``delegate_to_analyst``, and its tool alone takes ``report_back``, which
arms the watch a hand-off arms: the Chief of Staff, in Home or a bot's
conversation, is where a report-back turn belongs. The server checks the reach itself
(``services/agent_messages.py``). The model reads one line; the web
draws the message's slip from the artifact beside it.
"""

from __future__ import annotations

import logging
import uuid
from typing import Annotated, Any, Optional

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, InjectedToolCallId, StructuredTool
from langgraph.prebuilt import InjectedState
from pydantic import BaseModel, Field, model_validator

from src.tools.agent_messages.target import bot_handle, thread_ref

logger = logging.getLogger(__name__)

TOOL_NAME = "message_agent"

#: The longest message a call takes: past it the schema refuses the call.
MESSAGE_MAX = 20_000

_SUMMARY = """\
Send a message to the agent in another of the user's conversations, or to one of the user's bots. Use it to report to a conversation that asked for your result, or to ask or tell another conversation something it needs. Your reply here does not reach it, so nothing arrives unless you send it."""

_ANALYST_REACH = """\
Reaches any of the user's conversations and bots, but not the user."""

_CHIEF_OF_STAFF_REACH = f"""\
{_ANALYST_REACH} Give an analyst new work with delegate_to_analyst. To add to work under way, message its conversation with report_back, or pass its handle to delegate_to_analyst as target."""

_IDLE = """\
An idle conversation starts a turn to read the message, so send only what is worth that turn."""

_ARGS = """\
Args:
    target: A conversation's handle or a bot's @handle, as `la message agents` lists the conversations and bots you reach. A thread id or a link to a conversation also works.
    text: What to say, complete on its own: the reader starts without this conversation."""

_REPORT_BACK_ARG = """
    report_back: True to be told when the analyst's turn that reads this ends, stopped or failed included, as after a hand-off, if that can be arranged when it reads this. Only an analyst's conversation reports back, not Home or a bot."""

_RETURNS = """\
Returns:
    Whether it was sent{also}, not an answer.

An answer, if the reader sends one, arrives as a message in this conversation, mid-turn if you are still working, so carry on or end the turn."""

#: The description each role reads. Only the Chief of Staff's, which hands
#: analysts work, may ask for a report-back.
DESCRIPTIONS = {
    "analyst": (
        f"{_SUMMARY}\n\n{_ANALYST_REACH} {_IDLE}\n\n{_ARGS}\n\n{_RETURNS.format(also='')}"
    ),
    "chief_of_staff": (
        f"{_SUMMARY}\n\n{_CHIEF_OF_STAFF_REACH} {_IDLE}\n\n{_ARGS}{_REPORT_BACK_ARG}\n\n"
        + _RETURNS.format(also=" and whether a report-back was requested")
    ),
}

#: What the model reads back, by the server's refusal.
_SENT = "Sent to thread {to}."
_SENT_BOT = "Sent to {to}."
#: A bot's handle that names no bot of the user's.
_NO_BOT = "Not sent: the user has no bot with the handle {to}; `la message agents` lists the bots you reach."
#: A handle naming a workspace bot of a shared workspace the user reaches.
_SHARED_BOT = "Not sent: {to} is {whose} bot, which messages do not reach; `la message agents` lists the bots you reach."
_WHOSE = {"workspace": "a shared workspace's"}
#: A bot the user has that a send finds ``not_found``: one in a shared workspace.
_BOT_SHARED = "Not sent: {to} works in a shared workspace, which messages do not reach; `la message agents` lists the bots you reach."
#: A turn answering a teammate's call to the user's bot (``teammate_call``).
_TEAMMATE_CALL = (
    "Not sent: this turn answers a teammate's call, and only the user may have you "
    "message their other conversations and bots. Answer the teammate in the group chat."
)
_NOT_SENT = {
    "not_found": "Not sent: no conversation you reach has the thread id {to}; `la message agents` lists them.",
    "self": "Not sent: {to} is this conversation.",
    "archived": "Not sent: that conversation is archived or deleted.",
    "bad_target": 'Not sent: "target" is neither a conversation\'s handle nor a bot\'s @handle; `la message agents` lists both.',
    "loop_limit": (
        "Not sent: these two conversations have exchanged {n} messages since the user "
        "last wrote in either, the most allowed. Leave the rest to the user."
    ),
    "report_back_cap_thread": (
        "Not sent: {n} conversations are already due to report back here, the most "
        "allowed. Send it without report_back, or after one reports back."
    ),
    "report_back_cap_user": (
        "Not sent: {n} report-backs are already due across the user's conversations, "
        "the most allowed. Send it without report_back, or after one reports back."
    ),
    "failed": "Not sent: the message could not be stored. Try again.",
}
#: What a send that went adds about the report-back it asked for.
_REPORT_BACK = {
    "requested": (
        " A report-back is requested for when the turn that reads this ends. If it"
        " cannot be arranged then, the analyst is asked to message you, which a"
        " stopped or failed turn cannot."
    ),
    "not_analyst": " No report-back is coming: only an analyst's conversation reports back.",
    "elsewhere": (
        " No report-back is coming: that conversation already reports back to another one."
    ),
    "unavailable": " No report-back is coming: report-backs are unavailable right now.",
}

# A call's message id, so a call run again sends once.
_MESSAGE_NS = uuid.UUID("9c3e5f1a-7b2d-4e80-a6c4-1d8f0b2e7a53")


def message_id_for(
    model_message_id: str | None,
    run_id: str | None,
    tool_call_id: str | None,
    *,
    sender: str | None = None,
) -> str | None:
    """The id of the message a call sends: from the model message that made
    the call, which a Retry running the saved call again under a new run
    keeps, joined to the call id, since a provider may reuse call ids across
    turns; from the run when the model message has no id. None with neither,
    and the send then takes a random one. ``sender``, the sending thread in
    any spelling, scopes it: ids a provider gives are not unique across
    accounts."""
    from src.server.utils.pg_sanitize import normalize_uuid

    origin = model_message_id or run_id
    if not origin or not tool_call_id:
        return None
    scoped = f"{normalize_uuid(sender) or sender}:{origin}" if sender else origin
    return str(uuid.uuid5(_MESSAGE_NS, f"{scoped}:{tool_call_id}"))


def calling_message_id(messages: Any, tool_call_id: str | None) -> str | None:
    """The id of the model message among ``messages`` that made the call."""
    if not tool_call_id or not isinstance(messages, list):
        return None
    for message in reversed(messages):
        calls = getattr(message, "tool_calls", None) or []
        if any(call.get("id") == tool_call_id for call in calls):
            return getattr(message, "id", None) or None
    return None


#: The arguments' earlier names, which calls saved in a thread still carry.
_EARLIER_ARGS = {"to": "target", "message": "text"}


def _current_args(args: Any) -> dict[str, Any]:
    """A ``message_agent`` call's arguments under their current names,
    from a call made under the earlier ones too; a current name wins."""
    if not isinstance(args, dict):
        return {}
    named = dict(args)
    for old, new in _EARLIER_ARGS.items():
        if old in named:
            value = named.pop(old)
            named.setdefault(new, value)
    return named


class MessageAgentInput(BaseModel):
    target: str
    text: str = Field(min_length=1, max_length=MESSAGE_MAX)
    tool_call_id: Annotated[str, InjectedToolCallId]
    state: Annotated[Optional[dict], InjectedState] = None

    @model_validator(mode="before")
    @classmethod
    def _earlier_names(cls, data: Any) -> Any:
        # A saved call run again (a retry, a resume) carries the names it
        # was made under.
        return _current_args(data) if isinstance(data, dict) else data


class ChiefOfStaffMessageInput(MessageAgentInput):
    report_back: bool = False


#: Each role's arguments.
_SCHEMAS = {"analyst": MessageAgentInput, "chief_of_staff": ChiefOfStaffMessageInput}


def result_line(result: Any, to: str | None) -> str:
    """The line the model reads for a send (``agent_messages.SendResult``)
    that went, with the report-back it asked for, or was refused."""
    if result.refusal is not None:
        return _NOT_SENT[result.refusal].format(to=to, n=result.limit)
    return _SENT.format(to=to) + _REPORT_BACK.get(result.report_back, "")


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
        "bot": result.bot,
        "report_back": result.report_back,
    }


def _unknown_handle(ref: str) -> str:
    """The line for a handle that names no thread the user reaches."""
    from src.server.services import thread_handles

    why = thread_handles.unknown(ref)
    return f"Not sent: {why[:1].lower()}{why[1:]}"


async def _no_bot(user_id: str, handle: str) -> str:
    """The line for a bot's handle that names no bot of the user's: a
    workspace bot of a shared workspace they reach is named as one, since
    messages reach none."""
    from src.server.services.bots.service import shared_bot_kind

    try:
        kind = await shared_bot_kind(user_id, handle)
    except Exception:
        logger.warning(f"[AGENT_MESSAGE] Reading workspace bot @{handle} failed", exc_info=True)
        kind = None
    if kind in _WHOSE:
        return _SHARED_BOT.format(to=f"@{handle}", whose=_WHOSE[kind])
    return _NO_BOT.format(to=f"@{handle}")


def build_message_agent_tool(role: str) -> BaseTool:
    """The tool for a main agent of ``role``, which picks its description."""

    async def message_agent(
        target: str,
        text: str,
        tool_call_id: str,
        config: RunnableConfig,
        state: Optional[dict] = None,
        report_back: bool = False,
    ) -> tuple[str, dict[str, Any]]:
        from src.server.contracts.group_chat import teammate_call
        from src.server.database import bots as bots_db
        from src.server.services import agent_messages, thread_handles
        from src.server.services.report_back.handoff import requested_from
        from src.server.services.turn_origin import CONFIG_KEY
        from src.server.utils.pg_sanitize import normalize_uuid

        if teammate_call(config):
            # The turn runs as the user, on a teammate's words, which reach
            # no further than the user let teammates call the bot.
            refused = agent_messages.SendResult(None, "teammate_call")
            return _TEAMMATE_CALL, _artifact(refused)
        configurable = (config or {}).get("configurable") or {}
        user_id = configurable.get("user_id")
        sender = configurable.get("thread_id")
        run_id = configurable.get("run_id")
        ref = thread_ref(target)
        made_by = calling_message_id((state or {}).get("messages"), tool_call_id)
        message_id = message_id_for(made_by, run_id, tool_call_id, sender=sender) or str(uuid.uuid4())
        # A thread id names itself; a handle, bare or as the link the agent
        # writes for a thread, is resolved, and shown as it resolved. One that
        # resolves to nothing still goes to ``send``, which answers a retry of
        # a send that went through with where it went; else ``unresolved`` is
        # what the model reads.
        to_thread, handle = normalize_uuid(ref), None
        unresolved: Optional[tuple[str, str]] = None
        if to_thread is None and ref is not None and user_id:
            found = await thread_handles.resolve(str(user_id), ref)
            if found is None:
                unresolved = _unknown_handle(ref), "not_found"
            else:
                to_thread, handle = found.thread_id, found.handle
        # A bot is named by its own handle, and reached at its conversation.
        bot = bot_handle(target) if ref is None else None
        if bot is not None and user_id:
            try:
                to_thread = await bots_db.conversation_by_handle(str(user_id), bot)
            except Exception:
                logger.warning(f"[AGENT_MESSAGE] Reading bot @{bot} failed", exc_info=True)
                unresolved = _NOT_SENT["failed"], "failed"
            else:
                if to_thread is None:
                    unresolved = await _no_bot(str(user_id), bot), "not_found"
        if not user_id or not sender:
            result = agent_messages.SendResult(to_thread, "failed")
        else:
            try:
                result = await agent_messages.send(
                    user_id=str(user_id),
                    sender_thread_id=str(sender),
                    run_id=str(run_id) if run_id else None,
                    origin=configurable.get(CONFIG_KEY),
                    target_thread_id=to_thread,
                    text=text,
                    message_id=message_id,
                    unscoped_message_id=message_id_for(made_by, run_id, tool_call_id),
                    report_back=report_back,
                    requested_from=(
                        requested_from.of_turn(configurable, text) if report_back else None
                    ),
                )
            except Exception:
                logger.warning(
                    f"[AGENT_MESSAGE] Sending from {sender} to {target!r} failed", exc_info=True
                )
                result = agent_messages.SendResult(to_thread, "failed")
        if result.sent and result.bot:
            # Named as the bot it went to, which a retry reads from the write.
            line = _SENT_BOT.format(to=f"@{result.bot['handle']}")
            return line + _REPORT_BACK.get(result.report_back, ""), _artifact(result)
        if unresolved is not None and not result.sent:
            line, refusal = unresolved
            return line, _artifact(agent_messages.SendResult(None, refusal))
        if bot is not None and result.refusal == "not_found":
            return _BOT_SHARED.format(to=f"@{bot}"), _artifact(result)
        if handle is not None and result.refusal == "not_found":
            # A handle resolves across the shared workspaces the user reaches;
            # one the send cannot find reads as one that names nothing, so
            # neither its existence nor its thread id is given away.
            refused = agent_messages.SendResult(None, "not_found")
            return _unknown_handle(ref), _artifact(refused)
        shown = result.thread_id
        if result.refusal in (None, "self") and result.thread_id:
            # Shown to the agent as every thread is, by its handle.
            same = handle is not None and result.thread_id == to_thread
            shown = handle if same else await thread_handles.shown_one(result.thread_id)
        to = f"@{bot}" if bot is not None and result.refusal is not None else shown
        return result_line(result, to), _artifact(result)

    return StructuredTool.from_function(
        coroutine=message_agent,
        name=TOOL_NAME,
        description=DESCRIPTIONS[role],
        args_schema=_SCHEMAS[role],
        response_format="content_and_artifact",
    )
