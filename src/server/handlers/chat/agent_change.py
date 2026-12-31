"""A step another agent left waiting on the user, resumed by one that cannot run it.

Threads the retired Flash agent ran continue in Home. A step it left waiting
on the user (dispatching work, deleting a workspace) can name a tool the Chief
of Staff does not have. A step Claude Code left waiting runs in a node only
its own graph has, so a turn on another model cannot resume any of it, and
the same holds the other way for a step another model left waiting when the
thread moved to Claude Code. A guard's card can outlive the tools the guard
came with, such as an order's once its brokerage is disconnected. Each is
answered as cancelled before the thread resumes.

A question or approval the user left unanswered past
``notification_parking.CARD_IDLE`` is answered the same way, in its own
words, before the turn of a report-back released past it runs.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Optional

from langchain_core.messages import AIMessage, ToolMessage

from harness.agent.state import ensure_message_ids
from src.llms.claude_code import another_model_replied_last, claude_replied_last
from src.server.database.runs import notification_parking
from src.server.services import pending_work

logger = logging.getLogger(__name__)

_CANCELLED = (
    "Not run: this chat changed agents before the user answered. Ask again if "
    "it is still wanted."
)

_GONE = (
    "Not run: the tool this waited on was disconnected or turned off before the "
    "user answered. Ask again if it is still wanted and the tool is back."
)

_SET_ASIDE = (
    "Set aside without an answer: a report came in after this had waited "
    f"{notification_parking.CARD_IDLE.total_seconds() / 60:.0f} minutes with no "
    "reply from the user, so nothing it asked for was done and this is not the "
    "user's answer. Ask again if you still need it."
)


async def cancel_tool_calls_it_lacks(
    graph: Any, thread_id: str, *, user_id: str, by_name: bool = True, claude_code: bool = False
) -> list[ToolMessage]:
    """Answer a waiting step the resuming agent cannot run, before a resume.

    ``by_name`` also answers the calls naming a tool the agent lacks, which
    only a thread Flash ran holds. ``claude_code`` says ``graph`` is Claude
    Code's, which cannot run a step another model left. An order card among
    the calls is refused for ``user_id`` first, since no answer will reach it
    now.

    Best effort: a failure leaves the step as it is, and the resume then
    answers the call as a tool the agent does not have. Returns the cancelled
    results, which the turn streams (see ``_answer``).
    """
    try:
        step = await _waiting_step(graph, thread_id, claude_code)
        if step is None:
            return []
        # By name, as the resume runs a call: the agents share some names (a
        # question), and each resumes those itself. A card a retired tool
        # left waiting, such as the Chief of Staff's old workspace tool, is
        # answered as cancelled the same way.
        names = _tool_names(graph) if by_name else None
        lacks = names is not None and any(c["name"] not in names for c in step.unanswered)
        if not (step.unseen or step.gone or lacks):
            return []
        text = _GONE if step.gone else _CANCELLED
        return await _answer(graph, thread_id, user_id, step, text)
    except Exception:
        logger.warning(
            f"[CHAT] Cancelling another agent's waiting step failed: "
            f"thread_id={thread_id}",
            exc_info=True,
        )
        return []


async def set_aside_card(
    graph: Any,
    thread_id: str,
    *,
    card_run_id: str,
    run_id: str,
    user_id: str,
    claude_code: bool = False,
) -> list[ToolMessage]:
    """Answer the open calls of the card ``card_run_id`` paused on as set
    aside, before the report-back turn ``run_id`` goes past it.

    Checked again here, under admission: an answer or message the user sent
    since the report was released for the card is that card's business. A
    failure goes to the turn's error funnel rather than letting the report run
    past a card it could not set aside. Returns the results, which the turn
    streams.
    """
    if not await notification_parking.card_still_waits(thread_id, card_run_id, run_id):
        return []
    step = await _waiting_step(graph, thread_id, claude_code)
    return [] if step is None else await _answer(graph, thread_id, user_id, step, _SET_ASIDE)


def _tool_names(graph: Any) -> frozenset[str]:
    """Every tool the graph can run, middleware's included.

    The model may be shown fewer on a turn; this is what the tool node holds.
    """
    return frozenset(graph.nodes["tools"].bound.tools_by_name)


@dataclass(frozen=True)
class _WaitingStep:
    config: dict
    message_id: Optional[str]
    unanswered: list[dict]
    # Results of calls that finished beside the waiting one: pending writes
    # of the step, which an update drops, so they are written back with it.
    finished: list[ToolMessage]
    # The step is the other graph's, which this one lacks the node for.
    unseen: bool
    # The step is this agent's, waiting in a node this build lacks.
    gone: bool


async def _waiting_step(graph: Any, thread_id: str, claude_code: bool) -> Optional[_WaitingStep]:
    """The step the thread waits on with calls still unanswered, or None."""
    config = {"configurable": {"thread_id": thread_id}}
    state = await graph.aget_state(config)
    messages = state.values.get("messages") or []
    unseen = another_model_replied_last(messages) if claude_code else claude_replied_last(messages)
    # LangGraph lists no step for a node the graph lacks, so a resume of one
    # would run nothing and say nothing.
    gone = not unseen and not state.next
    if not (state.interrupts or unseen or gone):
        return None
    last_ai = next((m for m in reversed(messages) if isinstance(m, AIMessage)), None)
    if last_ai is None or not last_ai.tool_calls:
        return None
    finished = [
        message
        for task in state.tasks
        if not task.interrupts and isinstance(task.result, dict)
        for message in _as_list(task.result.get("messages"))
        if isinstance(message, ToolMessage)
    ]
    answered = {m.tool_call_id for m in (*messages, *finished) if isinstance(m, ToolMessage)}
    unanswered = [call for call in last_ai.tool_calls if call["id"] not in answered]
    if not unanswered:
        return None
    return _WaitingStep(config, last_ai.id, unanswered, finished, unseen, gone)


async def _answer(
    graph: Any, thread_id: str, user_id: str, step: _WaitingStep, text: str
) -> list[ToolMessage]:
    """Answer every open call of ``step`` with ``text``, which ends the step.

    Returns the answers, which the turn streams itself: the update lands
    before its stream opens, so the graph never emits them, and a card waiting
    on one would never settle. The finished results already streamed when
    their calls returned.
    """
    # Before the update, so a failed write leaves no order an answer could
    # still approve; a call that is not an order has no attempt to refuse.
    if step.message_id:
        for call in step.unanswered:
            await pending_work.call_cut_off(user_id, step.message_id, call["id"])
    answers = [
        ToolMessage(content=text, tool_call_id=call["id"], name=call["name"], status="error")
        for call in step.unanswered
    ]
    await graph.aupdate_state(
        step.config,
        {"messages": ensure_message_ids([*step.finished, *answers])},
        as_node="tools",
    )
    logger.info(
        f"[CHAT] Answered {len(answers)} waiting tool call(s) for this turn: "
        f"thread_id={thread_id}"
    )
    return answers


async def opens_afresh(graph: Any, thread_id: str, checkpoint_id: str | None) -> bool:
    """Whether a turn on ``graph`` that would carry on from ``checkpoint_id``
    (the head for None) has to open afresh there instead: another agent's
    graph made it, so the step it runs next is one ``graph`` lacks (a
    regenerate inside a resumed turn), or none is left (a step answered as
    cancelled for it, which ``graph`` routes on from nowhere). Carried on, the
    turn would run nothing."""
    from src.server.utils.checkpoint_helpers import build_checkpoint_config

    state = await graph.aget_state(build_checkpoint_config(thread_id, checkpoint_id))
    return not state.next or any(node not in graph.nodes for node in state.next)


def _as_list(value: Any) -> list:
    if value is None:
        return []
    return list(value) if isinstance(value, (list, tuple)) else [value]
