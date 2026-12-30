"""Spellings both the agent and the application it runs in read.

Each is stored in rows, sent on the stream or matched outside Python, so it is
declared once, as a value, and never derived from a name in code.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal, Optional, get_args

#: The layout the web app was in when the user sent a turn: ``phone`` below a
#: 768 px viewport width, ``desktop`` at or above.
Device = Literal["phone", "desktop"]


@dataclass(frozen=True, slots=True)
class TurnOrigin:
    """Who started a turn, as its run line names them (``run_line.py``).

    ``kind`` is ``agent``, ``automation`` or a system origin; a person's turn
    has no origin at all. ``agent`` and ``thread_id`` name the agent and the
    thread it sent the turn from, for an ``agent`` origin; ``name`` and
    ``saved_from`` the automation and the thread it was saved from, for an
    ``automation``. ``reports_back`` is the clause the run line adds when the
    thread that handed the turn off is told when it ends: the caller words
    it, and supplies it only where that holds. ``thread_handle`` and
    ``saved_from_handle`` are those threads' handles, which the line
    shows them by where they have one.
    """

    kind: str
    agent: str | None = None
    thread_id: str | None = None
    name: str | None = None
    saved_from: str | None = None
    reports_back: str | None = None
    thread_handle: str | None = None
    saved_from_handle: str | None = None


#: What the agent's guidance for a send of comments says beyond how to answer
#: any, which ``harness/agent/middleware/comment_guidance.py`` words.
GuidancePart = Literal["computer", "pictures", "chart"]


#: The live event of a turn that waits for its computer mid-task: its
#: ``signal`` is ``waiting``, then ``over`` where the turn goes on. A turn that
#: pauses says so by ending.
COMPUTER_WAIT_EVENT_TYPE = "computer_wait"

#: The key a tool sets to true in its result's artifact when the result ends
#: the turn: the other calls of its step still run, and no model call follows.
ENDS_TURN = "ends_turn"

#: The key a tool sets to true in its result's artifact when the result
#: carries what the user said in answer to a pause (an answer, a decline, a
#: rejection): a step holding one goes on, beside a result that ends the turn.
USER_REPLIED = "user_replied"


REJECTED_WITH_FEEDBACK = "User rejected this action with the following feedback: "
REJECTED_WITHOUT_FEEDBACK = "User rejected this action. No specific feedback was provided."


def _format_rejection_message(user_feedback: Optional[str]) -> str:
    """The tool message the agent reads after a rejection.

    Worded for any interrupted action, not only a plan: the same resume path
    now carries a declined order, and telling the model its "plan" was
    rejected when it asked to place an order sends it off rewriting a plan it
    never had.
    """
    if user_feedback and user_feedback.strip():
        return REJECTED_WITH_FEEDBACK + user_feedback.strip()
    return REJECTED_WITHOUT_FEEDBACK


def store_label(value: str) -> str:
    """``value`` as a namespace label the store accepts.

    The store joins labels with ``.`` and, since langgraph-checkpoint 4.3,
    refuses a label holding one on reads as well as writes, so an id that
    carries a dot (an email set as ``AUTH_USER_ID``) has it escaped. Only the
    dot is: a write under a dotted label always failed, so no row moves, and
    every other id keeps the label its rows were written under. An id spelling
    ``%2E`` would share its dotted twin's label, and no deployment holds both:
    ids are UUIDs or the one configured ``AUTH_USER_ID``.
    """
    return value.replace(".", "%2E")


def rejection_feedback(message: Optional[str]) -> str:
    """What the user wrote when rejecting, from a message the resume path
    reworded, for a tool that words its own result: quoting the reworded
    message back puts the no-feedback sentence in the user's mouth."""
    message = (message or "").strip()
    if message == REJECTED_WITHOUT_FEEDBACK:
        return ""
    return message.removeprefix(REJECTED_WITH_FEEDBACK).strip()


@dataclass(frozen=True, slots=True)
class Decision:
    """The person's answer on an approval card: the first decision of the
    resume value ``{"decisions": [{"type": "approve" | "reject", "message":
    ...}]}``. ``feedback`` is what they wrote with a rejection, ``raw`` the
    decision as sent, for a card with fields of its own."""

    approved: bool
    feedback: str = ""
    raw: Mapping[str, Any] = field(default_factory=dict)


def read_decision(response: Any) -> Decision:
    """The answer a resumed ``interrupt()`` returned. Anything but an approval
    is a rejection, a malformed resume included."""
    decisions = response.get("decisions") if isinstance(response, dict) else None
    first = decisions[0] if isinstance(decisions, list) and decisions else None
    if not isinstance(first, dict):
        return Decision(approved=False)
    if first.get("type") == "approve":
        return Decision(approved=True, raw=first)
    return Decision(approved=False, feedback=rejection_feedback(first.get("message")), raw=first)


# Task-run outcomes that owe the user a report-back. One notification policy,
# imported by every site that decides *whether a run is owed one*: the outbox
# producer (subagent_runs.finalize_task_run), its drainer nudge, and the
# ledger-path TaskOutput reply that settles the obligation. Errors report: a
# failure the user never hears about is a silently lost task. Cancelled
# doesn't: cancellation is intentful and its UX is the cancel act itself.
#
# Not the same set as "may be stamped delivered": mark_result_delivered
# admits any terminal status, because reporting a stop to the agent is a
# delivery too (it is what keeps the sweep from re-announcing the task).
REPORT_BACK_STATUSES = ("completed", "error")


# The credit gate's two wire spellings, declared rather than derived. Both are
# matched outside Python (the resume query filters on them in SQL and the
# stream reducer compares the error type in TypeScript), so neither may follow
# a class name: a rename would silently stop the resume from finding anything
# and the stopped task from ever reading as stopped. The frontend mirrors
# CREDIT_STOP_ERROR_TYPE by hand in web/src/types/sse.ts: change here first,
# then the mirror.
INTERRUPT_REASON_CREDIT_PAUSE = "credit_pause"
CREDIT_STOP_ERROR_TYPE = "credit_stop"

# A graceful restart stops each running subagent run so the next process can
# resume it, stamped with this error type as the run's failure. The resume
# reads it from the ledger, so it may not follow a name in code.
RESTART_STOP_ERROR_TYPE = "restart"
# The main agent's stop of its own subagent (``Task(action="stop")``), stamped
# with the cancel intent as the run's failure: unlike the user's stop, it
# leaves the task to be resumed.
AGENT_STOP_ERROR_TYPE = "agent_stop"


#: The ``kind`` of the report a background command's end leaves on the turn
#: that reports it, which the agent's command trace reads back.
CommandReportKind = Literal["command_report"]
(COMMAND_REPORT_KIND,) = get_args(CommandReportKind)
