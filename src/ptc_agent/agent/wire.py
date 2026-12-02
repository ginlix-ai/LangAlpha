"""Spellings both the agent and the application it runs in read.

Each is stored in rows, sent on the stream or matched outside Python, so it is
declared once, as a value, and never derived from a name in code.
"""

from typing import Literal, Optional, get_args

#: The layout the web app was in when the user sent a turn: ``phone`` below a
#: 768 px viewport width, ``desktop`` at or above.
Device = Literal["phone", "desktop"]

#: What the agent's guidance for a send of comments says beyond how to answer
#: any, which ``ptc_agent/agent/middleware/comment_guidance.py`` words.
GuidancePart = Literal["computer", "pictures", "chart"]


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


def rejection_feedback(message: Optional[str]) -> str:
    """What the user wrote when rejecting, from a message the resume path
    reworded, for a tool that words its own result: quoting the reworded
    message back puts the no-feedback sentence in the user's mouth."""
    message = (message or "").strip()
    if message == REJECTED_WITHOUT_FEEDBACK:
        return ""
    return message.removeprefix(REJECTED_WITH_FEEDBACK).strip()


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
