"""The run line's account of who started a turn (``envelope/turn.md.j2``).

An agent that acts for the user is named as doing so, since the analyst
otherwise reads its hand-off as the user's own words. The thread a message
came from, or an automation was saved from, is named so the agent can answer
it. Each clause stands on its own value: a missing id drops its clause, a
missing name keeps the bare origin.
"""

from __future__ import annotations

from harness.agent.wire import TurnOrigin

#: Agents that start a turn for the user, as the run line names them.
_FOR_THE_USER = {"chief_of_staff": "the Chief of Staff"}


def _hand_off(origin: TurnOrigin) -> str | None:
    """How the line names an agent that acts for the user, else None."""
    if origin.kind == "agent" and origin.agent in _FOR_THE_USER:
        return f"{_FOR_THE_USER[origin.agent]}, on the user's behalf"
    return None


def started_by(origin: TurnOrigin | None) -> str | None:
    """Who the run line says started the turn, and from which thread."""
    if origin is None:
        return None
    who = _hand_off(origin)
    thread = origin.thread_handle or origin.thread_id
    if who:
        return f"{who}, from thread {thread}" if origin.thread_id else who
    if origin.kind == "agent" and origin.agent == "cli" and origin.thread_id:
        return f"the agent in thread {thread}"
    if origin.kind == "automation":
        label = _one_line(origin.name)
        who = f'the automation "{label}"' if label else origin.kind
        saved_from = origin.saved_from_handle or origin.saved_from
        return f"{who}, saved from thread {saved_from}" if origin.saved_from else who
    return origin.kind


def reports_back(origin: TurnOrigin | None) -> str | None:
    """The clause the line adds when the dispatching thread is told as the
    turn ends: only a hand-off that names that thread, beside the clause
    naming it."""
    if origin is None or not origin.thread_id or _hand_off(origin) is None:
        return None
    return origin.reports_back or None


def _one_line(text: str | None) -> str:
    """``text`` on one line, so a name cannot break the run line."""
    return " ".join((text or "").split())
