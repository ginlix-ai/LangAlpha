"""Elapsed time for the turn row, read against the installed calendar.

The gap since the last turn is the harness's own arithmetic. Which sessions
closed inside it, and which calendar a turn reports on at all, belong to the
part that gives the turn a calendar (``AgentPart.turn_calendar``); with none
installed a turn row has the gap alone.
"""

from __future__ import annotations

from datetime import datetime, timezone
from functools import lru_cache

from ptc_agent.agent.parts import AgentPart, TurnCalendar, installed


def as_instant(moment: datetime) -> datetime:
    """Absolute-time view of an aware datetime.

    Python skips the offset adjustment when two datetimes share a tzinfo
    *object*, so comparison and subtraction fall back to naive wall clock, and a
    same-zone pair straddling a DST change comes out an hour wrong. Converting
    first is what makes the arithmetic here true elapsed time.
    """
    return moment.astimezone(timezone.utc)


def turn_calendar() -> TurnCalendar | None:
    """The calendar the installed parts give a turn, or None."""
    return _calendar_of(installed())


@lru_cache(maxsize=8)
def _calendar_of(parts: tuple[AgentPart, ...]) -> TurnCalendar | None:
    givers = [part for part in parts if part.turn_calendar is not None]
    if len(givers) > 1:
        raise ValueError(
            "the agent parts "
            + " and ".join(repr(part.name) for part in givers)
            + " both give a turn's calendar, and a turn row reports on one"
        )
    return givers[0].turn_calendar() if givers else None


def calendar_default() -> str:
    """The key a turn reports on when nothing states one.

    Empty with no calendar installed, so a stored identity never names a key
    no installed part knows.
    """
    calendar = turn_calendar()
    return calendar.default if calendar is not None else ""


def format_elapsed(start: datetime, end: datetime) -> str:
    """Coarse gap between two instants, e.g. ``3d 4h``, ``5h 58m``, ``45m``.

    Two units at most: below a day the minutes matter, above one they are noise.
    """
    seconds = int((as_instant(end) - as_instant(start)).total_seconds())
    if seconds <= 0:
        return "0m"
    days, remainder = divmod(seconds, 86_400)
    hours, remainder = divmod(remainder, 3_600)
    minutes = remainder // 60
    if days:
        return f"{days}d {hours}h" if hours else f"{days}d"
    if hours:
        return f"{hours}h {minutes}m" if minutes else f"{hours}h"
    return f"{minutes}m"


def elapsed_summary(
    key: str | None, start: datetime, end: datetime
) -> tuple[str, int]:
    """``(human gap, sessions closed)`` for the interval, for the turn row,
    read on the calendar's ``key``."""
    calendar = turn_calendar()
    if calendar is None or key is None:
        return format_elapsed(start, end), 0
    return format_elapsed(start, end), calendar.closes_between(key, start, end)
