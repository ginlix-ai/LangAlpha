"""How the API times a run: epoch ms on the wire.

One spelling for every surface that sends a run's times (the stream's
frames, replay's stamps, the status routes), so a run reads the same length
live and after a reload.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Optional

from src.server.contracts.status import TERMINAL_STATUSES


def epoch_ms(ts: Optional[datetime]) -> Optional[int]:
    """Whole ms, rounded down as a browser reads the ISO form of the same
    instant, or a length taken from one could show a second off the other's."""
    return round(ts.timestamp() * 1_000_000) // 1000 if ts is not None else None


def run_settled_at(response: Optional[dict[str, Any]]) -> Optional[datetime]:
    """When a ``conversation_responses`` run settled, or None while it runs.

    ``usage_settled_at`` is the terminal CAS's own ``NOW()``, the settle
    instant itself. Rows written before that column existed fall back to the
    run's start plus its measured duration, and a row that knows neither
    returns None. Replay, the liveness route and the next turn's cache clock
    all time a run by it, so one copy of the fallback chain keeps them
    agreeing.
    """
    if response is None or response.get("status") not in TERMINAL_STATUSES:
        return None
    settled = response.get("usage_settled_at")
    if settled is not None:
        return settled
    created_at = response.get("created_at")
    execution_time = response.get("execution_time")
    if not isinstance(created_at, datetime) or not isinstance(execution_time, (int, float)):
        return None
    return created_at + timedelta(seconds=float(execution_time))


def run_times(run: Optional[dict[str, Any]]) -> dict[str, int]:
    """A settled run's times, as its ``run_end`` and the times route send them;
    empty while it runs, or when its row cannot say.

    ``started`` and ``finished`` are the run's own, so a reply regenerated an
    hour after its message is not said to have taken an hour. They come
    together: a client subtracts one from the other, and a half filled in from
    its own clock would be out by however far that clock is. ``sent`` is when
    the turn's message was saved, which is the time shown on the message.
    """
    finished = epoch_ms(run_settled_at(run))
    started = epoch_ms(run.get("created_at")) if run else None
    if started is None or finished is None:
        return {}
    times = {"started": started, "finished": finished}
    sent = epoch_ms(run.get("sent_at"))
    if sent is not None:
        times["sent"] = sent
    return times


def run_completed_at(response: Optional[dict[str, Any]]) -> Optional[str]:
    """``run_settled_at`` in ISO 8601, so the client shows no duration
    rather than a wrong one when it is None."""
    at = run_settled_at(response)
    return at.isoformat() if at is not None else None
