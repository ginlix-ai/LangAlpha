"""What a persistent turn (``reasoning.persistent``) adds to the turn's rows.

The turn row carries ``envelope/persistent.md.j2``: the deadline, and on a
model that runs the mode on the client the whole brief for it. Such a model
has no clock of its own, so the harness states the time in a
``persistent_time`` row as the turn goes on, with the brief again once a
compaction has taken the turn row from view. A hosted model is told both by
its provider.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from harness.agent.middleware.runtime_context.durable import (
    DurableUpdate,
    build_update_message,
    last_stated,
)
from harness.agent.middleware.runtime_context.templates import render_template
from harness.agent.middleware.runtime_context.turn_context import PersistentTurn

#: Row kind of the time stated on a client-mode persistent turn;
#: ``update_row.md.j2`` renders it bare.
PERSISTENT_TIME_ROW_KIND = "persistent_time"
#: How far the clock moves before the model is told the time again. One line
#: per call would state it to the second on every step of a tight loop; the
#: model paces itself in minutes and hours, not seconds.
PERSISTENT_TIME_EVERY = timedelta(minutes=10)


def persistent_paragraph(turn: PersistentTurn, zone: str) -> str:
    """The turn row's paragraph for ``turn``, its deadline in ``zone``."""
    from harness.agent.prompts import format_current_time

    return render_template(
        "envelope/persistent.md.j2",
        mode=turn.mode,
        deadline=format_current_time(turn.deadline, zone),
    ).strip()


def persistent_time_row(
    turn: PersistentTurn | None,
    state: Any,
    *,
    now: datetime,
    opened: datetime | None,
    zone: str,
    schema_version: int,
    briefed: str | None,
    brief_only: bool = False,
) -> dict[str, Any] | None:
    """One ``persistent_time`` row once the clock has moved
    ``PERSISTENT_TIME_EVERY`` past the last time stated, the last such row in
    view or else the turn's opening, ``opened``; None on any other turn.

    ``briefed`` is the deadline the last turn row in view stated the brief
    for. When neither it nor an earlier such row states this turn's, a
    compaction took the brief from view, and the row carries it again at once.
    ``brief_only`` asks for that row alone, never the time by itself.
    """
    if turn is None or turn.mode != "client":
        return None
    deadline = turn.deadline.isoformat()
    in_view = deadline in (briefed, last_stated(state, PERSISTENT_TIME_ROW_KIND, "persistent"))
    last = last_stated(state, PERSISTENT_TIME_ROW_KIND, "at")
    since = datetime.fromisoformat(last) if isinstance(last, str) else opened
    if in_view and (brief_only or (since is not None and now - since < PERSISTENT_TIME_EVERY)):
        return None
    from harness.agent.prompts import format_current_time

    now_line = f"It is {format_current_time(now, zone)}."
    row = DurableUpdate(
        kind=PERSISTENT_TIME_ROW_KIND,
        schema_version=schema_version,
        text=now_line if in_view else f"{persistent_paragraph(turn, zone)}\n\n{now_line}",
        provenance={
            "source": "harness",
            "at": now.isoformat(),
            **({} if in_view else {"persistent": deadline}),
        },
        created_at=now,
    )
    return {"messages": [build_update_message(row)]}
