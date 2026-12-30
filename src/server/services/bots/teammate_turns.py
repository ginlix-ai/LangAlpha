"""Whose words set a turn of a person's bot going, past the one turn that
answers a teammate's call. The bot's conversation runs as its owner, so what
the call set off would otherwise come back with the owner's say: the report of
a subagent or command it started, that subagent offered back after a restart,
and a retry or a regenerate of its answer.

The call sets no wakeup (``schedule_wakeup`` refuses), and a hand-off's report
is left out, since the owner approved the hand-off themselves. A report a
live turn of the owner's takes in changes nothing there: it is read as the
conversation's earlier messages are, a teammate's among them."""

from __future__ import annotations

from typing import Any, Mapping, Optional

from src.server.database.runs import teammate_runs as runs_db
from src.server.models.chat import CommandReport, TaskReport
from src.server.services.report_back import mention
from src.server.services.report_back.handoff.carry import PriorAttempt, answers_on


def _recorded(meta: Optional[Mapping[str, Any]], owner_id: str) -> Optional[str]:
    meta = meta or {}
    return meta.get(runs_db.TEAMMATE_RUN_META) or mention.teammate_of(meta, owner_id)


async def teammate_behind(
    request: Any, prior: PriorAttempt, answering: Mapping[str, Any],
    *, thread_id: str, owner_id: str,
) -> Optional[str]:
    """The member whose call led to this turn when that is not ``owner_id``,
    the bot's owner; None for a turn of the owner's own. Read before START,
    which discards the turn a regenerate replaces."""
    turn = request.fork_from_turn
    replays = request.checkpoint_id and not request.messages and not request.hitl_response
    # A retry sends its run's words again however that run ended, and a replay
    # that names no turn is taken for one of the last.
    prev = prior.retried or answers_on(request, prior)
    if prev is None and replays and turn is None:
        prev = prior.latest
    metas = [answering, (prev or {}).get("metadata")]
    report = request.report_source
    sources = {
        "task_ids": [report.task_id] if isinstance(report, TaskReport) else request.about_tasks or [],
        "command_id": report.command_id if isinstance(report, CommandReport) else None,
        # A notice of the server's that never started is sent again whole.
        "turn_index": turn if replays or request.query_type == "system" else None,
    }
    if any(source not in (None, []) for source in sources.values()):
        # Beside the turn it continues: a report may be what resumes one.
        metas += await runs_db.metadata_behind(thread_id, **sources)
    return next((caller for meta in metas if (caller := _recorded(meta, owner_id))), None)
