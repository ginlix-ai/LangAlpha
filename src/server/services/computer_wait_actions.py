"""A thread that waits for its computer, as its user sees it and what they may
do about it: nothing, answer without the computer, or stop waiting
(``computer_wait``)."""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any, Mapping, Optional

from src.llms.claude_code import is_claude_code_model
from src.server.contracts.status import (
    computer_wait_of,
    restart_resume_expired,
    resume_expires_at,
    waited_for_computer,
    waiting_since,
)
from src.server.database.runs import restart_resume as rr_db
from src.server.ports.thread_lifecycle_feed import (
    SENDER_KEY,
    build_lifecycle_event,
    publish_user_event,
)
from src.server.services.runs.pending_input import read_pending_input

logger = logging.getLogger(__name__)


def _answers_without(run: Mapping[str, Any]) -> bool:
    """Whether an answer without the computer is possible: a Claude Code
    turn's model runs on the computer itself."""
    model = (run.get("metadata") or {}).get("llm_model")
    return not (model and is_claude_code_model(model))


async def read_wait(thread_id: str) -> Optional[dict[str, Any]]:
    """The thread's wait for its computer, None when it does not wait."""
    run = await rr_db.waiting_run(thread_id)
    if run is None:
        return None
    since, expires = waiting_since(run), resume_expires_at(run)
    return {
        "run_id": str(run["conversation_response_id"]),
        "user_id": run["user_id"],
        "computer_id": str(run["computer_id"]) if run.get("computer_id") else None,
        "computer_name": run.get("computer_name"),
        "since": since.isoformat() if since else None,
        "expires_at": expires.isoformat() if expires else None,
        # Whether the agent had begun: the wait then pauses its work rather
        # than holding a message.
        "began": read_pending_input(run) is None,
        "answers_without": _answers_without(run),
        "outage": computer_wait_of(run).get("code") == "gateway_unreachable",
    }


async def answer_without(thread_id: str, run_id: str) -> bool:
    """Run the waiting turn now, without its computer; False when it no
    longer waits, or cannot run without it."""
    from src.server.ports.outbox import nudge

    run = await rr_db.waiting_run(thread_id)
    if (
        run is None
        or str(run["conversation_response_id"]) != run_id
        or not _answers_without(run)
        or not await rr_db.answer_without_computer(run_id)
    ):
        return False
    nudge()
    return True


async def publish_wait_ended(run_id: str, thread_id: str) -> None:
    """Tell every open chat that ``run_id``'s wait ended with no turn to
    follow; one that does follow says so itself (``run_started``)."""
    user_id, shared_org = await rr_db.run_audience(run_id)
    event = build_lifecycle_event(type="turn_wait_ended", thread_id=thread_id, run_id=run_id)
    if shared_org:
        event[SENDER_KEY] = user_id
    await publish_user_event(user_id, event, shared_org=shared_org)


async def still_waiting(thread_id: str) -> Optional[dict[str, Any]]:
    """The thread's last run while it waits for its computer, for a new message
    to join; None when none does."""
    from src.server.services.report_back.restart import settle_unowed

    run = await rr_db.waiting_run(thread_id, or_expired=True)
    if run is None or not restart_resume_expired(run):
        return run
    # Its day ran out moments ago. Settled now, as its own job would, it reads
    # as not sent; behind a newer turn it no longer could.
    await settle_unowed(
        {
            "conversation_thread_id": thread_id,
            "payload": {"run_id": str(run["conversation_response_id"])},
        }
    )
    return None


async def waited_already(
    request: Any,
    thread_id: str,
    latest: Optional[Mapping[str, Any]],
    *,
    retried: Optional[Mapping[str, Any]] = None,
    handed_off: bool = False,
) -> timedelta:
    """How long the oldest thing a turn brings waited for a computer before
    it: its own message, tried before (``retried``) or queued, the queued ones
    it reads beside it (``steers.longest_waited``), or, for the first turn of
    a hand-off, what its sender was asked. A turn after one that completed
    (``latest``, the thread's newest) finds none beside it, but a fork reads
    again what the turn it replaces read, and a regenerate that turn's own
    message too, which an edit writes anew."""
    from src.server.database.runs import lifecycle as tl_db
    from src.server.database.runs.steers import longest_waited

    waited = max(timedelta(seconds=request.waited_s or 0), waited_for_computer(retried))
    fork, job_id = request.fork_from_turn, request.steer_job_id
    if fork is not None or job_id or (latest and latest.get("status") != "completed"):
        waited = max(
            waited, await longest_waited(thread_id, rewound_turn=fork, own_job_id=job_id)
        )
    if fork is not None and not request.messages:
        # The newest attempt up to that turn, which is one of its own.
        replaced = await tl_db.get_latest_attempt(thread_id, before_turn=fork + 1)
        if replaced and replaced["turn_index"] == fork:
            waited = max(waited, waited_for_computer(replaced))
    # Only a dispatch, whose origin is the server's own word.
    sender = request.origin if handed_off else None
    if sender is not None and sender.type == "agent" and sender.id:
        waited = max(waited, waited_for_computer(await tl_db.get_latest_attempt(sender.id)))
    return waited
