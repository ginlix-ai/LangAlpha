"""Resuming the work a graceful restart stopped.

A drain (``runs.restart_drain``) cancels each running turn as a shutdown
does and marks it, and stops each running subagent with a restart stop on its
ledger row, checkpoint intact. A marked turn's finalize writes a
``restart_resume`` job in its own transaction; subagents a turn left running
write one against the thread's latest run (``enqueue_for_stopped_tasks``),
the same job when that run was interrupted too.

A process that is not draining claims the job and posts a turn whose message
is hidden from the user, as a report-back's is: it tells the agent its turn
was cut short and lists the subagents the restart stopped, which it resumes
or leaves. A turn whose input never reached the graph runs that input again
through /retry instead. Reports the stopped turn left parked stay parked for
the resuming turn, which takes them in as a live turn does, so the job runs
off the thread's report chain. Nothing is owed once the thread has a newer
run (the user sent something, or a steer started one), once it is archived or
its workspace deleted, or once the job is older than ``RESTART_RESUME_TTL``.

In a shared workspace's thread the resume runs as the member whose turn the
restart stopped, since the thread's owner is an account nobody acts as, and
offers back only the subagents that member launched, whose work is theirs to
pay for (:func:`_offered`). A bot's conversation resumes only while it is
still that bot's: without it the turn would run as an ordinary agent, past
the bot's limits. A stopped turn that answered a group chat's call goes on
only while that call may still be answered (``mention.still_owed``).

A resume that will not come settles what it held (:func:`settle_unowed`): the
stopped run, the jobs parked behind it, and a workspace bot's calls, which
their callers read as refused. One out of attempts is settled by the
drainer's sweep (``restart_resume.unsettled_dead_resumes``).
"""

import logging
import uuid
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Optional, Sequence

from src.server.contracts.status import (
    COMPUTER_LOST_REASON,
    RESTART_REASON_META,
    asked_for,
    is_restart_interrupted,
    restart_resume_expired,
)
from src.server.database.runs.hook_jobs import BOT_RUN_META, RESTART_RESUME_HOOK
from src.server.services.report_back.notify_turn import (
    NotOwed,
    ReportPipeline,
    NotYet,
    message_turn,
    run_report_back,
    waits_on_user,
)

logger = logging.getLogger(__name__)

# How long a resume whose run has not ended yet waits before it looks again.
_FINALIZE_WAIT_S = 15
# How long a draining process leaves a resume before one may claim it again.
_DRAIN_WAIT_S = 5
# How long a resume waits for subagents the restart stopped to settle on the
# process that stopped them. One still running past it died with that process.
_SETTLE_GRACE = timedelta(minutes=1)


@dataclass(frozen=True)
class StoppedTask:
    """A background subagent a restart stopped, as the resume names it."""

    task_id: str
    subagent_type: Optional[str] = None
    description: Optional[str] = None


@dataclass(frozen=True)
class OwedResume:
    """What a restart stopped on a thread that is still owed a resume."""

    user_id: str
    workspace_id: str
    interrupted: bool
    tasks: Sequence[StoppedTask] = ()
    #: The interrupted run, when its input never reached the graph.
    retry_run_id: Optional[str] = None
    #: Whether the turn stopped because its Claude Code computer stopped
    #: answering, rather than for a restart.
    computer_lost: bool = False
    #: The workspace bot's call the stopped turn answered, as its post and
    #: the bot: closed when the caller's own account refuses the resume, as
    #: its delivery is, so the chat's next calls are not held behind it.
    call: Optional[tuple[str, str]] = None
    #: The subagents the stopped turn was sent with, when its sender chose.
    #: A /retry reads them off the run itself.
    subagents_enabled: Optional[Sequence[str]] = None

    @property
    def closes_on_refusal(self) -> bool:
        return self.call is not None

    @property
    def closes_when_full(self) -> bool:
        """A delivery refused for its caller's Claude Code turns at once steps
        behind the chat's other calls and waits. A resume holds them all, so
        its call closes instead."""
        return self.call is not None

    async def refused(self, detail: Mapping[str, Any]) -> None:
        """Close the call, unless the stopped turn had answered it."""
        from src.server.database.thread_posts import answered
        from src.server.services.report_back.mention import close_refused

        if self.call is None:
            return
        post_id, bot_id = self.call
        if not await answered(bot_id, post_id):
            await close_refused(post_id, bot_id, detail)

    @property
    def report_source(self) -> None:
        return None

    def message(self, *, steered: bool) -> str:
        lines = ["<system>"]
        if self.interrupted:
            cause = (
                "because the connection to the computer running it was lost"
                if self.computer_lost
                else "by a restart before it finished"
            )
            lines.append(
                f"Your previous turn was paused {cause}. Continue where you left "
                "off. Before repeating a tool call from that turn, check whether "
                "it already took effect."
            )
        if self.tasks:
            lines.append(self.stopped_tasks_notice(also=self.interrupted))
        lines.append("</system>")
        return "\n".join(lines)

    def stopped_tasks_notice(self, *, also: bool) -> str:
        if self.computer_lost:
            cause = "The lost connection also paused" if also else "A lost connection to the computer paused"
        else:
            cause = "The restart also paused" if also else "A restart paused"
        lines = [f"{cause} these background subagents before they finished:"]
        for task in self.tasks:
            description = " ".join((task.description or "").split())
            lines.append(
                f"- Task-{task.task_id} ({task.subagent_type or 'subagent'})"
                + (f": {description}" if description else "")
            )
        lines.append(
            "Their prior work is preserved. Resume each one still needed with "
            'Task(action="resume", task_id=...).'
        )
        return "\n".join(lines)


def resume_turn(owed: OwedResume, request_key: str) -> tuple[str, dict]:
    """The turn a resume posts: the stopped input again through /retry when
    it never reached the graph, with the subagents the restart stopped as
    a directive beside it, else the hidden message."""
    if owed.retry_run_id is None:
        route, body = message_turn(owed, request_key)
        if owed.tasks:
            body["about_tasks"] = [task.task_id for task in owed.tasks]
        if owed.subagents_enabled is not None:
            body["subagents_enabled"] = list(owed.subagents_enabled)
        return route, body
    body = {
        "run_id": owed.retry_run_id,
        "workspace_id": owed.workspace_id,
        "request_key": request_key,
    }
    if owed.tasks:
        body["about_tasks"] = [task.task_id for task in owed.tasks]
        body["additional_context"] = [
            {"type": "directive", "content": owed.stopped_tasks_notice(also=False)}
        ]
    return "retry", body


async def _offered(
    thread_id: str,
    state: Mapping[str, Any],
    tasks: Sequence[Mapping[str, Any]],
    *,
    interrupted: bool,
) -> tuple[Optional[str], Sequence[Mapping[str, Any]]]:
    """Whose turn a resume is, and which of the stopped subagents ``tasks`` it
    offers back: the owner's and all of them in their own workspace.

    In a shared one, the sender of the turn the restart stopped, or with only
    subagents left the first member who launched one and still reaches the
    thread; and the ones that person launched, since whoever resumes one pays
    for it. A thread gets one resume, so the others' stay stopped with their
    work kept, for the member to ask the agent to go on with. None when
    nobody is recorded or nobody left reaches it."""
    from src.server.database.shared_workspaces import is_holder

    if not is_holder(state["user_id"]):
        return str(state["user_id"]), tasks
    if interrupted:
        people = [state["sender_id"]]
    else:
        people = list(dict.fromkeys(task["user_id"] for task in tasks))
    for person in people:
        if not person or is_holder(person):
            continue
        # A stopped turn's sender is asked as the turn is posted.
        if interrupted or await _reaches(thread_id, str(person)):
            return str(person), [t for t in tasks if t["user_id"] == person]
    return None, []


async def _reaches(thread_id: str, person: str) -> bool:
    """Whether the member may still open the thread. Raises when it cannot be
    told now, which leaves the job to its retry."""
    from fastapi import HTTPException

    from src.server.services.shared_workspaces.access import thread_access

    try:
        await thread_access(thread_id, person)
    except HTTPException as e:
        if e.status_code in (403, 404):
            return False
        raise
    return True


class FiringRunsAgain(NotOwed):
    """A firing's turn the restart stopped before its input reached the
    graph: its input is the automation's to build again, so the firing runs
    its turn again instead of a resume (``settle_declined``)."""


async def resume_verdict(job: Mapping[str, Any]) -> OwedResume | NotOwed | NotYet:
    """Whether a ``restart_resume`` job is still owed, against the ledger.
    Not decided while the run it names is still running: its finalize writes
    this same job, which an ack now would drop."""
    from src.server.database.runs import restart_resume as rr_db
    from src.server.models.bot import conversation_bot_id
    from src.server.services.report_back import mention
    from src.server.services.runs.pending_input import read_pending_input

    run_id = (job.get("payload") or {}).get("run_id")
    if not run_id:
        return NotOwed("its job names no run", wake=False)
    created_at = job.get("created_at")
    if created_at and restart_resume_expired(created_at):
        return NotOwed("the restart was too long ago", wake=False)
    thread_id = str(job["conversation_thread_id"])
    state = await rr_db.read_resume_state(thread_id, str(run_id))
    if state is None:
        return NotOwed("its thread is gone", wake=False)
    if state["no_turn"]:
        return NotOwed("its thread is archived or its workspace deleted", wake=False)
    if str(state["latest_run_id"]) != str(run_id):
        return NotOwed("the thread has a newer turn", wake=False)
    if state["status"] == "in_progress":
        return NotYet("its run has not ended", wait_s=_FINALIZE_WAIT_S)
    metadata = state["metadata"] or {}
    if conversation_bot_id(state) != metadata.get(BOT_RUN_META):
        return NotOwed("its thread is no longer the bot's it ran as", wake=False)
    interrupted = is_restart_interrupted(state)
    if interrupted and state["cancel_requested_at"] and restart_resume_expired(
        state["cancel_requested_at"]
    ):
        # The clock its thread is held by and its call is carried by.
        return NotOwed("the restart was too long ago", wake=False)
    if await waits_on_user(thread_id, state):
        return NotOwed("the thread waits on the user", wake=False)
    if (
        created_at
        and datetime.now(timezone.utc) - created_at < _SETTLE_GRACE
        and await rr_db.has_unsettled_tasks(thread_id, created_at)
    ):
        return NotYet("a subagent it stopped is still settling", wait_s=_FINALIZE_WAIT_S)
    # A user's stop, or a suspension's, covers the subagents of the turn it
    # stopped, not the ones an earlier turn left running.
    user_stopped = asked_for(state)
    stopped = [
        task
        for task in await rr_db.list_restart_stopped_tasks(thread_id, state["created_at"])
        if not (user_stopped and str(task["parent_run_id"]) == str(run_id))
    ]
    retry_run_id = None
    pending = read_pending_input(state) if interrupted else None
    if pending is not None:
        if metadata.get("automation_execution_id"):
            return FiringRunsAgain("its firing runs its turn again", wake=False)
        if pending.needs_client:
            return NotOwed("only the client can send its input again", wake=False)
        retry_run_id = str(run_id)
    computer_lost = interrupted and metadata.get(RESTART_REASON_META) == COMPUTER_LOST_REASON
    lost_again = computer_lost and bool(state.get("resumes_lost_computer"))
    if lost_again:
        # The resume of a turn that lost its computer lost it again: a
        # machine that keeps dropping would otherwise resume without end.
        # The subagents its stop took down are still offered back.
        interrupted, retry_run_id = False, None
    runs_as, offered = await _offered(thread_id, state, stopped, interrupted=interrupted)
    if not interrupted and not offered:
        return NotOwed(
            "the turn resuming a lost computer lost it again"
            if lost_again
            else "nothing the restart stopped is left to offer back",
            wake=False,
        )
    if runs_as is None:
        return NotOwed("nobody is recorded as its turn's sender", wake=False)
    call = None
    if interrupted:
        call = await mention.still_owed(thread_id, metadata)
        if isinstance(call, NotOwed):
            return replace(call, wake=False)
    return OwedResume(
        user_id=runs_as,
        workspace_id=str(state["workspace_id"]),
        interrupted=interrupted,
        tasks=tuple(
            StoppedTask(task["task_id"], task["subagent_type"], task["description"])
            for task in offered
        ),
        retry_run_id=retry_run_id,
        computer_lost=computer_lost,
        call=call,
        subagents_enabled=metadata.get("subagents_enabled") if interrupted else None,
    )


RESTART_PIPELINE = ReportPipeline(
    log_prefix="[RESTART_RESUME]",
    request_ns=uuid.UUID("b3c1f0d4-6a2e-4f8b-9d17-52e0c4a9f6e3"),
    busy_cap=120.0,
    # The resumed turn is an ordinary turn that settles on its own; held
    # through it, the resumes of a restart that stopped many threads would
    # queue past their TTL.
    terminal_cap=None,
    verdict=resume_verdict,
    subject=lambda job: f"restart of run {(job.get('payload') or {}).get('run_id')}",
    # A turn the user starts while the job waits takes the resume's place.
    recheck=True,
    turn=resume_turn,
    # The thread is held for the resume, so it never parks behind its stop.
    parks=False,
)


async def execute_restart_resume(job: dict) -> None:
    """Resume what a restart stopped (``run_report_back``). A process that
    is draining leaves the job to the next one, and the claim does not
    count: a drain longer than the retries would otherwise run it dead before
    there is a next process. One that is not owed is settled (:func:`settle_unowed`)."""
    from src.server.database.runs import outbox_alerts
    from src.server.services.runs import restart_drain

    if restart_drain.draining():
        await outbox_alerts.wait_for_room(
            str(job["hook_outbox_id"]), attempts=job["attempts"], wait_s=_DRAIN_WAIT_S
        )
        return
    declined = await run_report_back(job, RESTART_PIPELINE)
    if declined is not None:
        await settle_unowed(job, refire=isinstance(declined, FiringRunsAgain))


async def settle_unowed(job: Mapping[str, Any], *, refire: bool = False) -> None:
    """Settle what a resume that will not come held.

    With the stopped run still the thread's last it becomes an ordinary stop,
    whose held-back jobs go out now (``settle_declined``), its firing's settle
    among them, and the notifications parked behind it are released. A user's
    newer turn carries the rest on but not the firing, which ends interrupted,
    as it would have without a resume (``settle_unresumed``). Either way a
    workspace bot's calls the stopped run took close as refused, unless
    answered (``close_cut_calls``). A resume that ran settles all of it at its
    own end. Safe to run again."""
    from src.server.database import thread_post_calls as calls_db
    from src.server.database.runs import restart_resume as rr_db
    from src.server.ports.outbox import nudge
    from src.server.services.automation_settlement import settle_unresumed

    run_id = (job.get("payload") or {}).get("run_id")
    if not run_id:
        return
    # First, while the run still reads as the restart's.
    await calls_db.close_cut_calls(str(run_id))
    if await rr_db.settle_declined(
        str(job["conversation_thread_id"]), str(run_id), refire=refire
    ):
        nudge()
    else:
        await settle_unresumed(str(run_id))


def register_outbox_executors() -> None:
    from src.server.ports.outbox import register_hook_executor

    register_hook_executor(RESTART_RESUME_HOOK, execute_restart_resume)
