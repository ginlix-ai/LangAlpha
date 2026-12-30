"""Shared machinery for synthetic notification turns.

Two dispatch relationships post system-authored turns into a watching
thread when background work finishes: Chief of Staff←analyst report-backs and
agent←background-subagent task report-backs. Both need the same transport
discipline: a park while the receiving thread is busy, an admission-aware
POST defer loop bounded by the outbox lease, and a terminal wait that holds
the job (and thus the per-thread ordering chain) open until the
notification turn settles. The pending-registries deliberately stay
separate (Redis reserve machinery for hand-offs, open outbox rows for tasks);
only this turn machinery is shared.
"""

import asyncio
import contextlib
import logging
import os
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Awaitable, Callable, Mapping, Optional, Protocol

from src.server.contracts.status import (
    asked_for,
    is_computer_lost_stop,
    is_restart_interrupted,
    restart_resume_expired,
    waited_for_computer,
)
from src.server.database.runs.hook_jobs import AWAITED_COMPUTER_SINCE

logger = logging.getLogger(__name__)

# Admission statuses worth deferring on (vs terminal 4xx drops): capacity,
# credit, and rate-limit gates clear on their own.
DEFER_STATUSES = {402, 403, 429}

# 429s that are this server's capacity rather than the user's usage limit, as
# the automation executor splits them: only these clear within a wait here.
_CAPACITY_429_TYPES = frozenset({"burst_limit", "service_unavailable"})

_TERMINAL_POLL = 5.0

# A thread whose latest attempt is one of these cannot take a notification
# turn: a live turn takes the report in as a steer, and a POST into an
# interrupted one would collide with its pending HITL checkpoint.
_BUSY_STATUSES = ("interrupted", "in_progress")


async def holds_notifications(thread_id: str, latest: Mapping[str, Any] | None) -> bool:
    """Whether the thread cannot take a notification turn now: its latest
    attempt is live, waits on the user, or is a turn a restart stopped,
    which holds the thread for its resume (``report_back.restart``) for as
    long as one may come. The resume takes the held reports in."""
    if not latest:
        return False
    if latest.get("status") == "in_progress":
        return True
    if is_restart_interrupted(latest) and not restart_resume_expired(latest):
        return True
    return await waits_on_user(thread_id, latest)


async def waits_on_user(thread_id: str, latest: Mapping[str, Any]) -> bool:
    """Whether the thread's latest attempt leaves it waiting on the user: it
    is interrupted, or it was stopped or failed over a card an earlier run
    paused on, which a notification turn would go past, answering the call
    it holds with a cancellation."""
    status = latest.get("status")
    if status == "interrupted":
        return True
    if status not in ("cancelled", "error"):
        return False
    return await _card_waits(thread_id)


async def card_to_set_aside(payload: Mapping[str, Any], thread_id: str) -> Optional[str]:
    """The run of the card a report's turn sets aside rather than waits on,
    or None: the idle-card sweep released the report past that card
    (``release_reports_behind_idle_cards``), it is still the thread's latest
    run, and it is not an order, which only the user decides."""
    from src.server.database.runs import lifecycle as tl_db
    from src.server.database.runs.notification_parking import CARD_RELEASED_FOR
    from src.server.services import pending_work

    card_run = payload.get(CARD_RELEASED_FOR)
    if not card_run:
        return None
    latest = await tl_db.get_latest_attempt(thread_id)
    if card_run != str((latest or {}).get("conversation_response_id")):
        return None
    if await pending_work.awaits_app_answer(thread_id):
        return None
    return card_run

async def _card_waits(thread_id: str) -> bool:
    """Whether the thread's next turn would find a card waiting, read where a
    turn starts (``turn_base_checkpoint_id``), so a fork that pinned the
    branch back to a card counts."""
    from src.server.utils.checkpoint_helpers import (
        get_checkpointer,
        turn_base_checkpoint_id,
        waiting_interrupt_ids,
    )

    checkpointer = get_checkpointer()
    base = await turn_base_checkpoint_id(checkpointer, thread_id)
    return bool(await waiting_interrupt_ids(checkpointer, thread_id, base))


@dataclass(frozen=True)
class NotOwed:
    """A report nothing is owed for any more: its executor drops it, and a
    live turn may close it without a word."""

    reason: str
    # Whether watchers riding the report's pending chip are told to reconcile
    # now rather than at the drainer's close.
    wake: bool = True


@dataclass(frozen=True)
class NotYet:
    """A report that cannot be decided until its thread settles: its job asks
    again after ``wait_s``, the claim not counted."""

    reason: str
    wait_s: int


def stop_already_covered(parent: Mapping[str, Any] | None, settled_at: datetime | None) -> bool:
    """Whether the user stopped the turn behind a report after the work it
    reports on had settled (``settled_at``).

    A cancel finalize releases every parked report-back on the thread, so
    without this the stop itself opens a synthetic turn: billable model work
    a second after the user asked for none. Narrow on purpose: only a result
    that had already settled when they stopped. A run that ended *after* the
    cancel is news the stop cannot have been about, and announcing it is the
    entire job of a report-back; a blanket "the thread was cancelled once"
    test would silence every later completion instead.

    Read off the work's own parent attempt, never the thread's newest one: a
    task launched by turn A can settle while turn B runs, and cancelling B
    must not read A's earlier settle as covered; and once the user starts
    another turn after the stop, the drop still holds, whichever of the
    drainer or that turn reaches the report first.

    Undecidable without both stamps, and silence is the worse failure, so a
    missing one notifies. A shutdown or recovery cancels a turn too, and asked
    for nothing, so only the user's own stop counts, and the account's
    suspension's, after which no turn may run for the report.
    """
    if not asked_for(parent):
        return False
    stopped_at = parent.get("cancel_requested_at")
    if stopped_at is None or settled_at is None:
        return False
    return settled_at <= stopped_at


class Owed(Protocol):
    """A report still owed, as its pipeline's verdict reads it."""

    @property
    def user_id(self) -> Optional[str]: ...

    @property
    def workspace_id(self) -> Optional[str]: ...

    @property
    def report_source(self) -> Optional[dict]:
        """What history captions the hidden turn with; None for no caption."""

    def message(self, *, steered: bool) -> str: ...


def message_turn(owed: Owed, request_key: str) -> tuple[str, dict]:
    """The thread route and body of a turn that tells the agent ``owed``,
    hidden from the user."""
    body = {
        "messages": [{"role": "user", "content": owed.message(steered=False)}],
        "workspace_id": owed.workspace_id,
        "query_type": "system",
        "request_key": request_key,
    }
    # The message is hidden, so history captions the turn from this.
    if owed.report_source:
        body["report_source"] = owed.report_source
    return "messages", body


async def as_old_as(payload: Mapping[str, Any], *run_ids: Optional[str]) -> dict[str, float]:
    """The field of a report's turn that says how long an order it leads to
    waited for a computer (``contracts.status.WAITED_META``): as long as what
    the runs that set the work going were asked, and then as long as the
    report's own job (``payload``) was parked for one. A run its computer
    dropped under still waits, so its own count covers the job's."""
    from src.server.database.runs import lifecycle as tl_db

    ran = {str(run_id) for run_id in run_ids if run_id}
    since = payload.get(AWAITED_COMPUTER_SINCE)
    parked = timedelta(seconds=max(time.time() - since, 0)) if since else timedelta(0)
    longest = parked
    for run_id in ran:
        run = await tl_db.get_run(run_id)
        waited = waited_for_computer(run)
        longest = max(longest, waited if is_computer_lost_stop(run) else waited + parked)
    return {"waited_s": longest.total_seconds()} if longest else {}


@dataclass
class TakenIn:
    """What a pipeline's ``take_in`` hands the POST of a report's own turn:
    the report as that turn tells it, and how the POST went (``settle``),
    which says whether anything set up for the turn is kept."""

    owed: Any
    #: A POST that got no definite answer: it may have been admitted.
    unanswered: bool = False
    outcome: Optional[str] = None
    #: The run the POST dispatched, or adopted as one an earlier POST of the
    #: same request key started.
    run_id: Optional[str] = None

    async def on_unanswered(self) -> None:
        self.unanswered = True

    def settle(self, outcome: str, run_id: Optional[str] = None) -> None:
        self.outcome, self.run_id = outcome, run_id

    @property
    def admitted_maybe(self) -> bool:
        """Whether the turn may have been admitted: it was (``dispatched``,
        an earlier POST's run adopted included), or a POST got no definite
        answer. Every other outcome answered that nothing started."""
        return self.unanswered or self.outcome == "dispatched"


@contextlib.asynccontextmanager
async def _as_is(owed: Any):
    yield TakenIn(owed)


@dataclass(frozen=True)
class ReportPipeline:
    """One kind of report-back on its thread's own chain: how its executor
    posts it as a turn of its own (``run_report_back``) and how a live turn
    takes it in (``report_back.steer``)."""

    log_prefix: str
    #: Its own request-key namespace, so a job id never mints the same key
    #: for two pipelines.
    request_ns: uuid.UUID
    #: How long a POST waits out a busy thread before the job re-parks.
    busy_cap: float
    #: How long the job stays open waiting for its turn to end; None acks it
    #: once its turn is admitted.
    terminal_cap: Optional[float]
    #: ``NotOwed`` or an ``Owed``, against the ledger: the one eligibility
    #: the executor and a live turn decide by.
    verdict: Callable[[Mapping[str, Any]], Awaitable["Owed | NotOwed"]]
    #: The short label log lines name the report by.
    subject: Callable[[Mapping[str, Any]], str]
    #: Ask the verdict again before each POST: for a report the agent may
    #: see some other way while the POST waits, which must then open no turn.
    recheck: bool = False
    #: Asked before each POST in place of the whole verdict, where a cheaper
    #: read says whether the report is still owed.
    still_due: Optional[Callable[[Mapping[str, Any]], Awaitable[bool]]] = None
    #: Runs once the turn carrying the report was admitted, on a resume too.
    on_dispatched: Optional[Callable[[Mapping[str, Any]], Awaitable[None]]] = None
    #: Completes an owed report with the owner and workspace a turn of its own
    #: posts as, where the verdict cannot read them for free; only the
    #: executor needs them, so a live turn's offer never pays the read.
    owner: Optional[Callable[[Mapping[str, Any], Any], Awaitable["Owed | NotOwed"]]] = None
    #: The thread route and body of the turn an owed report posts.
    turn: Callable[[Any, str], tuple[str, dict]] = message_turn
    #: Around the POST of a report's own turn: sets up what the turn is to
    #: carry (``TakenIn``), as the turn is admitted, and keeps it only if
    #: the turn may have been. None posts the report as it is.
    take_in: Optional[Callable[[Mapping[str, Any], Any], Any]] = None
    #: Park behind a thread that holds notifications, until a turn's ending
    #: releases the job. False for a kind the thread is held for, whose
    #: verdict decides when it may post: a refused POST asks again by the
    #: clock instead.
    parks: bool = True
    #: Tell the drainer once the job only waits for its turn to end, so it
    #: holds no slot other work needs (``ports.outbox.only_waits_now``): for
    #: calls people make, whose turns are bounded as any send's are.
    waits_apart: bool = False
    #: Writes the run a job's turn is to its payload, in place of
    #: ``outbox.merge_job_payload``, for a report that records its run on a
    #: row of its own in the same transaction.
    dispatched: Optional[Callable[[str, dict[str, Any]], Awaitable[Any]]] = None

    def request_key(self, job_id: str) -> str:
        """The request key a job's notification turn is admitted under."""
        return str(uuid.uuid5(self.request_ns, job_id))


async def run_report_back(job: dict, p: ReportPipeline) -> Optional[NotOwed]:
    """Execute one report-back job of pipeline ``p``; the ``NotOwed`` it
    ended on when it posts no turn and never will, None when a turn ran or
    the job comes back.

    Sole caller is the hook-outbox drainer: raising nacks, returning acks.
    The job stays open (lease-heartbeated) until the notification run ends,
    so the thread's chain stays in order. Crash-safe resume via
    ``dispatched_run_id`` and the job-deterministic request key. A thread
    found busy or interrupted, or a busy-wait cap, re-parks the job instead
    of dropping it: the thread's next dead-turn finalize releases it.
    """
    from src.server.database.runs import lifecycle as tl_db
    from src.server.database.runs import notification_parking as parking_db
    from src.server.database.runs import outbox as outbox_db
    from src.server.database.runs import outbox_alerts as outbox_alerts_db
    from src.server.ports.outbox import LEASE_SECONDS, MAX_ATTEMPTS, only_waits_now
    from src.server.services.report_back.handoff import wake
    from src.server.services.report_back.subagent import publish_cleared_wake
    from src.utils.cache.redis_cache import get_cache_client

    payload = job.get("payload") or {}
    thread_id = job.get("conversation_thread_id") or payload.get("thread_id")
    job_id = str(job["hook_outbox_id"])
    attempts = job["attempts"]
    subject = p.subject(job)
    log = p.log_prefix

    if not thread_id:
        logger.warning(f"{log} Job {job_id} missing thread; dropping")
        return NotOwed("its job names no thread", wake=False)
    # psycopg returns uuid columns as UUID objects; wake payloads are
    # json.dumps'd.
    thread_id = str(thread_id)

    async def _fence() -> bool:
        return await outbox_db.extend_job_lease(job_id, LEASE_SECONDS, attempts=attempts)

    async def _repark() -> str | None:
        status = await parking_db.defer_claimed_job(
            job_id, attempts=attempts, max_attempts=MAX_ATTEMPTS
        )
        logger.info(
            f"{log} Re-parked job {job_id} for {subject} on thread {thread_id} "
            f"(status={status})"
        )
        return status

    rb_run_id = payload.get("dispatched_run_id")
    if not rb_run_id:
        # The job was enqueued unconditionally with the work's end; whether a
        # notification is still owed is decided here, at claim time.
        verdict = await p.verdict(job)
        if isinstance(verdict, NotYet):
            logger.info(
                f"{log} Asking again in {verdict.wait_s}s for {subject} on thread "
                f"{thread_id}: {verdict.reason}"
            )
            await outbox_alerts_db.wait_for_room(job_id, attempts=attempts, wait_s=verdict.wait_s)
            return None
        if p.owner is not None and not isinstance(verdict, NotOwed):
            verdict = await p.owner(job, verdict)
        if isinstance(verdict, NotOwed):
            logger.info(f"{log} Dropping {subject} on thread {thread_id}: {verdict.reason}")
            if verdict.wake:
                # Watchers may be riding the pending chip on this job: tell
                # them to reconcile now instead of via the backstop.
                await publish_cleared_wake(thread_id)
            return verdict
        if not verdict.user_id:
            logger.warning(
                f"{log} Job {job_id} on thread {thread_id}: owner unresolvable; dropping"
            )
            return NotOwed("its owner is unresolvable", wake=False)

        # Read before the look: a turn whose finalize runs while this job is
        # claimed releases nothing for it, and this is how a capped wait
        # below tells that one ended meanwhile.
        at_claim = run_marker(await tl_db.get_latest_attempt(thread_id))
        card_run = await card_to_set_aside(payload, thread_id)

        # A live turn takes the report in as a steer before its next model
        # call (``report_back.steer``).
        if await park_unless_ready(
            job_id,
            attempts,
            thread_id,
            workspace_id=verdict.workspace_id,
            log_prefix=log,
            subject=subject,
            wait_for_thread=p.parks and card_run is None,
            wait_for_computer=not getattr(verdict, "without_computer", False),
        ):
            return None

        async def _still_due() -> bool:
            if p.still_due is not None:
                return await p.still_due(job)
            return not isinstance(await p.verdict(job), NotOwed)

        async with (p.take_in(job, verdict) if p.take_in else _as_is(verdict)) as taken:
            route, body = p.turn(taken.owed, p.request_key(job_id))
            if card_run is not None:
                logger.info(
                    f"{log} Setting aside the card of run {card_run} on thread "
                    f"{thread_id} for {subject}: unanswered past "
                    f"{parking_db.CARD_IDLE.total_seconds() / 60:.0f} min"
                )
                body = {**body, "set_aside_card_of": card_run}
            if route == "messages":
                sent_by = payload.get("sent_by_run_id") or job.get("run_id")
                body = {**body, **await as_old_as(payload, *getattr(verdict, "told_by", (sent_by,)))}
            outcome, rb_run_id = await post_notification_turn(
                thread_id=thread_id,
                body=body,
                user_id=verdict.user_id,
                wait_cap=p.busy_cap,
                heartbeat=_fence,
                log_prefix=log,
                subject=subject,
                still_due=_still_due if p.recheck or p.still_due else None,
                # A pipeline's own check asks whether the report may still be
                # delivered at all, which an unanswered POST does not settle.
                recheck_unanswered=p.still_due is not None,
                on_unanswered=taken.on_unanswered,
                room_fails_fast=not getattr(verdict, "closes_when_full", False),
                room_refuses=getattr(verdict, "closes_when_full", False),
                refusal_fails_fast=getattr(verdict, "ends_on_refusal", False),
                route=route,
                on_refusal=(
                    verdict.refused if getattr(verdict, "closes_on_refusal", False) else None
                ),
            )
            taken.settle(outcome, rb_run_id)
        if outcome == "lost":
            return None  # reclaimed: the live owner resumes; no teardown
        if outcome == "refused":
            return NotOwed("its turn was refused for the account it runs as", wake=False)
        if outcome == "full":
            # A report whose turn runs on an account other than the thread's
            # steps behind the thread's other reports first (``held``), so
            # one account's wait holds up nobody else's.
            held = getattr(verdict, "held", None)
            if held is not None:
                await held(job_id, attempts)
            await outbox_alerts_db.wait_for_room(job_id, attempts=attempts, wait_s=TURN_ROOM_WAIT_S)
            return None
        if outcome == "superseded":
            await publish_cleared_wake(thread_id)
            return NotOwed("a newer turn took its place", wake=False)
        if outcome == "cap" and not p.parks:
            await outbox_alerts_db.wait_for_room(job_id, attempts=attempts, wait_s=TURN_ROOM_WAIT_S)
            return None
        if outcome == "cap":
            # Busy thread. Not a failure: park until the next dead-turn
            # finalize re-releases the job, or now if a turn ended while this
            # claim held it. Only on an ending: a thread that refused every
            # POST while idle (no credit) would otherwise spin the job
            # through its attempts to dead.
            if await _repark() == "pending" and await release_if_a_turn_ended(
                thread_id, at_claim
            ):
                logger.info(
                    f"{log} A turn on thread {thread_id} ended during the claim; "
                    f"released {subject} for one more look"
                )
            return None
        if outcome in ("deleted", "drop"):
            # Thread gone or terminal rejection: ack, nothing owed.
            return NotOwed(f"the thread refused it ({outcome})", wake=False)
        if rb_run_id is None:
            raise RuntimeError(
                f"{log} {subject} dispatched without a run_id; nacking to recover "
                f"it via request_key dedup"
            )
        # The resume pointer: after this a reclaim resumes the terminal wait
        # (before it, request_key dedup makes the re-POST safe). A failed
        # merge must nack: recents are derived from dispatched_run_id on done
        # rows, so acking without it erases the notification from wake-miss
        # recovery.
        try:
            await (p.dispatched or outbox_db.merge_job_payload)(
                job_id, {"dispatched_run_id": rb_run_id}
            )
        except Exception:
            logger.warning(
                f"{log} Failed persisting dispatched_run_id {rb_run_id} on job "
                f"{job_id}; nacking (request_key dedup makes the re-POST safe)",
                exc_info=True,
            )
            raise
        # Best effort and unfenced: a stale owner's wake still points at the
        # real run.
        try:
            await wake.publish_wake(get_cache_client(), thread_id, run_id=rb_run_id)
        except Exception:
            pass
    else:
        logger.info(
            f"{log} Resuming in-flight notification run {rb_run_id} for {subject} "
            f"on thread {thread_id} (no re-dispatch)"
        )
    if p.on_dispatched is not None:
        # Again on a resume: the claim that dispatched may have died before it.
        await p.on_dispatched(job)
    if p.terminal_cap is None:
        return None

    if p.waits_apart:
        only_waits_now()
    outcome = await await_run_terminal(
        job_id, attempts, rb_run_id, wait_cap=p.terminal_cap, log_prefix=log
    )
    if outcome == "timeout":
        # Nothing to tear down: ack and release the chain; the run row is the
        # durable record of what happened.
        logger.warning(
            f"{log} Terminal wait cap hit for {subject} on thread {thread_id}; "
            f"acking anyway"
        )
    # No recovery-ledger write here: the drainer's ack (status='done' +
    # completed_at) is the ledger, which the status slice derives its
    # recents from.
    return None


async def park_unless_ready(
    job_id: str,
    attempts: int,
    thread_id: str,
    *,
    workspace_id: Optional[str],
    log_prefix: str,
    subject: str,
    wait_for_thread: bool = True,
    wait_for_computer: bool = True,
    parks_at_ceiling: bool = False,
) -> bool:
    """Park a claimed notification until the turn it posts can run: while its
    thread holds notifications (``park_while_thread_busy``), then while the
    computer that turn runs on cannot be reached
    (``park_while_computer_away``). True when it parked and the caller must
    stop; False when the turn may be posted now.

    ``wait_for_thread`` is False for a notification a live turn takes in some
    other way, ``wait_for_computer`` False for a turn someone watches (the
    user's own steer, theirs to see fail and retry). ``parks_at_ceiling`` is
    as for ``park_while_thread_busy``.
    """
    if wait_for_thread and await park_while_thread_busy(
        job_id,
        attempts,
        thread_id,
        log_prefix=log_prefix,
        subject=subject,
        parks_at_ceiling=parks_at_ceiling,
    ):
        return True
    return wait_for_computer and await park_while_computer_away(
        job_id,
        attempts,
        thread_id,
        workspace_id=workspace_id,
        log_prefix=log_prefix,
        subject=subject,
    )


async def park_while_thread_busy(
    job_id: str,
    attempts: int,
    thread_id: str,
    *,
    log_prefix: str,
    subject: str,
    parks_at_ceiling: bool = False,
) -> bool:
    """Park a claimed report-back while the thread it reports to is live or
    interrupted, until that thread's next dead-turn finalize releases it;
    True when the caller must stop.

    The re-read closes the race where that finalize landed between the
    status read and the park (its release pass saw no deferred row yet),
    releasing the job itself. It waits out a finalize still in flight: one
    whose release pass ran before the park reads live to a plain read until
    it commits, and the job would then wait on a turn already over, holding
    up every later notification on its chain. ``parks_at_ceiling`` is for a
    type the defer still parks at the attempts ceiling (an alert: a price
    target's or a wakeup's notice, held for the thread's next turn), so the
    re-read covers it there too; a steer settled there instead is not
    parked, and has nothing to release.

    Held by a card under a stopped or failed attempt, the park does not spend
    the claim: each stop over the card releases the job again, and a user
    stopping a few sends before answering must not run it dead.
    """
    from src.server.database.runs import lifecycle as tl_db
    from src.server.database.runs import notification_parking as parking_db
    from src.server.ports.outbox import MAX_ATTEMPTS

    latest = await tl_db.get_latest_attempt(thread_id)
    if not await holds_notifications(thread_id, latest):
        return False
    parked = await parking_db.defer_claimed_job(
        job_id,
        attempts=attempts,
        max_attempts=MAX_ATTEMPTS,
        waits_on_user=latest.get("status") not in _BUSY_STATUSES,
    )
    logger.info(
        f"{log_prefix} Parked job {job_id} for {subject} while thread "
        f"{thread_id} holds it, latest run {latest.get('status')} (status={parked})"
    )
    if parked == "pending" or (parked == "exhausted" and parks_at_ceiling):
        latest = await tl_db.get_latest_attempt(thread_id, wait_for_finalize=True)
        if not await holds_notifications(thread_id, latest):
            await release_parked_notifications(thread_id)
    return True


async def park_while_computer_away(
    job_id: str,
    attempts: int,
    thread_id: str,
    *,
    workspace_id: Optional[str],
    log_prefix: str,
    subject: str,
) -> bool:
    """Park a claimed notification while the computer its turn would run on
    cannot be reached, until that computer connects again; True when the
    caller must stop.

    A wake or report-back is nobody's request now: posted while the user's
    machine sleeps, its turn would fail at the connect after its notice was
    read as delivered, and nothing would deliver it again. Held instead, a
    wakeup's notice stays unread, so the slots its series reaches meanwhile
    are skipped and the machine's return brings one wake, not a burst. The
    drainer releases it once the computer's tunnel is live again
    (``notification_parking.release_for_reachable_computers``).
    """
    from src.server.database.runs import notification_parking as parking_db
    from src.server.services.ssh_tunnel_reach import computer_away

    if not workspace_id:
        from src.server.database import conversation as conv_db

        thread = await conv_db.get_thread_by_id(thread_id)
        workspace_id = str((thread or {}).get("workspace_id") or "") or None
    if not workspace_id:
        return False
    away = await computer_away(str(workspace_id))
    if away is None:
        return False
    parked = await parking_db.park_for_computer(
        job_id, attempts=attempts, computer_id=str(away["computer_id"])
    )
    logger.info(
        f"{log_prefix} Parked job {job_id} for {subject} on thread {thread_id} "
        f"until computer {away['computer_id']} can be reached again "
        f"(parked={parked})"
    )
    return True


async def release_parked_notifications(thread_id: str) -> None:
    """Release the thread's parked notifications and wake the drainer, as the
    finalize of a turn that ended would have, for a caller that held one
    while that finalize ran and so was skipped by its release."""
    from src.server.database.pool import get_db_connection
    from src.server.database.runs import notification_parking as parking_db
    from src.server.ports.outbox import nudge

    async with get_db_connection() as conn:
        await parking_db.release_deferred_notifications(conn, thread_id)
    try:
        nudge()
    except Exception:
        pass


def run_marker(latest: dict | None) -> tuple[str, str] | None:
    """The thread's latest run as id and status, for a later read to tell
    whether a run ended in between."""
    if not latest:
        return None
    return str(latest.get("conversation_response_id")), str(latest.get("status"))


async def release_if_a_turn_ended(thread_id: str, since: tuple[str, str] | None) -> bool:
    """Release the thread's parked notifications when its latest run has
    ended since ``since`` (``run_marker`` read when the caller's claim
    began) and none is live or awaiting the user; True when it released.

    That run's finalize found the caller's job claimed and released nothing
    for it, so a job the caller then parked would miss the look the ending
    buys. Released only on a change: a claim that met no new ending leaves
    its job parked, so a refusal on every look cannot loop.
    """
    from src.server.database.runs import lifecycle as tl_db

    # Behind a finalize in flight, as the park's re-read is.
    latest = await tl_db.get_latest_attempt(thread_id, wait_for_finalize=True)
    if not latest or await holds_notifications(thread_id, latest):
        return False
    if run_marker(latest) == since:
        return False
    await release_parked_notifications(thread_id)
    return True


async def earlier_wake(key: str, thread_id: str, *, log_prefix: str) -> dict | None:
    """The run an earlier claim's POST started under ``key``, or None.

    Request keys are unique across every thread, so a run holding the key on
    another thread is not this notice's wake, and stamping the notice to it
    would mark delivered a notice this thread never saw.
    """
    from src.server.database.runs import lifecycle as tl_db

    earlier = await tl_db.find_run_by_request_key(key)
    if earlier is None:
        return None
    if str(earlier.get("conversation_thread_id")) != thread_id:
        logger.warning(
            f"{log_prefix} Request key {key} names run "
            f"{earlier.get('conversation_response_id')} on another thread "
            f"than {thread_id}; not adopting it"
        )
        return None
    return earlier


async def post_notification_turn(
    *,
    thread_id: str,
    body: dict,
    user_id: str,
    wait_cap: float,
    heartbeat=None,
    log_prefix: str,
    subject: str = "",
    still_due=None,
    recheck_unanswered: bool = False,
    busy_fails_fast: bool = False,
    refusal_fails_fast: bool = False,
    on_unanswered=None,
    on_plan_limited=None,
    room_fails_fast: bool = False,
    room_refuses: bool = False,
    suspension_waits: bool = False,
    route: str = "messages",
    on_refusal=None,
) -> tuple[str, str | None]:
    """POST a synthetic turn to ``thread_id``, deferring through admission.

    Returns ``(outcome, run_id)`` where outcome is ``"dispatched"`` (run_id
    set), ``"drop"`` (terminal 4xx), ``"cap"`` (exhausted defer-wait — the
    target may simply be busy; the caller picks drop vs park), ``"deleted"``
    (target thread 404), ``"lost"`` (the ``heartbeat`` fence failed —
    caller must stop with no teardown), ``"superseded"`` (``still_due``
    said no; no turn was started), or ``"taken"`` (START refused the steer
    the body carries: a live turn took it, or it already ended). Defers with backoff on 409, >=500,
    and ``DEFER_STATUSES``, bounded by ``wait_cap`` — except a 409 whose
    detail is ``duplicate_request``: that's a prior POST of this same
    ``request_key`` that already started a run, adopted as ``"dispatched"``.
    ``heartbeat`` (async -> bool) runs every defer iteration so a long
    busy-wait can't outlive the caller's outbox lease. ``still_due`` (async
    -> bool) is asked before each POST until one gets no definite answer (a
    transport error or a 5xx): that POST may still be admitted, and only a
    retry's request_key dedup can tell. With ``recheck_unanswered`` it is
    asked after such a POST too, for a check that an admitted turn does not
    change (whether the report may be delivered at all). ``on_unanswered`` (async) runs after
    each such POST, for a caller that must record it outlasting this call.
    ``busy_fails_fast`` returns ``"busy"`` on the first 409 that is not our
    own duplicate, for a caller with a better move than waiting out the
    thread's run (handing its message to that run). A turn refused for a
    suspended account is ``"drop"`` at once, or ``"suspended"`` with
    ``suspension_waits``, for a caller that keeps its message for the account
    to come back to (``SUSPENDED_WAIT_S``).
    ``refusal_fails_fast`` returns ``"refused"`` on the first refusal no wait
    here outlives (``_lasting_refusal``), for a caller that can hand its
    message to the thread's next turn instead of retrying it.
    ``on_plan_limited`` (async, given the refusal's detail) runs on a turn
    the Claude plan refused until it resets (``plan_limited``), which then
    returns ``"plan_limited"``, for a caller that holds its message until then.
    ``room_fails_fast`` returns ``"full"`` on the first refusal for the
    user's Claude Code turns at once (``too_many_turns``), for a caller that
    asks again by the clock (``outbox_alerts.wait_for_room``) rather than waiting
    here for turns on other threads to end.
    ``on_refusal`` (async, given the refusal's detail) runs on the first
    refusal of the account's own (``_account_refusal``), which then returns
    ``"refused"``, for a caller that tells someone why; any other terminal
    4xx is ``"drop"`` as without it.
    ``room_refuses`` counts ``too_many_turns`` among those refusals.
    ``subject`` is a short label for log lines (e.g. the source analyst thread
    or task id). ``route`` is the thread route posted to: ``messages``, or
    ``retry`` with a retry body.
    """
    import aiohttp

    from src.config.env import SERVER_LOOPBACK_URL
    service_token = os.environ.get("INTERNAL_SERVICE_TOKEN", "")

    # With auth enabled, the endpoint rejects an unauthenticated background
    # dispatch (403) — a defer status for this loop, so firing it anyway
    # would busy-wait the whole cap. Drop immediately instead.
    from src.config.settings import background_dispatch_requires_token

    if background_dispatch_requires_token():
        logger.error(
            "%s INTERNAL_SERVICE_TOKEN is not set; notification turn for %s "
            "cannot be dispatched as background. Set it on the backend "
            "service.",
            log_prefix,
            subject or thread_id,
        )
        return "drop", None

    headers = {
        "X-Service-Token": service_token,
        "X-User-Id": user_id,
        "X-Dispatch": "background",
    }
    url = f"{SERVER_LOOPBACK_URL}/api/v1/threads/{thread_id}/{route}"

    deadline = asyncio.get_running_loop().time() + wait_cap
    backoff = 1.0
    answered = True
    async with aiohttp.ClientSession() as session:
        while True:
            if (
                still_due is not None
                and (answered or recheck_unanswered)
                and not await still_due()
            ):
                logger.info(
                    f"{log_prefix} Notification for {subject or thread_id} on "
                    f"thread {thread_id} is superseded; not posting"
                )
                return "superseded", None
            answered = False
            try:
                async with session.post(
                    url,
                    json=body,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(connect=10, sock_read=30),
                ) as resp:
                    answered = resp.status < 500
                    if resp.status < 400:
                        try:
                            run_id = (await resp.json()).get("run_id")
                        except Exception:
                            run_id = None
                        logger.info(
                            f"{log_prefix} Dispatched notification turn to "
                            f"thread {thread_id} for {subject or 'background work'}"
                        )
                        return "dispatched", run_id
                    if resp.status == 404:
                        logger.warning(
                            f"{log_prefix} Thread {thread_id} gone (404); "
                            f"dropping notification for {subject or 'background work'}"
                        )
                        return "deleted", None
                    if resp.status == 409:
                        # A duplicate_request 409 is OUR earlier POST of this
                        # same request_key (crash before the dispatched run id
                        # was persisted): adopt its run instead of deferring
                        # behind it forever.
                        try:
                            detail = (await resp.json()).get("detail")
                        except Exception:
                            detail = None
                        if (
                            isinstance(detail, dict)
                            and detail.get("code") == "duplicate_request"
                            and detail.get("run_id")
                        ):
                            logger.info(
                                f"{log_prefix} Adopting existing notification "
                                f"run {detail['run_id']} for {subject} on "
                                f"thread {thread_id} (request_key dedup)"
                            )
                            return "dispatched", detail["run_id"]
                        if (
                            isinstance(detail, dict)
                            and detail.get("code") == "steer_taken"
                        ):
                            logger.info(
                                f"{log_prefix} {subject or 'Steer'} on thread "
                                f"{thread_id} was taken in elsewhere; not posting"
                            )
                            return "taken", None
                        if busy_fails_fast:
                            return "busy", None
                    if await _account_suspended(resp):
                        if suspension_waits:
                            logger.info(
                                f"{log_prefix} The account is suspended; the "
                                f"notification for {subject or 'background work'} "
                                f"on thread {thread_id} waits"
                            )
                            return "suspended", None
                        # Lifted only by the organization, and a turn started
                        # after that would not be the one this was for.
                        logger.info(
                            f"{log_prefix} The account is suspended; dropping "
                            f"the notification for {subject or 'background work'} "
                            f"on thread {thread_id}"
                        )
                        return "drop", None
                    if on_plan_limited is not None and (plan := await _plan_limited(resp)):
                        logger.info(
                            f"{log_prefix} The Claude plan refused the notification "
                            f"for {subject or 'background work'} on thread {thread_id} "
                            f"until {plan['held_until']}"
                        )
                        await on_plan_limited(plan)
                        return "plan_limited", None
                    if room_fails_fast and await _too_many_turns(resp):
                        logger.info(
                            f"{log_prefix} Thread {thread_id} has no room for another "
                            f"Claude Code turn for {subject or 'background work'}; "
                            f"asking again in {TURN_ROOM_WAIT_S}s"
                        )
                        return "full", None
                    if on_refusal is not None and (
                        await _account_refusal(resp)
                        or (room_refuses and await _too_many_turns(resp))
                    ):
                        logger.info(
                            f"{log_prefix} Thread {thread_id} refused the "
                            f"notification for {subject or 'background work'} "
                            f"({resp.status}) on the account's own limit"
                        )
                        await on_refusal(await _detail(resp))
                        return "refused", None
                    if refusal_fails_fast and await _lasting_refusal(resp):
                        logger.info(
                            f"{log_prefix} Thread {thread_id} refused the "
                            f"notification for {subject or 'background work'} "
                            f"({resp.status}) on a limit that does not clear "
                            f"by itself; not waiting"
                        )
                        return "refused", None
                    if (
                        resp.status == 409
                        or resp.status >= 500
                        or resp.status in DEFER_STATUSES
                        or await _too_many_turns(resp)
                    ):
                        # Don't log the body here: a 429 (credit/burst)
                        # response can carry the user's balance/limit figures.
                        logger.info(
                            f"{log_prefix} Thread {thread_id} cannot admit yet "
                            f"({resp.status}); deferring notification for "
                            f"{subject or 'background work'}"
                        )
                    else:
                        text = await resp.text()
                        logger.warning(
                            f"{log_prefix} Terminal {resp.status} POSTing to "
                            f"thread {thread_id}: {text[:200]}; dropping"
                        )
                        return "drop", None
            except Exception as e:
                logger.warning(
                    f"{log_prefix} HTTP error POSTing to thread {thread_id}: {e}"
                )
            if not answered and on_unanswered is not None:
                await on_unanswered()

            if heartbeat is not None and not await heartbeat():
                logger.warning(
                    f"{log_prefix} Outbox lease lost while deferring the "
                    f"notification POST for {subject or thread_id}; standing down"
                )
                return "lost", None
            await asyncio.sleep(min(backoff, 5.0))
            backoff = min(backoff * 2, 5.0)
            # The deadline gates the NEXT launch (checked after the sleep,
            # immediately before the loop re-POSTs): an attempt must never
            # start past the deadline — a post-deadline takeover could still
            # be holding admission when the drop tears down, orphaning the
            # turn it then starts.
            if asyncio.get_running_loop().time() >= deadline:
                logger.warning(
                    f"{log_prefix} Busy-wait cap hit for {subject or thread_id} "
                    f"on thread {thread_id}"
                )
                return "cap", None


async def _detail(resp) -> dict:
    """A refusal's detail as a dict (``type``/``code`` and ``message``),
    empty where its body has none."""
    try:
        detail = (await resp.json()).get("detail")
    except Exception:
        return {}
    if isinstance(detail, str):
        return {"message": detail}
    return detail if isinstance(detail, dict) else {}


async def _account_suspended(resp) -> bool:
    """A turn refused because the account is suspended."""
    from src.server.services.account import ACCOUNT_SUSPENDED

    if resp.status != 403:
        return False
    try:
        detail = (await resp.json()).get("detail")
    except Exception:
        return False
    return isinstance(detail, dict) and detail.get("type") == ACCOUNT_SUSPENDED


async def _plan_limited(resp) -> dict | None:
    """The detail of a turn admission refused because the Claude plan is used
    up until ``held_until`` (``require_plan``), else None."""
    if resp.status != 400:
        return None
    try:
        detail = (await resp.json()).get("detail")
    except Exception:
        return None
    if (
        isinstance(detail, dict)
        and detail.get("type") == "claude_code_off"
        and detail.get("reason") == "plan_limited"
        and isinstance(detail.get("held_until"), str)
    ):
        return detail
    return None


# How long a notification refused for the user's Claude Code turns at once
# waits before it asks again (``room_fails_fast``).
TURN_ROOM_WAIT_S = 60

# How long a notification refused for a suspended account waits before it
# asks again (``suspension_waits``): as long as a one-time automation's
# firing is put off (``automation_executions.DEFER_INTERVAL``), so a
# reinstated account gets it within the hour, and a long suspension costs
# one refused request an hour.
SUSPENDED_WAIT_S = 3600


async def _too_many_turns(resp) -> bool:
    """A Claude Code turn refused because the user runs as many at once as
    they may (``too_many_turns``), which lifts as those end: wakes held for
    one plan reset all come due in the same minute."""
    if resp.status != 400:
        return False
    try:
        detail = (await resp.json()).get("detail")
    except Exception:
        return False
    return isinstance(detail, dict) and detail.get("type") == "claude_code_off" and detail.get("reason") == "too_many_turns"


async def _lasting_refusal(resp) -> bool:
    """A refusal no wait under one claim outlives: payment required, or a
    429 for the user's usage limit rather than this server's capacity.

    A 403 is not one. A missing provider is the user's to set up and a wrong
    dispatch token the operator's to fix, either of which can happen while this
    waits; both still reach the caller once the wait runs out. An access tier
    the platform cannot be asked for answers 503, which defers like any 5xx.
    """
    if resp.status == 402:
        return True
    if resp.status != 429:
        return False
    try:
        detail = (await resp.json()).get("detail")
    except Exception:
        return False
    return isinstance(detail, dict) and detail.get("type") not in _CAPACITY_429_TYPES


async def _no_provider(resp) -> bool:
    """A turn refused because the account has no model provider set up."""
    if resp.status != 403:
        return False
    try:
        detail = (await resp.json()).get("detail")
    except Exception:
        return False
    return isinstance(detail, dict) and detail.get("type") == "no_provider"


async def _account_refusal(resp) -> bool:
    """A refusal only the account's own person can lift: a lasting one
    (``_lasting_refusal``), its Claude plan used up (``_plan_limited``), or
    no provider set up (``_no_provider``)."""
    return (
        await _lasting_refusal(resp)
        or await _plan_limited(resp) is not None
        or await _no_provider(resp)
    )


async def await_run_terminal(
    job_id: str,
    attempts: int,
    run_id: str,
    *,
    wait_cap: float,
    log_prefix: str,
) -> str:
    """Hold an outbox job open until ``run_id`` reaches terminal.

    Polls the durable run row; each iteration first heartbeats the fenced
    lease. Returns ``"terminal"`` (run settled), ``"lease_lost"`` (another
    drainer owns the job — caller must stand down with NO teardown), or
    ``"timeout"`` (never reached terminal, or the row vanished for good —
    caller applies its own fenced disposition). A missing run row is NOT
    treated as deletion: dispatched admission returns the run id before the
    START transaction commits, so an early poll legitimately sees nothing.
    """
    from src.server.database.runs import outbox as outbox_db
    from src.server.database.runs import lifecycle as tl_db
    from src.server.ports.outbox import LEASE_SECONDS

    deadline = asyncio.get_running_loop().time() + wait_cap
    while True:
        if not await outbox_db.extend_job_lease(
            job_id, LEASE_SECONDS, attempts=attempts
        ):
            logger.info(
                f"{log_prefix} Lease lost on job {job_id} while awaiting "
                f"run {run_id}; standing down"
            )
            return "lease_lost"
        run = await tl_db.get_run(run_id)
        if run is not None and run.get("status") != "in_progress":
            return "terminal"
        if asyncio.get_running_loop().time() >= deadline:
            logger.warning(
                f"{log_prefix} Terminal wait cap hit awaiting run {run_id} "
                f"(row {'missing' if run is None else 'in_progress'})"
            )
            return "timeout"
        await asyncio.sleep(_TERMINAL_POLL)
