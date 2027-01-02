"""Uniform terminal hooks via the durable outbox (v4 1.7, invariant I5).

Every required post-commit effect of a run's terminal transition is a
unique idempotent ``hook_outbox`` row written INSIDE the finalize
transaction, and executed afterwards by the ``HookOutboxDrainer``. The
decision table (``build_finalize_jobs``) lives in ``database.runs.hook_jobs``;
``finalize_run`` applies it as the DEFAULT from the row's START-stamped
metadata — no finalize path can skip required effects. The job protocol is
multi-worker safe: committed claims, lease-expiry reclaim, stable
idempotency keys, per-ordering-key FIFO, effect-before-ack retry safety —
competing drainers (one per worker) share the same table.

Effects validate their own applicability at execution time (an ordinary
run's report_back / watch_clear no-ops on a confirmed-absent origin), and
RAISE on transport failure so the drainer's nack/backoff — never a
swallowed read — is the retry path.
"""

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, Iterable, Optional

from src.server.database.runs import notification_parking as parking_db
from src.server.database.runs import outbox as outbox_db
from src.server.database.runs import outbox_alerts as outbox_alerts_db
from src.server.database.runs import restart_resume as restart_db
from src.server.database.ssh_tunnels import AWAY_GIVE_UP_DAYS
from src.server.ports.outbox import (
    ONLY_WAITS,
    _CLOSE_FOLLOWUPS,
    _EXECUTORS,
    _EXHAUST_FOLLOWUPS,
    LEASE_SECONDS,
    MAX_ATTEMPTS,
    bind_drainer_wake,
)

logger = logging.getLogger(__name__)

CLAIM_BATCH = 20
POLL_INTERVAL = 5.0
# Bound on concurrently executing jobs per drainer. Same-ordering-key jobs are
# never co-claimable (the claim query hides a job while an earlier open job
# shares its key), so concurrency here never reorders a chain.
MAX_CONCURRENT_JOBS = 10
# task_report_back jobs hold their slot through an entire notification
# turn (sandbox bringup + a full agent run — tens of minutes); cap their
# share so a burst of tail completions can't starve hand-off report-backs and
# cheap wakes. Excluded types stay unclaimed but still head their chains.
TASK_RB_INFLIGHT_QUOTA = 3
# command_report_back jobs hold their slot through a whole notification turn
# too, and one deploy restarting many computers can end many commands at
# once, so they get the same share.
COMMAND_RB_INFLIGHT_QUOTA = 3
# A message from another agent or an automation's stop notice holds its slot
# through a notification turn too, and one agent can message many threads at
# once, so each gets the same share.
AGENT_MESSAGE_INFLIGHT_QUOTA = 3
# market_target jobs ride out admission refusals holding their slot, and each
# thread's notices are their own chain, so one market-wide move (or a session
# close, which every target on the venue warns ahead of) makes a job due on
# every watching thread at once. Cap their share too, or a burst of wakes
# refused for credit or rate could pin every slot and stall steers and
# report-backs for everyone. A claim never asks for more jobs than the room
# left under any quota, so a burst cannot overshoot one in a single batch.
MARKET_TARGET_INFLIGHT_QUOTA = 3
# A wakeup's notice rides out refusals the same way, and a market-wide move
# fires every price wakeup on the venue together, so it gets the same share.
WAKEUP_INFLIGHT_QUOTA = 3
# A suggestion waits on a model call, and nearly every finished turn makes one.
PROMPT_SUGGESTION_INFLIGHT_QUOTA = 3
# A push job waits on APNs once per device, and every finished turn makes one,
# so an APNs that hangs would otherwise fill every slot with them and stall
# steers and report-backs for everyone.
PUSH_INFLIGHT_QUOTA = 3
# A restart leaves a restart_resume job for every thread it interrupted,
# which would otherwise take every slot at once.
RESTART_RESUME_INFLIGHT_QUOTA = 3
_INFLIGHT_QUOTAS = {
    "task_report_back": TASK_RB_INFLIGHT_QUOTA,
    "restart_resume": RESTART_RESUME_INFLIGHT_QUOTA,
    "command_report_back": COMMAND_RB_INFLIGHT_QUOTA,
    "agent_message": AGENT_MESSAGE_INFLIGHT_QUOTA,
    "automation_stopped": AGENT_MESSAGE_INFLIGHT_QUOTA,
    "bot_mention": AGENT_MESSAGE_INFLIGHT_QUOTA,
    "bot_call": AGENT_MESSAGE_INFLIGHT_QUOTA,
    "market_target": MARKET_TARGET_INFLIGHT_QUOTA,
    "wakeup": WAKEUP_INFLIGHT_QUOTA,
    "wakeup_check": WAKEUP_INFLIGHT_QUOTA,
    "push": PUSH_INFLIGHT_QUOTA,
    "prompt_suggestion": PROMPT_SUGGESTION_INFLIGHT_QUOTA,
}
# A bot's call holds its job until its turn ends, up to 45 minutes, which
# keeps its conversation's calls in order. Once that turn runs the job only
# polls (``ports.outbox.only_waits_now``), so it counts against neither
# ``MAX_CONCURRENT_JOBS`` nor its type's quota, which bound what jobs do;
# counted there, three slow bots would hold up every other call the process
# has, whoever's it is. All a process's calls, waiting or not, have this
# ceiling of their own, which bounds a burst's polling and leases.
CALLS_INFLIGHT_MAX = 100
_CALL_HOOKS = frozenset({"bot_mention", "bot_call"})
# A wakeup's check waits on a model, a page or a script for up to minutes, so
# it takes no shared slot either and has a ceiling of its own.
CHECKS_INFLIGHT_MAX = 20
_CHECK_HOOKS = frozenset({"wakeup_check"})
# How long shutdown waits for the loop, and then for its in-flight jobs.
STOP_GRACE = 10.0
# Terminal-row retention: far beyond every read-back window (done-recents
# recovery, dead-revive ceiling ≈ a day, idempotency re-observation).
RETENTION_SECONDS = 7 * 24 * 3600.0
PURGE_INTERVAL = 3600.0
PURGE_BATCH = 5000
# How often the drainer closes alerts (a price target's or a wakeup's notice)
# no turn will take in, and how often it revives dead ones. Neither is urgent; a revive waits out a
# cool-down anyway (``outbox_alerts.revive_dead_alerts``), and reads terminal rows.
ALERT_CLOSE_INTERVAL = 60.0
ALERT_REVIVE_INTERVAL = 600.0
# How often the drainer gives up the notifications parked for a computer that
# has not connected for ``AWAY_GIVE_UP_DAYS``. Days late either way, so a
# minute is plenty.
LOST_COMPUTER_INTERVAL = 60.0
# How often the drainer makes due the notifications parked while their
# computer could not be reached, once it connects again: a wake or a
# report-back arrives within this of the machine coming back.
COMPUTER_RELEASE_INTERVAL = 15.0
# How often the drainer releases report-backs parked behind a question or
# approval unanswered past ``notification_parking.CARD_IDLE``: the report comes
# within this of the card's ten minutes.
IDLE_CARD_INTERVAL = 30.0
# A job of a type this build has no executor for was most likely written by a
# newer build draining the same table during a deploy. While a live drainer
# can execute the type (it records the types it can every
# ``EXECUTOR_PRESENCE_INTERVAL``, and is live for ``EXECUTOR_PRESENCE_LIVE``
# after), this build hands the job back uncounted, due again in
# ``UNKNOWN_TYPE_RETRY_SECONDS``; otherwise it nacks it toward dead. Having
# handed one back, it claims no job of that type for
# ``EXECUTOR_PRESENCE_INTERVAL``, so a backlog of them is the newer build's to
# take rather than this one's to hand back over and over.
EXECUTOR_PRESENCE_INTERVAL = 30.0
EXECUTOR_PRESENCE_LIVE = 90
UNKNOWN_TYPE_RETRY_SECONDS = 5
# How often the drainer closes report-backs parked for their thread past
# ``PARKED_REPORT_TTL_DAYS``, and what waits behind one as old. Days late
# either way.
STALE_REPORT_INTERVAL = 60.0
# How often the drainer settles the runs whose restart's resume went dead,
# which the thread's next turns wait behind.
DEAD_RESUME_INTERVAL = 15.0


# ---------------------------------------------------------------------------
# Executors — one per hook_type, taking the full job row (report_back needs
# its id for lease heartbeats + payload merges). Raising = nack (retry with
# backoff, dead at MAX_ATTEMPTS); returning = ack. Each validates its own
# applicability so a job enqueued for an ordinary run degrades to a no-op,
# never an error.
#
# Only the infra-owned burst_release lives here. Domain executors register
# from their owning modules at startup (``ports.outbox.register_hook_executor``,
# called by each module's register_outbox_executors() before the drainer
# starts), so the outbox never imports handlers.
# ---------------------------------------------------------------------------


async def _exec_burst_release(job: Dict[str, Any]) -> None:
    from src.server.dependencies.usage_limits import release_burst_slot

    payload = job.get("payload") or {}
    user_id = payload.get("user_id")
    if user_id:
        await release_burst_slot(user_id, payload.get("slot_id"), strict=True)


_EXECUTORS["burst_release"] = _exec_burst_release


# Dead-letter compensation (a dead report_back's watch_clear) is inserted
# ATOMICALLY with the dead transition inside nack_outbox_job /
# park_exhausted_jobs — a separate post-commit insert could be lost to a
# crash and the dead row is never swept again.


# ---------------------------------------------------------------------------
# Drainer
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Sweep:
    """One of the drainer's sweeps: ``run`` moves rows in one guarded
    statement every worker may run, and each row it returns goes to
    ``on_row``; at most once per ``interval`` seconds, or every pass at 0."""

    name: str
    interval: float
    run: Callable[[], Awaitable[Iterable[Dict[str, Any]]]]
    on_row: Callable[[Dict[str, Any]], Awaitable[None]]


async def _record_executor_presence() -> Iterable[Dict[str, Any]]:
    await outbox_db.record_executor_presence(list(_EXECUTORS))
    return ()


async def _log_revived_cleanup(row: Dict[str, Any]) -> None:
    logger.warning(
        f"[HookOutbox] revived dead cleanup job={row.get('hook_outbox_id')} "
        f"key={row.get('ordering_key')}"
    )


async def _log_revived_alert(row: Dict[str, Any]) -> None:
    logger.warning(
        f"[HookOutbox] revived dead alert job={row.get('hook_outbox_id')} "
        f"key={row.get('ordering_key')} for another wake"
    )


async def _log_closed_alert(row: Dict[str, Any]) -> None:
    logger.info(
        f"[HookOutbox] closed notice job={row.get('hook_outbox_id')} "
        f"key={row.get('ordering_key')}: no turn will take it in"
    )


async def _log_released_for_computer(row: Dict[str, Any]) -> None:
    logger.info(
        f"[HookOutbox] released job={row.get('hook_outbox_id')} "
        f"type={row.get('hook_type')}: its turn can run now"
    )


async def _log_released_behind_idle_card(row: Dict[str, Any]) -> None:
    logger.info(
        f"[HookOutbox] released job={row.get('hook_outbox_id')} "
        f"type={row.get('hook_type')}: the card it waits behind is unanswered"
    )


async def _settle_dead_resume(row: Dict[str, Any]) -> None:
    from src.server.services.report_back.restart import settle_unowed

    try:
        await settle_unowed(row)
    except Exception:
        logger.warning(
            f"[HookOutbox] could not settle dead resume job={row.get('hook_outbox_id')}",
            exc_info=True,
        )
        return
    logger.warning(
        f"[HookOutbox] settled the run of dead resume job={row.get('hook_outbox_id')}"
    )


async def _no_row(row: Dict[str, Any]) -> None:
    pass


async def _purge_terminal_jobs() -> list:
    """Purge terminal rows past retention, a batch at a time; logs what it
    purged and moves no row for ``on_row``."""
    purged = 0
    for _ in range(10):
        n = await outbox_db.purge_terminal_jobs(
            retention_seconds=RETENTION_SECONDS, batch_size=PURGE_BATCH
        )
        purged += n
        if n < PURGE_BATCH:
            break
    if purged:
        logger.info(f"[HookOutbox] purged {purged} terminal jobs past retention")
    return []


async def _purge_relayed_sources() -> list:
    """Drop the relay's held sources past retention (``relayed_sources``),
    which nothing collects once their command's report is long gone. Here
    rather than as each reply is held, which would run it per paid call."""
    from src.server.database.relayed_sources import purge_expired

    if purged := await purge_expired(batch_size=PURGE_BATCH):
        logger.info(f"[HookOutbox] purged {purged} relayed sources past retention")
    return []


class HookOutboxDrainer:
    """Per-process drainer: claim → execute concurrently → ack/nack, forever.

    Effects run OUTSIDE the claim row lock (the claim transaction commits
    the lease first), so a crash mid-effect leaves a claimed row whose
    lease expiry re-offers it — the reclaim path doubles as startup
    recovery, hence executors must be idempotent. Claimed jobs execute as
    concurrent tasks (bounded by ``MAX_CONCURRENT_JOBS``, and a call waiting
    on its turn by ``CALLS_INFLIGHT_MAX`` instead) so a long-held
    job — a report_back awaiting its summary run's terminal — never stalls
    unrelated chains; same-key ordering is enforced by the claim query,
    not by execution order here.
    """

    _instance: Optional["HookOutboxDrainer"] = None

    @classmethod
    def get_instance(cls) -> "HookOutboxDrainer":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def __init__(self) -> None:
        self._task: Optional[asyncio.Task] = None
        self._nudge = asyncio.Event()
        bind_drainer_wake(self._nudge.set)
        self._stopping = asyncio.Event()
        # task -> hook_type, so per-type quotas can count in-flight work.
        self._inflight: Dict[asyncio.Task, str] = {}
        # Those of them that only wait for their turn to end.
        self._waiting: set[asyncio.Task] = set()
        # Types this drainer handed a job of back, and until when it claims
        # none of them (``_unknown_type``).
        self._set_aside: Dict[str, float] = {}
        # When each sweep is next due, by name (``_run_due_sweeps``).
        self._due: Dict[str, float] = {}
        self._sweeps = (
            # First, so a newer build's first pass records the types it can
            # execute before it claims, and an older build hands their jobs back.
            _Sweep(
                "executor presence", EXECUTOR_PRESENCE_INTERVAL,
                _record_executor_presence, _no_row,
            ),
            # Dead-park expired claims that already burned max_attempts
            # leases (crashed owners never nack); their chains unwedge here.
            # The watch_clear compensation rides the same statement.
            _Sweep(
                "park", 0.0,
                lambda: outbox_db.park_exhausted_jobs(max_attempts=MAX_ATTEMPTS),
                self._parked_exhausted,
            ),
            # Dead terminal-cleanup jobs get a durable successor: a dead
            # report_back is compensated with a watch_clear, but a dead
            # watch_clear otherwise had none, and its pair state (memberships,
            # cap slot, error wake) would sit until the 24h origin TTL.
            _Sweep(
                "revive", 0.0,
                lambda: outbox_db.revive_dead_cleanup_jobs(),
                _log_revived_cleanup,
            ),
            # An alert out of attempts waits for its thread's next turn
            # instead of going dead. One an older build dead-lettered is made
            # due again, at most twice, while its notice is owed, as is a
            # command's report, a type an older build cannot run; one no turn
            # will take in (not owed, or its thread archived or its workspace
            # deleted) is closed rather than left pending for good.
            _Sweep(
                "alert revive", ALERT_REVIVE_INTERVAL,
                lambda: outbox_alerts_db.revive_dead_alerts(),
                _log_revived_alert,
            ),
            _Sweep(
                "alert close", ALERT_CLOSE_INTERVAL,
                lambda: outbox_alerts_db.close_unowed_waiting_alerts(),
                _log_closed_alert,
            ),
            _Sweep(
                "lost computer", LOST_COMPUTER_INTERVAL,
                lambda: parking_db.close_for_lost_computers(),
                self._gave_up_for_lost_computer,
            ),
            # A notification parked while its computer was away is due again
            # once the computer connects: the gateway writes that to the
            # tunnel's row, which this reads, so it holds across workers. The
            # claim after the sweeps takes what it releases on the same pass.
            _Sweep(
                "computer release", COMPUTER_RELEASE_INTERVAL,
                lambda: parking_db.release_for_reachable_computers(),
                _log_released_for_computer,
            ),
            # A report parked behind a question or approval the user has left
            # unanswered past ``CARD_IDLE`` is due again: its turn sets the
            # card aside and runs (``agent_change.set_aside_card``).
            _Sweep(
                "idle card", IDLE_CARD_INTERVAL,
                lambda: parking_db.release_reports_behind_idle_cards(),
                _log_released_behind_idle_card,
            ),
            # A report parked for a turn that never ends (a credit pause nobody
            # tops up, a thread nobody opens again) is closed after a week,
            # so it stops heading its thread's chain.
            _Sweep(
                "stale report", STALE_REPORT_INTERVAL,
                lambda: parking_db.close_stale_parked_reports(),
                self._closed_stale_report,
            ),
            # A restart's resume out of attempts, or whose process kept dying,
            # settles its run as a declined one does. Found by the run still
            # held for it, so one that fails here is tried on the next pass.
            _Sweep(
                "dead resume", DEAD_RESUME_INTERVAL,
                lambda: restart_db.unsettled_dead_resumes(),
                _settle_dead_resume,
            ),
            # Retention: purge terminal rows past every read-back window so
            # the table (and the sweeps above) stays flat on a long-lived
            # deployment.
            _Sweep("retention purge", PURGE_INTERVAL, _purge_terminal_jobs, _no_row),
            _Sweep(
                "relayed sources purge", PURGE_INTERVAL, _purge_relayed_sources, _no_row
            ),
        )

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopping.clear()
            self._task = asyncio.create_task(self._loop(), name="hook-outbox-drainer")

    async def stop(self) -> None:
        """Wind the loop down by flag, escalating to cancellation only on grace.

        Cancellation alone is not a reliable stop signal here. One await that
        absorbs a ``CancelledError`` and returns normally — psycopg's pool wait
        does exactly that on the claim query — leaves the task permanently
        ``cancelling()``, and ``asyncio.wait_for`` then reads every *later*
        cancel as its own timeout expiring and converts it to ``TimeoutError``.
        The loop becomes uncancellable, and an unbounded ``await self._task``
        hangs shutdown until the deploy's grace period SIGKILLs the worker
        mid-run. The flag can't be swallowed, and the waits below are bounded
        so no single wedged await can hold the process.
        """
        self._stopping.set()
        self._nudge.set()  # wake the poll immediately rather than after 5s
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=STOP_GRACE)
            except (TimeoutError, asyncio.TimeoutError):
                # wait_for already cancelled it on the way out.
                logger.warning("[HookOutbox] drainer exceeded stop grace")
            except asyncio.CancelledError:
                pass
            except Exception:
                logger.warning(
                    "[HookOutbox] drainer raised during stop", exc_info=True
                )
            self._task = None
        # Cancel-safety: an interrupted effect's claimed row is re-offered at
        # lease expiry and every executor is idempotent/resumable.
        inflight = [t for t in self._inflight if not t.done()]
        for task in inflight:
            task.cancel()
        if inflight:
            try:
                await asyncio.wait(inflight, timeout=STOP_GRACE)
            except Exception:
                pass
        self._inflight.clear()
        self._waiting.clear()

    async def _loop(self) -> None:
        while not self._stopping.is_set():
            await self._run_due_sweeps()

            # Claim only what free slots can run: an over-claimed job would sit
            # here burning its lease while it waits for a task slot.
            running = [t for task, t in self._inflight.items() if task not in self._waiting]
            free = MAX_CONCURRENT_JOBS - len(running)
            jobs = []
            if free > 0:
                room = {
                    hook_type: quota - running.count(hook_type)
                    for hook_type, quota in _INFLIGHT_QUOTAS.items()
                }
                for types, ceiling in ((_CALL_HOOKS, CALLS_INFLIGHT_MAX), (_CHECK_HOOKS, CHECKS_INFLIGHT_MAX)):
                    left = ceiling - sum(t in types for t in self._inflight.values())
                    for hook_type in types:
                        room[hook_type] = min(room[hook_type], left)
                now = time.monotonic()
                self._set_aside = {
                    t: until for t, until in self._set_aside.items() if until > now
                }
                excluded = [
                    *(t for t, left in room.items() if left <= 0),
                    *self._set_aside,
                ] or None
                batch = min(
                    CLAIM_BATCH, free, *(left for left in room.values() if left > 0)
                )
                try:
                    jobs = await outbox_db.claim_outbox_jobs(
                        limit=batch,
                        lease_seconds=LEASE_SECONDS,
                        max_attempts=MAX_ATTEMPTS,
                        excluded_hook_types=excluded,
                    )
                except Exception:
                    logger.error("[HookOutbox] claim query failed", exc_info=True)

                for job in jobs:
                    task = asyncio.create_task(
                        self._execute(job),
                        name=f"hook-outbox-{job.get('hook_type')}-{job.get('hook_outbox_id')}",
                    )
                    self._inflight[task] = job.get("hook_type") or ""
                    task.add_done_callback(self._ended)

                if len(jobs) >= batch:
                    continue  # claimed to capacity; more are likely due right now

            await self._wait_for_nudge()

    def _ended(self, task: asyncio.Task) -> None:
        self._inflight.pop(task, None)
        self._waiting.discard(task)

    def _only_waits(self) -> None:
        """``only_waits_now`` of the job running in the current task: its slot
        is another job's, claimed now rather than at the next poll."""
        task = asyncio.current_task()
        if task in self._inflight:
            self._waiting.add(task)
            self._nudge.set()

    async def _run_due_sweeps(self) -> None:
        """Run each sweep that is due, in order. One that fails is logged and
        waits out its interval like one that ran, and never stops the rest."""
        for sweep in self._sweeps:
            now = time.monotonic()
            if now < self._due.get(sweep.name, 0.0):
                continue
            self._due[sweep.name] = now + sweep.interval
            try:
                for row in await sweep.run():
                    await sweep.on_row(row)
            except Exception:
                logger.error(f"[HookOutbox] {sweep.name} sweep failed", exc_info=True)

    async def _parked_exhausted(self, parked: Dict[str, Any]) -> None:
        if parked.get("status") != "dead":
            await self._exhausted(parked)
            return
        logger.error(
            f"[HookOutbox] parked exhausted job={parked.get('hook_outbox_id')} "
            f"type={parked.get('hook_type')} as dead"
        )
        await self._close_followup(parked)

    async def _gave_up_for_lost_computer(self, gave_up: Dict[str, Any]) -> None:
        logger.info(
            f"[HookOutbox] gave up job={gave_up.get('hook_outbox_id')} "
            f"type={gave_up.get('hook_type')}: its computer has not connected "
            f"for {AWAY_GIVE_UP_DAYS} days"
        )
        # Settled as a steer out of attempts is, or closed as a dead
        # report-back is: the same followups.
        if gave_up.get("hook_type") == "steer":
            await self._exhaust_followup(gave_up)
        elif gave_up.get("status") == "done":
            await self._close_followup(gave_up)

    async def _closed_stale_report(self, closed: Dict[str, Any]) -> None:
        logger.info(
            f"[HookOutbox] closed job={closed.get('hook_outbox_id')} "
            f"type={closed.get('hook_type')}: undelivered for over "
            f"{parking_db.PARKED_REPORT_TTL_DAYS} days behind a turn that never ended"
        )
        await self._close_followup(closed)

    async def _wait_for_nudge(self) -> None:
        try:
            await asyncio.wait_for(self._nudge.wait(), timeout=POLL_INTERVAL)
        except asyncio.TimeoutError:
            pass
        self._nudge.clear()

    async def _execute(self, job: Dict[str, Any]) -> None:
        job_id = str(job["hook_outbox_id"])
        hook_type = job["hook_type"]
        attempts = job["attempts"]  # fence token for this lease generation
        executor = _EXECUTORS.get(hook_type)
        if executor is None:
            await self._unknown_type(job)
            return
        # In the job's own task, so it ends with it.
        ONLY_WAITS.set(self._only_waits)
        try:
            await executor(job)
        except asyncio.CancelledError:
            raise  # shutdown: lease expiry re-offers the claimed row
        except Exception:
            logger.warning(
                f"[HookOutbox] {hook_type} failed for job={job_id} "
                f"run={job.get('run_id')} (attempt {attempts})",
                exc_info=True,
            )
            await self._nack(job)
            return
        try:
            await outbox_db.ack_outbox_job(job_id, attempts=attempts)
        except Exception:
            # The effect ran; a lost ack re-runs it after lease expiry —
            # acceptable because every executor is idempotent. No wake either:
            # the row is still open, so the thread legitimately reads pending.
            logger.warning(f"[HookOutbox] ack failed for {job_id}", exc_info=True)
            return
        await self._close_followup(job)

    async def _unknown_type(self, job: Dict[str, Any]) -> None:
        """A job of a type this build has no executor for: handed back for a
        live drainer that has one (``outbox.hand_back_unknown_type``), else
        nacked toward dead. A hand-back that fails is nacked too: the claim
        would count anyway once its lease expired."""
        job_id = str(job["hook_outbox_id"])
        label = f"[HookOutbox] unknown hook_type={job['hook_type']} job={job_id}"
        try:
            handed_back = await outbox_db.hand_back_unknown_type(
                job_id,
                attempts=job["attempts"],
                retry_seconds=UNKNOWN_TYPE_RETRY_SECONDS,
                live_seconds=EXECUTOR_PRESENCE_LIVE,
            )
        except Exception:
            logger.error(f"{label}: hand-back failed; nacking", exc_info=True)
        else:
            if handed_back:
                logger.info(f"{label}: handed back for a build that runs it")
                self._set_aside[job["hook_type"]] = (
                    time.monotonic() + EXECUTOR_PRESENCE_INTERVAL
                )
                return
            logger.error(
                f"{label}: no live build runs it (or the lease was lost); "
                f"nacking toward dead"
            )
        await self._nack(job)

    async def _nack(self, job: Dict[str, Any]) -> None:
        """Count a failed claim toward the ceiling, and follow up on the row
        the nack settled or killed."""
        job_id = str(job["hook_outbox_id"])
        attempts = job["attempts"]
        try:
            new_status = await outbox_db.nack_outbox_job(
                job_id, attempts=attempts, max_attempts=MAX_ATTEMPTS
            )
        except Exception:
            logger.error(f"[HookOutbox] nack failed for {job_id}", exc_info=True)
            return
        if new_status == "exhausted":
            await self._exhausted(job)
        elif new_status == "dead":
            # A dead report_back's watch_clear compensation was
            # inserted atomically by the nack statement itself.
            spent = attempts - int((job.get("payload") or {}).get("waited") or 0)
            logger.error(
                f"[HookOutbox] job={job_id} type={job['hook_type']} dead "
                f"after {spent} attempts"
            )
            await self._close_followup(job)

    async def _exhausted(self, job: Dict[str, Any]) -> None:
        """A row out of attempts that its type settled rather than letting it
        go dead: worth a warning, not a dead letter, and no close followup."""
        logger.warning(
            f"[HookOutbox] job={job.get('hook_outbox_id')} "
            f"type={job.get('hook_type')} out of attempts after "
            f"{job.get('attempts')}; settled by its type"
        )
        await self._exhaust_followup(job)

    async def _exhaust_followup(self, job: Dict[str, Any]) -> None:
        followup = _EXHAUST_FOLLOWUPS.get(job.get("hook_type") or "")
        if followup is None:
            return
        try:
            await followup(job)
        except Exception:
            logger.debug(
                f"[HookOutbox] exhaust followup failed for "
                f"{job.get('hook_outbox_id')} type={job.get('hook_type')}",
                exc_info=True,
            )

    async def _close_followup(self, job: Dict[str, Any]) -> None:
        followup = _CLOSE_FOLLOWUPS.get(job.get("hook_type") or "")
        if followup is None:
            return
        # Best-effort: the row is already closed; a dropped followup degrades
        # to the type's own backstop (e.g. a watch recycle).
        try:
            await followup(job)
        except Exception:
            logger.debug(
                f"[HookOutbox] close followup failed for "
                f"{job.get('hook_outbox_id')} type={job.get('hook_type')}",
                exc_info=True,
            )
