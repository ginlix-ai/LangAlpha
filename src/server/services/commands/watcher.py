"""The watcher: follows every handed-off command to its end, in every worker.

Each pass, one every ``CHECK_INTERVAL_S`` and one at once in the worker that
hands a command off, claims the running commands that are due (``claim_due``
leases a row by moving its next check ahead, SKIP LOCKED, so workers never
read one twice in a round), reads each computer's jobs in one exec, and
judges and settles each row by ``settle.decide`` and ``settle.settle``. The
commands a read finds still running are then held: in the worker that read
them, one exec per computer waits on the machine until any of them ends
(``HOLD_S`` at a time, renewed; ``MAX_HOLDS`` computers a worker), so an end
reports within a second or so instead of at the next pass:

- A job that ended is ``completed`` or ``failed`` (``exit``), with its log's
  tail and its MCP trace, and reports now.
- A job that is gone from a running computer is ``failed`` (``lost``) and
  reports now, once the computer, read again after its jobs, still runs the
  same sandbox. One whose computer stopped under it is ``lost`` too, or
  ``after_turn_limit`` past the hour, and reports at the thread's next turn:
  a turn of its own would start the computer again for nothing to run. A
  computer creating, starting or stopping is looked at again next pass,
  until it has been so for ``_STUCK_BETWEEN`` with no stopper at work, when
  it counts as gone.
- A stop under way is left to its stopper for ``STOP_GRACE_S`` and then
  finished here, with the stops the hour makes, in one exec a computer
  (``control.stop_marked``).
- A computer on a machine of the user's own is read from the machine, stopped
  or not, since a stop the machine did not answer (asleep, offline) ended
  nothing there: a job still running is watched, one that ended reports at
  the thread's next turn, and only a machine that says the computer stopped,
  or rebooted, ends them as lost. While its tunnel is down nothing is dialed
  or settled: its commands are looked at again every ``AWAY_RECHECK_S``.

While a command is covered (``settle``'s module says what covers it), its
computer is kept up past the idle sweep. Once not, on a computer the sweep
would stop, it is stopped here and fails ``after_turn_limit``. An always-on
computer has no hour, nor a machine of the user's own, which the sweep never
stops.

Nothing is kept between passes but the holds, which are execution context
only: a hold owns its rows by their lease, renewed before each wait and
fenced on the value it last wrote (at first, the claim's), so a stop that
moves a row takes it back, and a worker that dies or drains only delays a
command's end until that lease (``HOLD_LEASE_S``, or ``YOUNG_LEASE_S`` for one
just handed off) or a claim's
(``CLAIM_LEASE_S``) runs out and another worker's next pass claims the
row. A hold reads the machine and settles nothing itself: any end, every
``REVIEW_S``, the computer's next keep-awake stamp, and a change to what
covers its threads hand its rows to the same check a pass runs.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Set

from src.server.services.commands.computer_jobs import jobs

from src.server.database.runs import command_runs as cr_db
from src.server.database.ssh_tunnels import AWAY_GIVE_UP_DAYS
from src.server.services.commands.control import (
    ComputerAway,
    computer_jobs_runtime,
    computer_reach,
    still_up,
    stop_marked,
)
from src.server.services.commands.mirror import take_owed
from src.server.services.own_machine_status import stopped_away
from src.server.services.commands.settle import (
    AFTER_TURN_LIMIT,
    GONE,
    STOP_AFTER_TURN,
    WATCH,
    Coverage,
    decide,
    hour_ends_at,
    is_covered,
    settle,
)
from src.utils.concurrency import cancel_and_join

if TYPE_CHECKING:
    from src.server.services.workspace_manager import IdleWindow

logger = logging.getLogger(__name__)

_LOG = "[CommandWatcher]"

#: How often a pass claims the commands that are due: any no hold has. A
#: hand-off brings one at once in its own worker (``nudge``).
CHECK_INTERVAL_S = 15.0
#: How long one held exec waits on the machine: a chunk, since a proxy in
#: front of a provider's exec cuts a request silent for about a minute.
HOLD_S = float(jobs.WAIT_CHUNK_S)
#: The lease a hold keeps on its rows, renewed before each wait: past the
#: wait and its exec's margin, so a held row is never claimed while held,
#: and a hold that died hands its rows to a pass soon after.
HOLD_LEASE_S = HOLD_S + jobs.EXEC_MARGIN_S + 15.0
#: The wait and the lease while a held command is younger than a pass's
#: interval. Without the hand-off's own pass no worker would hold it yet, so a
#: worker that dies then must not keep it from the others for a whole lease.
#: The lease leaves the read less time: one that overruns it hands its rows to
#: the passes, as any failed hold does.
YOUNG_HOLD_S = 5.0
YOUNG_LEASE_S = 20.0
#: What a hand-off's own pass gives its computers, claiming under
#: ``YOUNG_LEASE_S`` for the same reason. It claims only commands younger than
#: a pass's interval, so one on a computer slower than this is out of its reach
#: by the time that lease ends, and goes to an interval's pass, which gives it
#: ``_CLAIM_BUDGET_S``: more hand-offs never keep it from that.
_YOUNG_BUDGET_S = 10.0
#: The longest a hold goes without handing its rows to a full check, which
#: judges the after-turn hour and keeps the computer awake for them; sooner
#: when a row's hour runs out first. Spread by up to ``_REVIEW_JITTER_S``, so
#: the holds one pass started do not all check together.
REVIEW_S = 300.0
_REVIEW_JITTER_S = 30.0
#: The most computers one worker holds: each is an exec open on a machine.
#: Past it, a computer's commands are read each pass, by whichever worker
#: claims them, and so held where there is room.
MAX_HOLDS = 32
#: How long a hold has to hand its rows back, even at shutdown: past it, the
#: lease it holds them under runs out on its own.
_RELEASE_S = 5.0
#: How often the commands of a machine whose tunnel is down are looked at
#: again: one read of the tunnel's record, so a machine back from sleep has
#: them judged within a minute without anything dialing it meanwhile.
AWAY_RECHECK_S = 60.0
#: How often the commands of a machine dialed directly that did not answer
#: are looked at again: each look is a dial, so it is spaced further apart.
DIAL_RECHECK_S = 300.0
#: How long a machine may stay away before its commands settle as lost, so
#: one that never comes back stops being looked at.
AWAY_LIMIT = timedelta(days=AWAY_GIVE_UP_DAYS)
#: As ``AWAY_LIMIT``, for a stopped computer on a machine dialed directly that
#: did not stop for going away (``stopped_away``): a repair, or a stop from
#: before its status was its connection's, and only a stop the machine missed
#: could have left a job there, which a day of unanswered dials gives up on.
STOPPED_DIAL_LIMIT = timedelta(days=1)
# How long a claim's computers have, counted from the claim: a computer still
# waiting for a slot or still answering when it runs out is left to its
# lease, so a dark machine holds up nobody else's commands, and a claim with
# more slow computers than slots still ends inside its lease.
_CLAIM_BUDGET_S = 60.0
# A claim holds its rows for this long, longer than the claim's budget, so a
# computer slow to answer is dialed by one worker, not by every worker each
# round. A pass that finishes sets each row's next check itself.
CLAIM_LEASE_S = _CLAIM_BUDGET_S + 30.0
# A computer creating, starting or stopping for this long is stuck, not slow,
# and its commands settle as on one that is gone. Well past a stop that backs
# up every folder first; a stopper still at work holds its heartbeat and is
# waited on however long it takes.
_STUCK_BETWEEN = timedelta(minutes=30)
# Spread so the workers' passes do not land on the database together.
_JITTER_S = 2.0
_BATCH = 200
# A pass claims pages until none is due, up to this many: a backlog drains in
# one pass, and a pass still ends.
_MAX_PAGES = 5
_COMPUTER_CONCURRENCY = 8
_STOP_GRACE = 30.0

#: A computer due to idle-stop within this is kept up now. Longer than an
#: unattended computer's whole stay, so a command an automation left running
#: is stamped at its first review, before the sweep can look.
KEEP_AWAKE_LEAD = timedelta(minutes=10)
#: A computer is not stamped within this of its last activity, read off its
#: own row by any worker, so a stamp is retried, not repeated each pass.
KEEP_AWAKE_MIN_GAP = timedelta(minutes=2)


async def _stuck_between(computer: Mapping[str, Any], now: datetime) -> bool:
    """Whether a computer creating, starting or stopping has stopped moving."""
    since = computer.get("updated_at")
    if not isinstance(since, datetime) or now - since < _STUCK_BETWEEN:
        return False
    if computer.get("status") != "stopping":
        return True
    from src.server.services.path_lock_coordination import (
        computer_stop_heartbeat_present,
    )

    # None (Redis did not answer) counts as no stopper: the row is old enough.
    return await computer_stop_heartbeat_present(str(computer["computer_id"])) is not True


@dataclass(frozen=True)
class _StillAway:
    """A look's result when the computer's machine did not answer and has not
    been away for long enough to give its commands up: they are looked at
    again in ``recheck_s``, quietly, since that is how a machine of the
    user's own spends much of its time."""

    recheck_s: float


def _machine_away(e: BaseException) -> bool:
    """A failure that is the machine's silence: its tunnel down
    (``ComputerAway``), or a direct dial it did not answer. The tunnel
    gateway down is ours and fails the look as any other error does."""
    from harness.core.sandbox.unreachable import unreachable_code

    return isinstance(e, ComputerAway) or unreachable_code(e) is not None


def _away_too_long(
    rows: Sequence[Mapping[str, Any]],
    computer: Mapping[str, Any],
    now: datetime,
    *,
    dialed: bool,
) -> bool:
    """Whether the machine has been away past its limit, by the earliest
    ``away_since`` among the rows (none yet: away since this look)."""
    since = [r["away_since"] for r in rows if r.get("away_since") is not None]
    if not since:
        return False
    stopped = computer.get("status") == "stopped" and not stopped_away(computer)
    limit = STOPPED_DIAL_LIMIT if dialed and stopped else AWAY_LIMIT
    return now - min(since) >= limit


async def _covered_now(row: Mapping[str, Any]) -> bool:
    """Whether a turn, task or wakeup covers the command again since the pass
    read its thread, before this computer's reads: the hour's stop is the one
    end nobody asked for, so it is judged on a fresh read."""
    thread = str(row["conversation_thread_id"])
    found = await cr_db.thread_coverage({thread})
    return is_covered(row, Coverage.of(found.get(thread)), datetime.now(UTC))


def keep_awake_due(
    window: Optional[IdleWindow], need_until: Optional[datetime], now: datetime
) -> bool:
    """Whether to count the covered commands as activity on their computer.

    ``window`` is when the idle sweep would stop it and its idle timeout
    (None: never), so also when it was last active. ``need_until`` is when
    the last of its covered commands' hours runs out, None while one has no
    end. A stamp moves the stop to ``now`` plus the timeout, so it is made
    once that reaches ``need_until`` and never later than
    ``KEEP_AWAKE_LEAD`` before the stop: the computer then stops when the
    hour does, not a whole idle timeout after it."""
    if window is None:
        return False
    stop_at, idle_timeout_s = window
    if need_until is not None and stop_at >= need_until:
        return False
    if now - (stop_at - timedelta(seconds=idle_timeout_s)) < KEEP_AWAKE_MIN_GAP:
        return False
    if stop_at - now <= KEEP_AWAKE_LEAD:
        return True
    return need_until is not None and now + timedelta(seconds=idle_timeout_s) >= need_until


def keep_awake_next(
    window: Optional[IdleWindow], need_until: Optional[datetime]
) -> Optional[datetime]:
    """When ``keep_awake_due`` next holds, with nothing else changed (None:
    never): a hold's commands go to a full check by then, which stamps."""
    if window is None:
        return None
    stop_at, idle_timeout_s = window
    if need_until is not None and stop_at >= need_until:
        return None
    due = stop_at - KEEP_AWAKE_LEAD
    if need_until is not None:
        due = min(due, need_until - timedelta(seconds=idle_timeout_s))
    return max(due, stop_at - timedelta(seconds=idle_timeout_s) + KEEP_AWAKE_MIN_GAP)


def _stamp_by(window: Optional[IdleWindow], need_until: Optional[datetime]) -> Optional[datetime]:
    """When a held computer's commands must reach a full check for its
    keep-awake stamp (None: the sweep never stops it). With no stamp due,
    since the hour ends before the idle stop, the stamp's lead before that
    stop: from there it is checked every interval as a pass did, so a turn
    that extends the hour there still stamps it before the stop."""
    stamp = keep_awake_next(window, need_until)
    if stamp is None and window is not None:
        stamp = window.stop_at - KEEP_AWAKE_LEAD
    return stamp


def _hour_ends(rows: Iterable[Mapping[str, Any]], coverage: Mapping[str, Coverage]):
    return [hour_ends_at(r, coverage[str(r["conversation_thread_id"])]) for r in rows]


def _need_until(rows: Iterable[Mapping[str, Any]], coverage: Mapping[str, Coverage]):
    ends = _hour_ends(rows, coverage)
    if any(e is None for e in ends):
        return None
    return max(ends)


def _leases(rows: Iterable[Mapping[str, Any]]) -> List[tuple]:
    return [(str(r["command_id"]), r["next_check_at"]) for r in rows]


class _Running(NamedTuple):
    """What a computer's read leaves to hold: its rows the read found running,
    under the claim's lease, when the first of their after-turn hours runs
    out (None: none does), and what covered their threads at that read."""

    rows: List[Dict[str, Any]]
    review_by: Optional[datetime]
    coverage: Dict[str, Coverage]


_NEVER = datetime.max.replace(tzinfo=UTC)


class _Gone(RuntimeError):
    """A held computer's provider says its sandbox is gone: a stop, not a
    failure, which the next pass settles."""


@dataclass
class _Hold:
    """This worker's wait on one computer's running commands. Execution
    context only: the rows' leases say who holds them."""

    computer_id: str
    rows: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    #: When its rows go to a full check.
    review_at: datetime = _NEVER
    #: What covered its rows' threads when they were read; a change goes to a
    #: full check, which a pass made every interval.
    coverage: Dict[str, Coverage] = field(default_factory=dict)
    #: Set when rows join, so the wait under way is cut and re-armed with them.
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task = field(init=False)


class CommandWatcher:
    _instance: Optional["CommandWatcher"] = None

    def __init__(self, *, interval: float = CHECK_INTERVAL_S) -> None:
        self._interval = interval
        self._task: Optional[asyncio.Task] = None
        self._stopping = asyncio.Event()
        # Set to cut the wait before the next pass: a hand-off, or the stop.
        self._due = asyncio.Event()
        self._holds: Dict[str, _Hold] = {}
        # Every hold task until it ends, a replaced one handing its rows back
        # included, so a stop waits for it.
        self._hold_tasks: Set[asyncio.Task] = set()

    @classmethod
    def get_instance(cls) -> "CommandWatcher":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    @classmethod
    def reset_instance(cls) -> None:
        cls._instance = None

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stopping = asyncio.Event()
        self._due = asyncio.Event()
        self._holds = {}
        self._hold_tasks = set()
        self._task = asyncio.create_task(self._loop(), name="command-watcher")
        logger.info(f"{_LOG} started (interval={self._interval:.0f}s)")

    def nudge(self) -> None:
        """Make the next pass now, for a command just handed off here: its end
        is noticed at once only while a hold waits on its computer. One call
        or many during a pass bring one more pass after it, and a nudge lost
        with its worker leaves the row, already due, to any worker's pass."""
        self._due.set()

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is None:
            return
        self._stopping.set()
        self._due.set()
        # One grace for the pass and the holds: the holds cut their waits on
        # the stop and hand their rows back due now, so the workers still
        # running take them at their next pass.
        _, late = await asyncio.wait([task, *self._hold_tasks], timeout=_STOP_GRACE)
        # Together: a cancelled hold still hands its rows back, within
        # ``_RELEASE_S``.
        await asyncio.gather(*(cancel_and_join(t) for t in late))
        if task.done() and not task.cancelled() and task.exception() is not None:
            logger.warning(
                f"{_LOG} loop ended with an error at shutdown", exc_info=task.exception()
            )

    async def _loop(self) -> None:
        now = asyncio.get_running_loop().time
        # Kept through the hand-offs' passes, or a run of them would put off
        # the interval's own, which other commands wait for.
        interval_at = now() + self._interval + random.uniform(0, _JITTER_S)
        while not self._stopping.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._due.wait(), timeout=max(0.0, interval_at - now()))
            if self._stopping.is_set():
                return
            handed_off = now() < interval_at
            # Before the pass, so a hand-off its claim misses brings another.
            self._due.clear()
            try:
                await self.sweep_once(handed_off=handed_off)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.error(f"{_LOG} pass failed", exc_info=True)
            if not handed_off:
                interval_at = now() + self._interval + random.uniform(0, _JITTER_S)

    # ---------------------------------------------------------------- pass

    async def sweep_once(self, *, handed_off: bool = False) -> int:
        """One bounded pass, an interval's or a hand-off's own; how many
        commands it ended."""
        from src.server.services.workspace_manager import WorkspaceManager

        if WorkspaceManager.current() is None:
            return 0
        # Mirrors owed by ends another worker recorded, of computers this one holds.
        await take_owed()
        lease_s, budget_s, within_s = (
            (YOUNG_LEASE_S, _YOUNG_BUDGET_S, CHECK_INTERVAL_S)
            if handed_off
            else (CLAIM_LEASE_S, _CLAIM_BUDGET_S, None)
        )
        ended = 0
        for _ in range(_MAX_PAGES):
            if self._stopping.is_set():
                break
            # From before the claim: its lease runs before its answer is here.
            deadline = asyncio.get_running_loop().time() + budget_s
            rows = await cr_db.claim_due(
                limit=_BATCH, interval_s=lease_s, handed_off_within_s=within_s
            )
            if rows:
                ended += await self.check(rows, deadline)
            if len(rows) < _BATCH:
                break
        return ended

    async def check(
        self, rows: Sequence[Dict[str, Any]], deadline: Optional[float] = None
    ) -> int:
        """Settle claimed rows, reading each computer once and none past
        ``deadline`` (loop time); how many ended."""
        if deadline is None:
            deadline = asyncio.get_running_loop().time() + _CLAIM_BUDGET_S
        threads = {str(r["conversation_thread_id"]) for r in rows}
        found = await cr_db.thread_coverage(threads)
        coverage = {t: Coverage.of(found.get(t)) for t in threads}
        now = datetime.now(UTC)
        by_computer: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for row in rows:
            by_computer[str(row["computer_id"])].append(row)
        gate = asyncio.Semaphore(_COMPUTER_CONCURRENCY)

        checked: List[Dict[str, Any]] = []
        away: Dict[float, List[Dict[str, Any]]] = defaultdict(list)
        holdable: Dict[str, _Running] = {}

        async def one(computer_id: str, group: List[Dict[str, Any]]) -> int:
            try:
                # The wait for a slot counts: the claim's lease does not wait.
                async with asyncio.timeout_at(deadline), gate:
                    looked = await self._check_computer(
                        computer_id, group, coverage, now, holdable
                    )
            except Exception as e:  # noqa: BLE001 - the rows come due again
                logger.warning(
                    f"{_LOG} computer {computer_id} not checked "
                    f"({type(e).__name__}: {e}); {len(group)} commands wait out "
                    "their lease"
                )
                return 0
            if isinstance(looked, _StillAway):
                away[looked.recheck_s].extend(group)
                return 0
            checked.extend(group)
            return looked

        counts = await asyncio.gather(*(one(c, g) for c, g in by_computer.items()))
        # A computer held here already takes more rows at no cost; a new one
        # needs room.
        room = MAX_HOLDS - len(self._holds)
        for computer_id in [c for c in holdable if c not in self._holds]:
            if room > 0:
                room -= 1
            else:
                del holdable[computer_id]
        held = {str(r["command_id"]) for running in holdable.values() for r in running.rows}
        try:
            # The rows of a computer this pass reached are due again one
            # interval on, or held; the rest keep their lease. A row whose
            # check a stop moved meanwhile keeps the stop's.
            await cr_db.schedule_next_check(
                _leases(r for r in checked if str(r["command_id"]) not in held),
                self._interval,
            )
            for recheck_s, group in away.items():
                await cr_db.schedule_away_check(_leases(group), recheck_s)
        except Exception as e:  # noqa: BLE001 - the lease brings them back
            waiting = len(checked) + sum(len(g) for g in away.values())
            logger.warning(f"{_LOG} rescheduling {waiting} commands failed: {e}")
        if self._stopping.is_set():
            # Stopping since the read, or during the writes above: no hold
            # starts, so its rows go back due now, as a stopping hold's do.
            await self._release([r for running in holdable.values() for r in running.rows])
        else:
            # Each hold takes its rows over from the claim at its first
            # renewal, fenced on the claim's lease.
            for computer_id, running in holdable.items():
                self._hold(computer_id, running)
        return sum(counts)

    async def _check_computer(
        self,
        computer_id: str,
        rows: List[Dict[str, Any]],
        coverage: Mapping[str, Coverage],
        now: datetime,
        holdable: Dict[str, _Running],
    ) -> int | _StillAway:
        """How many of the computer's commands ended, or ``_StillAway`` when
        its machine is silent and they wait for it. The commands still
        running on a computer it read go into ``holdable``."""
        from src.server.database.computer import get_computer
        from src.server.services.workspace_manager import WorkspaceManager

        computer = await get_computer(computer_id)
        reach = computer_reach(computer)
        if reach == "between":
            if not await _stuck_between(computer, now):
                # Its jobs may still be running, and nothing reads them until
                # it settles: the rows and any stop marks wait for the next pass.
                return 0
            logger.warning(
                f"{_LOG} computer {computer_id} has been {computer['status']} since "
                f"{computer['updated_at'].isoformat()}; settling its commands as gone"
            )
            reach = "gone"
        manager = WorkspaceManager.current()
        window = (
            manager.idle_stop_window(computer) if manager is not None and computer else None
        )
        # The hour is the idle sweep's stop, so it binds only a computer the
        # sweep would stop; a computer whose row is gone keeps it.
        hour_applies = window is not None or computer is None
        if reach == "gone":
            return await self._settle_gone(rows, computer, coverage, now, hour_applies)
        try:
            return await self._read_computer(
                computer, reach, rows, coverage, now, manager, window, hour_applies, holdable
            )
        except Exception as e:
            if not _machine_away(e):
                raise
            dialed = not isinstance(e, ComputerAway)
            if not _away_too_long(rows, computer, now, dialed=dialed):
                return _StillAway(DIAL_RECHECK_S if dialed else AWAY_RECHECK_S)
        logger.info(
            f"{_LOG} computer {computer_id}'s machine has not answered since "
            f"{min(r['away_since'] for r in rows if r.get('away_since')).isoformat()}; "
            f"settling its {len(rows)} commands as lost"
        )
        return await self._settle_gone(rows, computer, coverage, now, hour_applies)

    async def _read_computer(
        self,
        computer: Mapping[str, Any],
        reach: str,
        rows: List[Dict[str, Any]],
        coverage: Mapping[str, Coverage],
        now: datetime,
        manager,
        window: Optional["IdleWindow"],
        hour_applies: bool,
        holdable: Dict[str, _Running],
    ) -> int:
        """Read the computer's jobs and settle its rows by them; raises as
        ``computer_jobs_runtime`` does, and with the machine's own failure
        when a read finds it silent."""
        computer_id = str(computer["computer_id"])
        async with computer_jobs_runtime(computer) as runtime:
            if runtime is None:
                # Its provider says the sandbox is gone, ahead of the row.
                return await self._settle_gone(rows, computer, coverage, now, hour_applies)
            refs = [jobs.JobRef.from_dict(r["job_ref"]) for r in rows]
            states = await jobs.read_job_states(runtime.exec, refs)
            # Once for all its rows: an end read on a computer a stop has
            # taken since reports at the thread's next turn.
            up = await still_up(computer)
            # A stopped computer whose machine still runs it: the stop never
            # reached the machine, so its jobs are judged as on a running
            # machine, and their ends report at the thread's next turn rather
            # than starting the computer its owner stopped.
            machine_runs = up or reach == "own_stopped"
            ended = 0
            stops: List[Mapping[str, Any]] = []
            watched: List[Mapping[str, Any]] = []
            for row in rows:
                command_id = str(row["command_id"])
                if row.get("stopped_by"):
                    # Claimed only once the stop's grace has passed: its
                    # stopper is gone.
                    stops.append(row)
                    continue
                state = states[command_id]
                verdict = decide(
                    row,
                    state,
                    machine_runs=machine_runs,
                    reports_now=up,
                    hour_applies=hour_applies,
                    cov=coverage[str(row["conversation_thread_id"])],
                    now=now,
                    computer_stopped_at=computer.get("stopped_at"),
                )
                if verdict is WATCH:
                    watched.append(row)
                    continue
                try:
                    if verdict is STOP_AFTER_TURN and await _covered_now(row):
                        watched.append(row)
                    elif verdict is STOP_AFTER_TURN:
                        marked = await cr_db.request_stop(command_id, AFTER_TURN_LIMIT, over=row)
                        if marked is not None:
                            logger.info(
                                f"{_LOG} {command_id} outlived the hour after its "
                                "thread's work; stopping it"
                            )
                            stops.append(marked)
                    elif await settle(row, verdict, state, runtime, computer) is not None:
                        ended += 1
                except Exception as e:  # noqa: BLE001 - the row comes due again
                    logger.warning(
                        f"{_LOG} {command_id} not settled ({type(e).__name__}: {e})"
                    )
            if stops:
                try:
                    ended += len(await stop_marked(stops, runtime, computer))
                except Exception as e:  # noqa: BLE001 - the marks bring them back
                    logger.warning(
                        f"{_LOG} stopping {len(stops)} commands on computer {computer_id} "
                        f"failed ({type(e).__name__}: {e})"
                    )
            # One just handed off waits for the review an interval on. Most have
            # ended by then, and the stamp counts as a person's use, which would
            # keep a computer only an automation used up for a person's stay.
            if up and not all(self._just_handed_off(r, now) for r in watched):
                await self._keep_awake(manager, computer, runtime, watched, coverage, window, now)
            # Only a job the read found running is held: one watched for its
            # computer to settle would end every wait at once.
            running = [r for r in watched if states[str(r["command_id"])].running]
            if running and machine_runs:
                # Reviewed by the first of the hour's end and the next stamp,
                # which a pass would have judged every interval; never sooner
                # than one, so a judgment that stays due does not spin.
                due = _hour_ends(running, coverage) if hour_applies else []
                if up:
                    due.append(_stamp_by(window, _need_until(watched, coverage)))
                review_by = min((d for d in due if d is not None), default=None)
                if review_by is not None:
                    review_by = max(review_by, now + timedelta(seconds=self._interval))
                threads = {str(r["conversation_thread_id"]) for r in running}
                holdable[computer_id] = _Running(
                    running, review_by, {t: coverage[t] for t in threads}
                )
            return ended

    async def _settle_gone(
        self,
        rows: Sequence[Mapping[str, Any]],
        computer: Optional[Mapping[str, Any]],
        coverage: Mapping[str, Coverage],
        now: datetime,
        hour_applies: bool,
    ) -> int:
        """Finalize the commands of a computer that is gone: their jobs ended
        with it. The hour is judged at its stop, not at this pass."""
        at = now
        if computer and computer.get("status") == "stopped" and computer.get("stopped_at"):
            at = computer["stopped_at"]
        ended = 0
        for row in rows:
            outcome = decide(
                row,
                GONE,
                machine_runs=False,
                reports_now=False,
                hour_applies=hour_applies,
                cov=coverage[str(row["conversation_thread_id"])],
                now=at,
            )
            try:
                if await settle(row, outcome, GONE, None, computer) is not None:
                    ended += 1
            except Exception as e:  # noqa: BLE001 - the row comes due again
                logger.warning(
                    f"{_LOG} {row['command_id']} not settled ({type(e).__name__}: {e})"
                )
        return ended

    async def _keep_awake(
        self,
        manager,
        computer: Mapping[str, Any],
        runtime,
        watched: Sequence[Mapping[str, Any]],
        coverage: Mapping[str, Coverage],
        window: Optional[IdleWindow],
        now: datetime,
    ) -> None:
        """Count the covered commands as activity on their computer when the
        idle sweep would otherwise stop it before their cover ends."""
        if not keep_awake_due(window, _need_until(watched, coverage), now):
            return
        try:
            kept = await manager.keep_computer_alive(
                dict(computer), str(computer["provider_ref"]), runtime=runtime
            )
        except Exception as e:  # noqa: BLE001 - the next pass tries again
            logger.warning(f"{_LOG} keeping computer {computer['computer_id']} up failed: {e}")
            return
        if kept:
            logger.info(
                f"{_LOG} kept computer {computer['computer_id']} up for "
                f"{len(watched)} running commands"
            )

    # ---------------------------------------------------------------- holds

    def _hold(self, computer_id: str, running: _Running) -> None:
        """Hold a read's running rows until one of the computer's commands
        ends; a computer already held here takes them into its wait."""
        hold = self._holds.get(computer_id)
        if hold is None or hold.task.done():
            hold = self._holds[computer_id] = _Hold(computer_id)
            hold.task = asyncio.create_task(
                self._holding(hold), name=f"command-hold-{computer_id}"
            )
            self._hold_tasks.add(hold.task)
            hold.task.add_done_callback(self._hold_tasks.discard)
        hold.rows.update({str(r["command_id"]): r for r in running.rows})
        hold.coverage.update(running.coverage)
        review_at = datetime.now(UTC) + timedelta(
            seconds=REVIEW_S + random.uniform(0, _REVIEW_JITTER_S)
        )
        hold.review_at = min(hold.review_at, review_at, running.review_by or review_at)
        hold.changed.set()

    async def _holding(self, hold: _Hold) -> None:
        """Wait on the machine until a held command ends, then hand the rows
        to a full check, which holds the ones still running again."""
        try:
            from src.server.database.computer import get_computer

            while hold.rows and not self._stopping.is_set():
                hold.changed.clear()
                held_at = datetime.now(UTC)
                young = any(self._just_handed_off(r, held_at) for r in hold.rows.values())
                lease_s = YOUNG_LEASE_S if young else HOLD_LEASE_S
                # The renewal and the read are done inside the lease the
                # renewal writes, however slow the database or the provider
                # is to answer, so no other worker reads these rows while
                # this one still waits on them.
                async with asyncio.timeout(lease_s):
                    # Renewed before each wait, so a stop that moved a row
                    # since has it back.
                    hold.rows = await self._lease(hold, lease_s)
                    if not hold.rows:
                        return
                    computer = await get_computer(hold.computer_id)
                    reach = computer_reach(computer)
                    if reach not in ("running", "own_stopped"):
                        break
                    if reach == "running":
                        self._review_by_window(hold, computer)
                    # Never past a review, which judges the after-turn hour.
                    wait_s = (hold.review_at - datetime.now(UTC)).total_seconds()
                    states = await self._held_read(
                        hold, computer, max(1.0, min(YOUNG_HOLD_S if young else HOLD_S, wait_s))
                    )
                if states is None:
                    continue
                if (
                    all(s.running for s in states.values())
                    and datetime.now(UTC) < hold.review_at
                    and not await self._coverage_moved(hold)
                ):
                    continue
                # Claimed afresh, as a pass claims, for the check's budget, and
                # within the lease's slack past it, so the check ends inside the
                # lease however long the claim took.
                async with asyncio.timeout(CLAIM_LEASE_S - _CLAIM_BUDGET_S):
                    claimed = list((await self._lease(hold, CLAIM_LEASE_S)).values())
                # The rows are the check's now: it holds those still running again.
                hold.rows, hold.review_at, hold.coverage = {}, _NEVER, {}
                try:
                    if claimed:
                        await self.check(claimed)
                except BaseException:
                    # Cut short (a stop, a failure): what it had not settled or
                    # rescheduled goes back due now; the rest is fenced out.
                    await self._release(claimed)
                    raise
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 - its rows go back to the passes
            log = logger.info if _machine_away(e) or isinstance(e, _Gone) else logger.warning
            log(
                f"{_LOG} hold on computer {hold.computer_id} ended "
                f"({type(e).__name__}: {e}); {len(hold.rows)} commands go back to the passes"
            )
        finally:
            if self._holds.get(hold.computer_id) is hold:
                del self._holds[hold.computer_id]
            if hold.rows:
                await self._release(list(hold.rows.values()))

    def _just_handed_off(self, row: Mapping[str, Any], now: datetime) -> bool:
        """Whether a command was handed off less than an interval ago, so that
        without the hand-off's own pass none might have read it yet."""
        return now - row["handed_off_at"] < timedelta(seconds=self._interval)

    async def _lease(self, hold: _Hold, in_s: float) -> Dict[str, Dict[str, Any]]:
        """Move the hold's rows' next check to ``in_s`` from now, fenced on the
        lease each is held under: the rows moved, as they now read. A row that
        joins meanwhile is moved too, so every row returned holds this lease."""
        leased: Dict[str, Dict[str, Any]] = {}
        asked: Dict[str, Dict[str, Any]] = {}
        while pending := {k: r for k, r in hold.rows.items() if asked.get(k) is not r}:
            asked.update(pending)
            moved = await cr_db.schedule_next_check(_leases(pending.values()), in_s)
            for row in moved:
                key = str(row["command_id"])
                leased[key] = row
                # Held under the lease just written, so a hand-back after a
                # failed next write is fenced on it; a newer join stays.
                if hold.rows.get(key) is pending[key]:
                    hold.rows[key] = asked[key] = row
        return leased

    def _review_by_window(self, hold: _Hold, computer: Mapping[str, Any]) -> None:
        """Bring the review forward to what the computer's idle window, as it
        reads now, asks of the held commands: each one's hour and the
        keep-awake stamp. It may have gained one since it was held (always-on
        turned off) or a shorter one; activity only moves the stop later."""
        from src.server.services.workspace_manager import WorkspaceManager

        manager = WorkspaceManager.current()
        window = manager.idle_stop_window(computer) if manager is not None else None
        if window is None:
            return
        rows = hold.rows.values()
        due = [*_hour_ends(rows, hold.coverage), _stamp_by(window, _need_until(rows, hold.coverage))]
        due = [d for d in due if d is not None]
        if due:
            floor = datetime.now(UTC) + timedelta(seconds=self._interval)
            hold.review_at = min(hold.review_at, max(min(due), floor))

    async def _coverage_moved(self, hold: _Hold) -> bool:
        """Whether what covers a held thread changed since its rows were read:
        a turn or task started or ended, or a time wakeup was set. The hour and
        the keep-awake stamp are judged on it, well inside the stamp's lead."""
        found = await cr_db.thread_coverage(list(hold.coverage))
        return any(Coverage.of(found.get(t)) != c for t, c in hold.coverage.items())

    async def _held_read(
        self, hold: _Hold, computer: Mapping[str, Any], wait_s: float
    ) -> Optional[Dict[str, Any]]:
        """One held exec on the computer: the jobs' states once one ended or
        the wait ran out, None when the worker is stopping or rows joined the
        hold meanwhile. Raises as a read of the computer does."""
        refs = [jobs.JobRef.from_dict(r["job_ref"]) for r in hold.rows.values()]
        async with computer_jobs_runtime(computer) as runtime:
            if runtime is None:
                raise _Gone("its sandbox is gone")
            # No log tails: the check an end hands to reads them.
            read = asyncio.ensure_future(
                jobs.read_job_states(runtime.exec, refs, tail_bytes=0, hold_s=wait_s)
            )
            cut = [
                asyncio.ensure_future(self._stopping.wait()),
                asyncio.ensure_future(hold.changed.wait()),
            ]
            try:
                await asyncio.wait([read, *cut], return_when=asyncio.FIRST_COMPLETED)
            finally:
                for t in cut:
                    t.cancel()
                if not read.done():
                    # The exec only reads, so one given up leaves nothing behind.
                    await cancel_and_join(read)
            return None if read.cancelled() else read.result()

    async def _release(self, rows: Sequence[Mapping[str, Any]]) -> None:
        """Make held rows due now, where the lease they are held under still
        stands, so the next pass, on any worker, reads them."""
        if not rows:
            return
        try:
            async with asyncio.timeout(_RELEASE_S):
                await cr_db.schedule_next_check(_leases(rows), 0)
        except Exception as e:  # noqa: BLE001 - the lease runs out on its own
            computers = sorted({str(r["computer_id"]) for r in rows})
            logger.warning(
                f"{_LOG} handing back {len(rows)} held commands on computer "
                f"{', '.join(computers)} failed ({type(e).__name__}: {e})"
            )
