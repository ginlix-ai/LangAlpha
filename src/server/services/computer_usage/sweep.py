"""The usage sweep: reconcile the run ledger, and fold in provider metrics and bills.

Every worker runs it on the cleanup interval. Reconcile is a pair of guarded
statements any worker can repeat. The metrics are read by one worker per
cycle, the one holding the collector lock, each provider kind's reads
spaced to its own limit: a provider's limit is the organization's, not a
worker's, and Daytona's metrics backend allows about one read every 10 to
15 s. Reading a run less often loses nothing, since each read fetches
everything since the run's cursor, and the fold writes behind a cursor
check, so a delete-time read racing the sweep counts nothing twice.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Dict, Optional

from harness.core.sandbox.runtime import (
    SandboxFailureKind,
    SandboxGoneError,
    SandboxProvider,
    SandboxRateLimitedError,
)

from src.server.database import computer_runs as runs_db
from src.server.database.session_lock import try_own_session_lock
from src.server.services.computer_usage.costs import collect_costs
from src.server.services.computer_usage.metrics import RunMetrics, fold_samples
from src.server.services.computer_usage.transitions import (
    allocation_kinds,
    metered_kinds,
    metric_kinds,
    note_computer_status,
)

logger = logging.getLogger(__name__)

# A run is read about once per cleanup cycle (300 s); a little under, so a
# worker's next cycle finds the run it read last time due again.
POLL_EVERY_SECONDS = 240
# Seconds between the starts of two of a kind's reads. Daytona's metrics
# backend refused reads 6 s apart and took reads 15 s apart (measured
# 2026-11-04; on 2026-10-23 it allowed about one a second), and the limit is
# the organization's, shared with every delete-time read. E2B has shown none.
READ_INTERVAL_SECONDS: Dict[str, float] = {"daytona": 15.0}
DEFAULT_READ_INTERVAL_SECONDS = 2.0
# A cycle starts no read after this, so it ends inside the 300 s cleanup
# interval, and a kind claims only the runs it can read in it: a claimed run
# left unread would wait out POLL_EVERY_SECONDS for nothing. Runs past the
# limit are claimed by the next cycle, oldest polled first.
CYCLE_BUDGET_SECONDS = 270.0
CLAIM_LIMIT = 120
# A refused read makes the kind wait this many intervals before its next,
# and MAX_REFUSALS in a row end its cycle.
REFUSAL_BACKOFF_INTERVALS = 2
MAX_REFUSALS = 3
CONCURRENCY = 8
_COLLECTOR_LOCK = "computer_usage:metrics_collector"
# A closed run whose last fold keeps failing is given up a day after that
# fold was due, well inside Daytona's three days of history.
FINAL_GIVE_UP = timedelta(days=1)
# One provider read. History is the provider's, so a slow read loses
# nothing: the cursor stays put and the next cycle asks again.
FETCH_TIMEOUT_SECONDS = 10.0
# How far behind now the sweep reads: a Daytona sample is a one-minute
# bucket stamped at its start, still filling and then still arriving for a
# while, and the cursor would skip whatever it gained after being read.
# A closed run's last fold waits as long after its end.
SETTLE = timedelta(seconds=120)
# What a delete waits for its computer's last read: one whole provider read
# and the writes after it, since a read cut short there is never asked again.
DELETE_FOLD_TIMEOUT_SECONDS = FETCH_TIMEOUT_SECONDS + 5.0
ERROR_TEXT_MAX = 300
# Asking a provider what it holds for a sandbox is a control-plane lookup,
# which no provider has refused at this pace. A run with no reported size is
# asked about every cycle until one answers, and one still open every cycle, so
# a sandbox the provider stopped itself is noticed; a stopped sandbox whose disk
# a run may still hold, hourly, so a hold the ledger saw no event end (a
# delete outside the server, an error) is over-counted by at most that.
ALLOCATION_SIZE_EVERY_SECONDS = 240
ALLOCATION_HELD_EVERY_SECONDS = 3600
ALLOCATION_LIMIT = 200
ALLOCATION_CONCURRENCY = 4

ProviderFor = Callable[[Dict[str, Any]], SandboxProvider]


async def reconcile_runs() -> tuple[int, int]:
    """Close runs on computers that left running, open runs for ones running without.

    The opens go through the same hook as a status write, so they read the
    computer under the same guard and resolve the tier the same way.
    Returns (closed, opened).
    """
    closed = await runs_db.close_orphaned_runs()
    opened = 0
    for computer in await runs_db.get_running_computers_without_run(metered_kinds()):
        await note_computer_status(computer, "running")
        opened += 1
    if closed or opened:
        logger.info(
            f"Usage ledger reconciled: closed {closed} orphaned run(s), "
            f"opened {opened} for running computers"
        )
    return closed, opened


class _NoSandboxError(ValueError):
    """Its own type, since a provider's parse errors are ValueErrors too."""


def _last_read_to(run: Dict[str, Any]) -> Optional[datetime]:
    """How far a closed run's last read goes; None while it is open.

    To its end, or, when the provider stopped it, to the answer that found it
    down: that end is when it was last known up, which its samples may move on.
    """
    ended_at = run.get("ended_at")
    if ended_at is None or run.get("end_reason") != runs_db.PROVIDER_STOPPED:
        return ended_at
    return max(ended_at, run.get("first_down_at") or ended_at)


def _gives_up(
    run: Dict[str, Any], provider: Optional[SandboxProvider], error: Exception
) -> bool:
    """Whether a closed run's failed last fold is its last attempt.

    Only when the provider says the sandbox, and with it the history, is
    gone, or its last read is long enough overdue that it never will answer: a
    refused or timed-out read is asked again next cycle, since marking the
    run final there would lose every sample since its cursor.
    """
    until = _last_read_to(run)
    if until is None:
        return False
    if datetime.now(UTC) - until > FINAL_GIVE_UP:
        return True
    if isinstance(error, _NoSandboxError):
        return True
    if isinstance(error, (SandboxRateLimitedError, TimeoutError)):
        return False
    if provider is None:
        # Built from the run's own settings, which a retry reads the same.
        return isinstance(error, ValueError)
    return _is_gone(provider, error)


def _is_gone(provider: SandboxProvider, error: Exception) -> bool:
    """Whether *error* says the provider no longer has the sandbox."""
    if isinstance(error, SandboxGoneError):
        return True
    try:
        return provider.classify_error(error) is SandboxFailureKind.SANDBOX_GONE
    except Exception:
        return False


async def _record_failure(
    run: Dict[str, Any], provider: Optional[SandboxProvider], error: Exception
) -> None:
    run_id = str(run["run_id"])
    logger.debug(f"Metrics for run {run_id} not read: {type(error).__name__}: {error}")
    text = f"{type(error).__name__}: {error}"[:ERROR_TEXT_MAX]
    await runs_db.store_run_metrics_error(
        run_id,
        text,
        final=_gives_up(run, provider, error),
        ended_at=run.get("ended_at"),
    )


async def fold_run(
    run: Dict[str, Any],
    provider: SandboxProvider,
    *,
    settle: Optional[timedelta] = None,
) -> bool:
    """Read the run's new samples and fold them in; False when the read failed.

    An open run is read up to *settle* before now, or to now without one. A
    run closed when it was claimed gets its last fold here, up to
    ``_last_read_to``, and is marked final once that read succeeds or
    ``_gives_up`` says no read will. A rate-limit refusal is re-raised after
    it is recorded, so the caller stops asking that provider this cycle.

    A read with no settle is a sandbox's last before its delete, and when a
    racing sweep fold wrote first, it had read only to its settle line, so
    this one reads on once from where that fold left the cursor.
    """
    outcome = await _fold_once(run, provider, settle)
    if outcome is None and settle is None:
        fresh = await runs_db.get_computer_run(str(run["run_id"]))
        if fresh is not None and not fresh["metrics_final"]:
            outcome = await _fold_once({**run, **fresh}, provider, settle)
    if outcome is None:
        logger.debug(f"Metrics for run {run['run_id']} changed hands; left for its next read")
        return True
    return outcome


async def _fold_once(
    run: Dict[str, Any], provider: SandboxProvider, settle: Optional[timedelta]
) -> Optional[bool]:
    """One read and fold; None when another fold moved the cursor first, or the
    run ended before what was read."""
    run_id = str(run["run_id"])
    ended_at = run.get("ended_at")
    closed = ended_at is not None
    current = RunMetrics.from_row(run)
    since: datetime = current.metrics_through or run["started_at"]
    sandbox_id = run.get("provider_sandbox_id")
    until = _last_read_to(run)
    if closed and since >= until:
        # Read through its end already: a window would be empty or reversed.
        await runs_db.store_run_metrics(
            run_id,
            expected_through=current.metrics_through,
            aggregates=current.as_columns(),
            final=True,
            ended_at=ended_at,
        )
        return True
    if until is None and settle is not None:
        until = datetime.now(UTC) - settle
        if until <= since:
            return True
    try:
        if not sandbox_id:
            raise _NoSandboxError("run names no sandbox")
        samples = await asyncio.wait_for(
            provider.metrics_since(sandbox_id, since, until=until),
            timeout=FETCH_TIMEOUT_SECONDS,
        )
    except Exception as e:
        await _record_failure(run, provider, e)
        if isinstance(e, SandboxRateLimitedError):
            raise
        return False
    folded = fold_samples(current, samples)
    stored = await runs_db.store_run_metrics(
        run_id,
        expected_through=current.metrics_through,
        aggregates=folded.as_columns(),
        final=closed,
        ended_at=ended_at,
    )
    return True if stored else None


def _read_interval(kind: str) -> float:
    return READ_INTERVAL_SECONDS.get(kind, DEFAULT_READ_INTERVAL_SECONDS)


def _claim_limit(interval: float) -> int:
    """How many of a kind's runs one cycle can read, its reads *interval* apart."""
    if interval <= 0:
        return CLAIM_LIMIT
    return max(1, min(CLAIM_LIMIT, int(CYCLE_BUDGET_SECONDS // interval) + 1))


async def _claim(
    kinds: tuple[str, ...], limit: int, computer_id: Optional[str]
) -> list[Dict[str, Any]]:
    try:
        return await runs_db.claim_runs_for_metrics(
            kinds=kinds,
            poll_every_seconds=POLL_EVERY_SECONDS,
            settle_seconds=SETTLE.total_seconds(),
            limit=limit,
            computer_id=computer_id,
        )
    except Exception as e:
        logger.warning(f"Usage metrics not claimed: {type(e).__name__}: {e}")
        return []


async def _read(
    run: Dict[str, Any], provider_for: ProviderFor, settle: Optional[timedelta]
) -> bool:
    """One run's read and fold; raises only a rate-limit refusal."""
    try:
        try:
            provider = provider_for(run)
        except Exception as e:
            # Recorded, so a closed run whose provider is gone still ends.
            await _record_failure(run, None, e)
            return False
        return await fold_run(run, provider, settle=settle)
    except SandboxRateLimitedError:
        raise
    except Exception as e:
        logger.debug(
            f"Metrics fold of run {run.get('run_id')} failed: {type(e).__name__}: {e}"
        )
        return False


async def _collect_kind(kind: str, provider_for: ProviderFor) -> int:
    """One cycle's paced reads of one provider kind's due runs.

    Reads are one at a time, each starting an interval after the last
    started (longer after a refusal), so a refusal is known before the next
    read and the kind backs off instead of being dropped at its first.
    """
    interval = _read_interval(kind)
    claimed = await _claim((kind,), _claim_limit(interval), None)
    deadline = time.monotonic() + CYCLE_BUDGET_SECONDS
    done = 0
    refusals = 0
    read = 0
    last_start: Optional[float] = None
    for run in claimed:
        if last_start is not None:
            gap = interval * (REFUSAL_BACKOFF_INTERVALS if refusals else 1)
            start = last_start + gap
            # A slow read can carry the clock past its successor's slot.
            if max(start, time.monotonic()) > deadline:
                break
            await asyncio.sleep(max(0.0, start - time.monotonic()))
        last_start = time.monotonic()
        read += 1
        try:
            done += await _read(run, provider_for, SETTLE)
        except SandboxRateLimitedError:
            refusals += 1
            if refusals >= MAX_REFUSALS:
                break
            continue
        refusals = 0
    if read < len(claimed):
        logger.info(
            f"Usage metrics for {kind}: {len(claimed) - read} run(s) left for "
            f"the next cycle"
            + (f" after {refusals} refusal(s) in a row" if refusals else "")
        )
    return done


async def collect_metrics(
    provider_for: ProviderFor, *, computer_id: Optional[str] = None
) -> int:
    """Fold new samples into every run due; returns how many reads succeeded.

    A read counts whether its fold or a racing one's was the write that held.

    *provider_for* turns a claimed row (a run, with its computer's
    ``provider_config`` and ``root_dir``) into a provider the caller owns.
    The periodic sweep (no *computer_id*) reads each kind on its own pace
    (``_collect_kind``), the kinds side by side. A delete's read of one
    computer is unspaced and concurrent, since the delete waits on it. Never
    raises: a run that fails keeps its error on its row.
    """
    kinds = metric_kinds()
    if not kinds:
        return 0
    if computer_id is None:
        counts = await asyncio.gather(
            *(_collect_kind(kind, provider_for) for kind in kinds)
        )
        return sum(counts)

    claimed = await _claim(kinds, CLAIM_LIMIT, computer_id)
    slots = asyncio.Semaphore(CONCURRENCY)

    async def one(run: Dict[str, Any]) -> bool:
        async with slots:
            try:
                return await _read(run, provider_for, None)
            except SandboxRateLimitedError:
                return False

    results = await asyncio.gather(*(one(run) for run in claimed))
    return sum(results)


async def _check_allocation(row: Dict[str, Any], provider_for: ProviderFor) -> bool:
    """Ask the provider about one sandbox and write the answer; never raises.

    A sandbox the provider no longer has is written as gone, bounded by the
    archive interval the provider is configured for. Any other failure is
    stamped as a check, so the sandbox waits its turn rather than heading
    every batch.
    """
    kind = row["provider_kind"]
    sandbox_id = row["provider_sandbox_id"]
    try:
        provider = provider_for(row)
        asked_at = time.monotonic()
        try:
            found = await asyncio.wait_for(
                provider.allocation(sandbox_id), timeout=FETCH_TIMEOUT_SECONDS
            )
        except Exception as e:
            if not _is_gone(provider, e):
                raise
            await runs_db.store_sandbox_gone(
                kind,
                sandbox_id,
                archive_after_s=provider.default_archive_after_s,
                asked_at=asked_at,
            )
            return True
        await runs_db.store_allocation(kind, sandbox_id, found, asked_at=asked_at)
        return True
    except Exception as e:
        logger.debug(
            f"Allocation of {kind} sandbox {sandbox_id} not recorded: "
            f"{type(e).__name__}: {e}"
        )
        with contextlib.suppress(Exception):
            await runs_db.mark_allocation_checked(kind, sandbox_id)
        return False


async def check_allocations(provider_for: ProviderFor) -> int:
    """Ask the providers about every sandbox due; returns how many answered.

    What makes each run's size the sandbox's own rather than its tier's,
    ends an open run whose sandbox the provider stopped, and
    ends a disk hold that no event the server saw did. No lookup starts past
    the cycle's budget, so lookups that hang in an outage hold the
    collector lock no longer than the metrics reads beside them; what is
    left is due again next cycle. Never raises.
    """
    kinds = allocation_kinds()
    if not kinds:
        return 0
    try:
        due = await runs_db.get_sandboxes_due_allocation(
            kinds=kinds,
            size_every_seconds=ALLOCATION_SIZE_EVERY_SECONDS,
            held_every_seconds=ALLOCATION_HELD_EVERY_SECONDS,
            limit=ALLOCATION_LIMIT,
        )
    except Exception as e:
        logger.warning(f"Usage allocations not listed: {type(e).__name__}: {e}")
        return 0
    slots = asyncio.Semaphore(ALLOCATION_CONCURRENCY)
    deadline = time.monotonic() + CYCLE_BUDGET_SECONDS

    async def one(row: Dict[str, Any]) -> bool:
        async with slots:
            if time.monotonic() > deadline:
                return False
            return await _check_allocation(row, provider_for)

    return sum(await asyncio.gather(*(one(row) for row in due)))


async def _reconcile_quietly() -> None:
    try:
        await reconcile_runs()
    except Exception as e:
        logger.warning(f"Usage ledger not reconciled: {type(e).__name__}: {e}")


async def _check_and_reopen(provider_for: ProviderFor) -> None:
    """Reconciles again after the checks: a sandbox one found back up has its
    next run from now, not from the next cycle."""
    await check_allocations(provider_for)
    await _reconcile_quietly()


async def run_usage_sweep(provider_for: ProviderFor) -> None:
    """One cycle: reconcile first, so a run opened here is read in the same pass.

    Reconcile, and settling the holds a later run or an archive ended, run on
    every worker; the provider reads only on the one that holds the collector
    lock, which it keeps for the cycle's spaced-out metric reads, with the
    allocation lookups and the bills beside them, on a session of its own so the hold takes
    no pool slot.
    """
    await _reconcile_quietly()
    try:
        await runs_db.settle_holds()
    except Exception as e:
        logger.warning(f"Usage disk holds not settled: {type(e).__name__}: {e}")
    try:
        async with try_own_session_lock(_COLLECTOR_LOCK) as held:
            if held:
                await asyncio.gather(
                    collect_metrics(provider_for),
                    _check_and_reopen(provider_for),
                    collect_costs(provider_for, budget_s=CYCLE_BUDGET_SECONDS),
                )
    except Exception as e:
        logger.warning(f"Usage metrics not collected: {type(e).__name__}: {e}")


async def fold_before_delete(provider_for: ProviderFor, computer_id: str) -> None:
    """Read the computer's runs once more, before its sandbox is deleted.

    Daytona's history is reached through the sandbox, so after a delete it
    is gone, and this is the run's last read. A stop needs none: both
    providers keep history across a stop (an E2B pause, too) and a kill, so
    the sweep's last fold covers it. Bounded, since the delete waits on it,
    and never raises.
    """
    try:
        await asyncio.wait_for(
            collect_metrics(provider_for, computer_id=computer_id),
            timeout=DELETE_FOLD_TIMEOUT_SECONDS,
        )
    except Exception as e:
        logger.debug(f"Delete-time metrics fold for {computer_id} failed: {e}")
