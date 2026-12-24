"""Background sweep keeping running sandboxes' data tokens fresh.

A turn's start writes a fresh token when the current one runs low, but a
sandbox can go on working with no turn starting: a long turn, a background
task, an always-on computer. This sweep writes one into each running computer
whose token runs low and that the idle reaper would keep running: always-on,
used lately, with work in flight, or a machine of the user's own, which is
never stopped for being idle. An idle one is left alone, since writing
into a sandbox counts as activity at its provider (Daytona's auto-stop, E2B's
pause deadline) and would hold off that stop for good; its next turn's start
writes the token before any of that turn's code runs. Every worker runs the
sweep; claiming a computer in Postgres has one of them write each.

A pass first sends again each revocation a stop could not deliver, the
platform being unreachable then, until the platform confirms it or every
token it covers has run out.
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, Optional

from src.utils.concurrency import cancel_and_join

logger = logging.getLogger(__name__)

# Comfortably inside the window a token has left when it falls due
# (``data_tokens.REFRESH_BELOW``), jitter and a failed pass included.
SWEEP_INTERVAL_S = 300.0
SWEEP_BATCH_LIMIT = 25
# A pass claims pages until none is due, up to this many: a backlog drains in
# one pass, and a pass still ends.
SWEEP_MAX_PAGES = 10
# A computer taken up is not taken again for this long, by any worker, so one
# whose sandbox keeps failing costs a try per interval, not one per worker.
RETRY_AFTER = timedelta(seconds=SWEEP_INTERVAL_S)
# A machine of the user's own that the sweep could not connect to, and whose
# token has lapsed, is not taken again for this long. One whose tunnel is down
# is not claimed at all; this is one the server dials directly, which gives no
# sign it is back, or one that turned the login away, which waits on its owner.
UNREACHABLE_RETRY_AFTER = timedelta(minutes=30)
# A revocation sent is not sent again for this long by any worker. Shorter than
# the interval, so the next pass on any worker after it sends it.
REVOKE_RETRY_AFTER = timedelta(seconds=60)
# How long a rewrite after a revocation waits out a sibling's write in progress.
REWRITE_WAIT_S = 10.0
_LOCK_POLL_S = 0.25
STOP_GRACE = 30.0


def _lock_key(computer_id: str) -> int:
    from src.server.database.sql_fences import advisory_key

    return advisory_key("computer_data_token", computer_id)


@asynccontextmanager
async def running_sandbox(row: dict[str, Any]) -> AsyncIterator[Any | None]:
    """The runtime of the sandbox a computer row names, detached from any
    session, or None when it is not running: the row can say running after
    an auto-stop no stop path saw, and a token minted for it goes unused."""
    from harness.core.sandbox.runtime import RuntimeState
    from src.server.services.computer_manager import ComputerManager

    manager = ComputerManager.get_instance()
    async with manager._detached_runtime(
        str(row["provider_ref"]), binding=manager._binding_from_computer("", row)
    ) as runtime:
        yield runtime if await runtime.get_state() == RuntimeState.RUNNING else None


@asynccontextmanager
async def running_machine(row: dict[str, Any]) -> AsyncIterator[tuple[Any, str] | None]:
    """:func:`running_sandbox`'s runtime and the internal sources its runtimes
    are shipped under, or None when it is not running. E2B resumes a sandbox
    it attaches to, so one paused meanwhile is read again and not worked on."""
    from harness.core.paths import SandboxLayout
    from harness.core.sandbox.runtime import RuntimeState

    async with running_sandbox(row) as runtime:
        if runtime is None or await runtime.refresh_state() != RuntimeState.RUNNING:
            yield None
        else:
            yield runtime, SandboxLayout(await runtime.fetch_working_dir()).internal_src


def could_not_connect(exc: BaseException) -> bool:
    """Whether a sweep failed connecting to a machine of the user's own, which
    a try every interval does not change. Not the tunnel gateway's own outage,
    which recovers as the service does."""
    from harness.core.sandbox.providers.ssh_errors import connect_failure

    failure = connect_failure(exc)
    return failure is not None and failure.code != "gateway_unreachable"


async def report_sweep_failure(
    tag: str,
    row: dict[str, Any],
    exc: BaseException,
    *,
    hold_off: Callable[..., Awaitable[bool]],
    retry_after: timedelta,
) -> None:
    """Log a computer a sweep pass failed on. One :func:`could_not_connect`
    names whose token has lapsed is first held off the claim (``hold_off``,
    the sweep's token table's) for ``UNREACHABLE_RETRY_AFTER``; a failed hold
    leaves the usual retry."""
    computer_id = row["computer_id"]
    note = ""
    if could_not_connect(exc):
        try:
            if await hold_off(
                str(computer_id), due_in=UNREACHABLE_RETRY_AFTER, retry_after=retry_after
            ):
                minutes = int(UNREACHABLE_RETRY_AFTER.total_seconds() // 60)
                note = f"; its machine is tried again in {minutes} min"
        except Exception:
            logger.warning("[%s] computer %s not held off", tag, computer_id, exc_info=True)
    logger.warning(
        "[%s] computer %s not swept (%s)%s", tag, computer_id, type(exc).__name__, note
    )


def token_writer(runtime: Any, path: str) -> Callable[[dict[str, Any]], Awaitable[bool]]:
    """Writes a token file at ``path`` in a sandbox ``running_sandbox``
    found running, unless it stopped since: E2B resumes a sandbox it
    attaches to, so a stop that paused it meanwhile must not be undone."""
    from harness.core.sandbox import _shared
    from harness.core.sandbox.runtime import RuntimeState

    async def write(payload: dict[str, Any]) -> bool:
        if await runtime.refresh_state() != RuntimeState.RUNNING:
            return False
        return await _shared.publish_token_file(runtime, path, payload)

    return write


async def keeps_running(row: dict[str, Any]) -> bool:
    """Whether the idle reaper would leave the computer running: always-on,
    used within the idle limit of its own provider, or with work in
    flight, failing toward active as the reaper does. Settings no
    provider can be built from rule out a write as well.

    A machine of the user's own is never stopped for being idle, so it always
    is: a server or an app the agent left running there calls the data
    servers hours after the last turn, with nothing stamping the machine
    active, and a write there holds off no provider's stop. One whose tunnel
    is down is passed over at the write (``computer_unreachable``)."""
    from src.server.services.computer_manager import ComputerManager
    from src.server.services.idle_policy import spared_by_idle_sweep
    from src.server.services.runs.executor import LocalRunExecutor

    try:
        if spared_by_idle_sweep(row):
            return True
    except ValueError:
        return False
    manager = ComputerManager.get_instance()
    try:
        # The reaper's own limit, so a computer it is about to stop for
        # being idle is not the one thing keeping it awake at the provider.
        idle_timeout = manager._idle_timeout_for(row)
    except ValueError:
        return False
    last_activity = row.get("last_activity")
    if last_activity is not None:
        if last_activity.tzinfo is None:
            last_activity = last_activity.replace(tzinfo=UTC)
        idle_seconds = (datetime.now(UTC) - last_activity).total_seconds()
        if idle_seconds <= idle_timeout:
            return True

    return await LocalRunExecutor.get_instance().has_active_tasks_for_computer(
        str(row["computer_id"])
    )


class DataTokenSweeper:
    _instance: Optional["DataTokenSweeper"] = None

    def __init__(self, *, interval: float = SWEEP_INTERVAL_S) -> None:
        self._interval = interval
        self._loop_task: Optional[asyncio.Task] = None
        self._stop_event = asyncio.Event()

    @classmethod
    def get_instance(cls) -> "DataTokenSweeper":
        if cls._instance is None:
            cls._instance = DataTokenSweeper()
        return cls._instance

    @classmethod
    def reset_instance(cls) -> None:
        cls._instance = None

    # ------------------------------------------------------------ lifecycle

    def start(self) -> None:
        """Start the sweep loop; inert where no data tokens are minted."""
        from src.server.services import data_tokens

        if not data_tokens.configured():
            return
        if self._loop_task is not None and not self._loop_task.done():
            return
        self._stop_event = asyncio.Event()
        self._loop_task = asyncio.create_task(
            self._loop(), name="data-token-sweeper"
        )
        logger.info(f"[DataTokenSweeper] started (interval={self._interval:.0f}s)")

    async def stop(self) -> None:
        if self._loop_task is None:
            return
        self._stop_event.set()
        try:
            await asyncio.wait_for(self._loop_task, timeout=STOP_GRACE)
        except TimeoutError:
            await cancel_and_join(self._loop_task)
        except Exception:
            logger.warning(
                "[DataTokenSweeper] loop ended with an error at shutdown",
                exc_info=True,
            )
        self._loop_task = None
        self._stop_event = asyncio.Event()

    async def _loop(self) -> None:
        # A pass at once: after a deploy, running sandboxes may hold a token
        # no row records, and only a write gives them one this server keeps.
        while not self._stop_event.is_set():
            try:
                await self.sweep_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.error("[DataTokenSweeper] sweep failed", exc_info=True)
            # Jitter desynchronizes sibling workers so their advisory-lock
            # probes don't land in lockstep every cycle.
            jitter = self._interval * (0.8 + 0.4 * random.random())
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=jitter)
                return
            except TimeoutError:
                pass

    # ---------------------------------------------------------------- sweep

    async def sweep_once(self) -> int:
        """One bounded pass; returns how many sandboxes took a fresh token."""
        from src.server.database import computer_data_tokens as db
        from src.server.services import data_tokens

        await self._settle_revocations()
        written = 0
        for _ in range(SWEEP_MAX_PAGES):
            rows = await db.claim_due(
                refresh_below=data_tokens.REFRESH_BELOW,
                retry_after=RETRY_AFTER,
                limit=SWEEP_BATCH_LIMIT,
            )
            for row in rows:
                if self._stop_event.is_set():
                    return written
                try:
                    if await self._sweep_one(row):
                        written += 1
                except Exception as e:
                    await report_sweep_failure(
                        "DataTokenSweeper", row, e,
                        hold_off=db.hold_off, retry_after=RETRY_AFTER,
                    )
            if len(rows) < SWEEP_BATCH_LIMIT:
                break
        return written

    async def _settle_revocations(self) -> None:
        """Send again the revocations still owed. The first that finds the
        platform unreachable ends this part of the pass: the rest would wait on
        it too, and the next pass takes them first. One the platform refuses
        stays owed, and the rest go on."""
        from src.server.database import computer_data_tokens as db
        from src.server.services import data_tokens

        for _ in range(SWEEP_MAX_PAGES):
            owed = await db.claim_revocations(
                retry_after=REVOKE_RETRY_AFTER, limit=SWEEP_BATCH_LIMIT
            )
            for revocation in owed:
                if self._stop_event.is_set():
                    return
                answer = await data_tokens.settle(revocation)
                if answer == "unreachable":
                    return
                if answer != "revoked":
                    continue
                logger.info(
                    "[DataTokenSweeper] revoked the market-data tokens of "
                    "computer %s, owed since its stop",
                    revocation.computer_id,
                )
            if len(owed) < SWEEP_BATCH_LIMIT:
                return

    async def rewrite(self, computer_id: str) -> bool:
        """Write a fresh token into the computer's sandbox now, the platform
        having confirmed a revocation that may have ended the one it holds.

        Waits out a sibling's write in progress rather than leave the sandbox
        to the next pass: that write read the row before the revocation was
        recorded, so its token may be one the platform refuses, and its save
        or hold misses the row. A computer still starting is in use, whatever
        its last activity says.
        """
        from src.server.database import computer_data_tokens as db

        row = await db.load_in_service(computer_id)
        if row is None:
            return False
        if row.get("status") != "starting" and not await keeps_running(row):
            return False
        return await self._write_when_free(computer_id, row, wait_s=REWRITE_WAIT_S)

    async def _sweep_one(self, row: dict[str, Any]) -> bool:
        if not await keeps_running(row):
            return False
        return await self._write_when_free(str(row["computer_id"]), row)

    async def _write_when_free(
        self, computer_id: str, row: dict[str, Any], *, wait_s: float = 0.0
    ) -> bool:
        from src.server.database.session_lock import try_session_lock

        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait_s
        while True:
            # Session-level, so the server releases it if this worker dies
            # mid-write.
            async with try_session_lock(_lock_key(computer_id)) as held:
                if held:
                    return await self._write_locked(computer_id, row)
            if loop.time() >= deadline:
                return False  # a sibling worker is writing this one
            await asyncio.sleep(_LOCK_POLL_S)

    async def _write_locked(self, computer_id: str, row: dict[str, Any]) -> bool:
        from harness.core.paths import SandboxLayout
        from src.server.database import computer_data_tokens as db
        from src.server.services import data_tokens
        from src.server.services.ssh_tunnel_reach import computer_unreachable

        sandbox_id = str(row["provider_ref"])
        # Read again under the lock: a turn's start or a sibling's pass since
        # the listing may have written one already.
        current = await db.load(computer_id)
        if not data_tokens.due(current, sandbox_id):
            return False
        if await computer_unreachable(row):
            # A machine of the user's own that is asleep or offline has
            # nothing that could use a token until it is back, and dialing it
            # only fails. Its claim brings it round again next pass.
            return False

        async with running_sandbox(row) as runtime:
            if runtime is None:
                return False
            path = SandboxLayout(await runtime.fetch_working_dir()).mcp_tokens
            return await data_tokens.push(
                computer_id,
                # None for a shared workspace's computer no member's turn
                # has minted for yet.
                str(row["user_id"]) if row["user_id"] else "",
                sandbox_id,
                token_writer(runtime, path),
                generation=current.generation,
            )
