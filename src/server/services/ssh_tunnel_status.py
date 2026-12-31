"""A tunneled machine's status follows its connection.

A machine of the user's own that connects out through a tunnel is running
while the tunnel is live and stopped once it has been down for a while
(``own_machine_status`` holds the rule and the writes). The gateway records
only the tunnel's liveness, so every few seconds a pass reads the computers
whose status disagrees with it: it stops one whose tunnel is down, and
starts one whose tunnel is back, since a status write would not give back
tokens a stop or a failed start revoked. Each pass recomputes from the
rows, never from the order events came in, so a write it missed or lost a
race for lands on the next.

Every worker runs the loop; a Redis throttle has one pass per interval run
across them, and with Redis down each runs its own, which the write makes
harmless: it rechecks the read's whole predicate as it lands, and yields to
whoever holds the computer's decision lock (a repair stopping the machine to
change it), leaving the row to the next pass.

A status write tells the owner's app (``computer_status`` on their feed). A
helper that crashed is back within the status's grace, so the crash it
counts moves nothing; the gateway, which has no feed of its own, stamps the
tunnel's row instead, and each pass takes the stamps and tells each owner
(``computer_health``). Taking a stamp clears it, so passes on two workers
tell an owner once.

A pass also gives each machine that connected anew the limits its owner set on
what the agent may use of it (``computer_limits``).
"""

from __future__ import annotations

import asyncio
import logging
from typing import Optional

from src.server.contracts.refusals import Refusal
from src.server.database import ssh_tunnel_health as health_db
from src.server.database import ssh_tunnels as db
from src.server.database.computer import computer_advisory_key
from src.server.database.session_lock import try_session_lock
from src.server.ports.thread_lifecycle_feed import publish_user_event
from src.server.services import computer_limits
from src.server.services.account import refuse_machine_use
from src.server.services.background_starts import schedule_start
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.own_machine_status import (
    RETRIED_WHILE_CONNECTED,
    hold_refused,
    mark_away,
)
from src.server.services.ssh_tunnels import tunnels_enabled
from src.utils.cache.throttle import throttle
from src.utils.concurrency import cancel_and_join

logger = logging.getLogger(__name__)

PASS_INTERVAL_S = 5.0
# The user feed event that has the owner's app read their computers again:
# a helper reported why it cannot connect (the report's route), its crash count
# grew, or the machine has another size or other limits than before, none of
# which moves the computer's status.
HEALTH_EVENT = "computer_health"
# Shorter than the interval, so the next worker's pass is never refused for
# the one before it.
_PASS_KEY = "ssh_tunnel_status:pass"
_PASS_WINDOW_S = 4
_STOP_GRACE_S = 10.0
# How long a pass waits on a start's decision before moving to the next row;
# the start keeps the lock until it claims or ends, however long that takes.
_CLAIM_WAIT_S = 10.0


async def _held_for_refusal(row: dict) -> bool:
    """Whether the owner may not use the machine now, by the check every
    acquire makes (``refuse_machine_use``): a suspended account, or own
    machines the policy forbids. A refusal is kept on the row, which holds it
    stopped until work starts it and asks again; an answer that cannot be had
    leaves it stopped for this pass only."""
    computer_id = row["computer_id"]
    try:
        await refuse_machine_use(row.get("kind"), row.get("user_id"))
    except Refusal as e:
        # Under the same predicate as the move it stands in for, so a
        # failure a start recorded since the pass read the row stays.
        await hold_refused(
            computer_id, e, guard=db.tunnel_moves(row["target"], RETRIED_WHILE_CONNECTED)
        )
        logger.info(
            "[TunnelStatus] computer %s held stopped: its owner may not use it",
            computer_id,
        )
        return True
    except Exception as e:  # noqa: BLE001 - asked again on the next pass
        logger.debug(
            "[TunnelStatus] computer %s left stopped: its use not known (%s)",
            computer_id,
            type(e).__name__,
        )
        return True
    return False


async def _start(computer_id: str) -> bool:
    """Start a stopped machine whose tunnel is back, rather than write it
    running: a stop, or a start that failed or was cancelled, may have
    revoked its tokens, which only a start mints again.

    The start itself takes the computer's decision lock, as the status writes
    do, and holds it until it has claimed the row or ended, so a repair never
    decides on the machine while a start it cannot see may still claim it.
    The claim rechecks the row's whole predicate, so a failure another
    worker's start wrote since is not started over. The pass waits on that
    decision only so long, and the start runs on beside it, keyed as any
    start of the computer is; one already under way here is left to finish."""
    from src.server.services.computer_manager import ComputerManager

    manager = ComputerManager.get_instance()
    guard = db.tunnel_moves(db.START, RETRIED_WHILE_CONNECTED)
    decided: asyncio.Future[bool] = asyncio.get_running_loop().create_future()

    def decide(started: bool) -> None:
        if not decided.done():
            decided.set_result(started)

    async def run() -> None:
        with computer_cause("connection", client=None):
            async with try_session_lock(computer_advisory_key(computer_id)) as free:
                if not free:
                    decide(False)  # a decision about the machine is under way
                    return
                claimed = asyncio.Event()
                start = asyncio.ensure_future(
                    manager.start_computer(
                        computer_id,
                        on_start_claimed=lambda claim=None: claimed.set(),
                        claim_guard=guard,
                    )
                )
                waiter = asyncio.ensure_future(claimed.wait())
                try:
                    await asyncio.wait((start, waiter), return_when=asyncio.FIRST_COMPLETED)
                except BaseException:
                    # Cancelled (a shutdown): the start goes with this task,
                    # claimed or not, as it would awaited directly; before the
                    # claim it must not claim once the lock is gone.
                    waiter.cancel()
                    await cancel_and_join(start)
                    raise
                waiter.cancel()
                if not claimed.is_set():
                    await cancel_and_join(start)
                decide(claimed.is_set())
            await start

    ours = False

    def make():
        nonlocal ours
        ours = True
        return run()

    task = schedule_start(f"computer:{computer_id}", make)
    if not ours:
        return False  # a start of this computer is already under way here
    task.add_done_callback(lambda _t: decide(False))
    try:
        return await asyncio.wait_for(asyncio.shield(decided), _CLAIM_WAIT_S)
    except TimeoutError:
        return True  # still deciding; it holds the lock until it does


async def _move(row: dict) -> bool:
    """Move one out-of-step computer under its decision lock; whether it moved."""
    computer_id, seen, target = row["computer_id"], row["status"], row["target"]
    if target == db.START:
        if await _held_for_refusal(row):
            return False
        return await _start(computer_id)
    async with try_session_lock(computer_advisory_key(computer_id)) as free:
        if not free:
            return False  # a decision about the machine is under way
        guard = db.tunnel_moves(target, RETRIED_WHILE_CONNECTED)
        written = await mark_away(computer_id, expected=seen, guard=guard)
    return written is not None


async def reconcile_once() -> int:
    """One pass: move every out-of-step computer; how many moved."""
    rows = await db.tunneled_computers_out_of_step(RETRIED_WHILE_CONNECTED)
    moved = 0
    for row in rows:
        try:
            if not await _move(row):
                continue
        except Exception:
            logger.warning(
                "[TunnelStatus] computer %s not moved %s -> %s",
                row["computer_id"],
                row["status"],
                row["target"],
                exc_info=True,
            )
            continue
        moved += 1
        logger.info(
            "[TunnelStatus] computer %s %s -> %s with its tunnel",
            row["computer_id"],
            row["status"],
            row["target"],
        )
    return moved


async def tell_untold_health() -> int:
    """Tell each owner whose helper crashed, or whose machine's network
    dropped it or answered late, as the gateway stamped it; how many were
    told. Best effort, as every feed event: one lost only leaves it to the
    app's next read of the list."""
    owners = await health_db.take_untold_health()
    for owner in owners:
        await publish_user_event(owner, {"type": HEALTH_EVENT})
    return len(owners)


class TunnelStatusReconciler:
    _instance: Optional["TunnelStatusReconciler"] = None

    def __init__(self, *, interval: float = PASS_INTERVAL_S) -> None:
        self._interval = interval
        self._loop_task: Optional[asyncio.Task] = None
        self._stop_event = asyncio.Event()

    @classmethod
    def get_instance(cls) -> "TunnelStatusReconciler":
        if cls._instance is None:
            cls._instance = TunnelStatusReconciler()
        return cls._instance

    @classmethod
    def reset_instance(cls) -> None:
        cls._instance = None

    def start(self) -> None:
        """Start the loop; inert where the deployment runs no tunnel gateway."""
        if not tunnels_enabled():
            return
        if self._loop_task is not None and not self._loop_task.done():
            return
        self._stop_event = asyncio.Event()
        self._loop_task = asyncio.create_task(self._loop(), name="tunnel-status")
        logger.info(f"[TunnelStatus] started (interval={self._interval:.0f}s)")

    async def stop(self) -> None:
        if self._loop_task is None:
            return
        self._stop_event.set()
        try:
            await asyncio.wait_for(self._loop_task, timeout=_STOP_GRACE_S)
        except TimeoutError:
            await cancel_and_join(self._loop_task)
        except Exception:
            logger.warning("[TunnelStatus] loop ended with an error at shutdown", exc_info=True)
        self._loop_task = None
        self._stop_event = asyncio.Event()

    async def _loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self._interval)
                return
            except TimeoutError:
                pass
            if not await throttle(_PASS_KEY, 1, _PASS_WINDOW_S):
                continue
            # Each on its own, so a pass that fails one still runs the others.
            for step in (reconcile_once, tell_untold_health, computer_limits.settle_due):
                try:
                    await step()
                except Exception:
                    logger.error("[TunnelStatus] %s failed", step.__name__, exc_info=True)
