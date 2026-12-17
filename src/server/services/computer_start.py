"""Shared start claims and failure notifications for routes and background jobs."""

import asyncio
import logging
from typing import Any, Callable

from psycopg import sql

from src.server.database.computer import get_computer, owns_start_claim
from src.server.database.sql_fences import StartClaim
from src.server.models.computer import CLAIMABLE_FOR_START
from src.server.ports.workspace_status_pubsub import publish_computer_status_change
from src.server.services.background_starts import schedule_start
from src.server.services.computer_start_failure import start_failure_from_row
from src.server.utils.error_sanitization import sandbox_failure_http

logger = logging.getLogger(__name__)


async def report_start_failure(
    computer_id: str,
    exc: Exception | None,
    *,
    claim: StartClaim | None = None,
    upgrade_id: str | None = None,
) -> None:
    """A background start behind 202 must publish failure or subscribers wait until timeout.

    A failed start hands its claim back before raising. Another worker can
    already be starting the computer again by the time we read the row.
    """
    extra: dict[str, Any] = {}
    if claim is not None:
        # Private to pub/sub. The SSE frame only forwards the reason.
        extra["start_claim_id"] = claim
    try:
        row = await get_computer(computer_id)
        if row is None or row["status"] in {"running", "deleted"}:
            return
        if upgrade_id is not None:
            job = (row.get("config") or {}).get("runtime_upgrade") or {}
            if job.get("id") != upgrade_id or job.get("phase") != "failed":
                return
        if row["status"] == "starting":
            if claim is None or not await owns_start_claim(computer_id, claim):
                return
            # Cleanup failed. Any failure on the row belongs to an older start.
        elif upgrade_id is None or exc is None:
            # A refusal before claiming has no new failure on the row.
            if failure := start_failure_from_row(row):
                extra["start_failure"] = failure.model_dump(mode="json")
                extra["error"] = failure.message
    except Exception:
        logger.exception("Could not read computer %s after a failed start", computer_id)
    if exc is not None:
        extra["error"] = sandbox_failure_http(exc).detail
    extra.setdefault("error", "Computer restart failed. Please try again.")
    await publish_computer_status_change(computer_id, "error", extra=extra)


async def _run_computer_start(
    manager: Any,
    computer_id: str,
    on_start_claimed: Callable[[], None] | None = None,
    claim_guard: sql.Composable | None = None,
) -> None:
    """Do not report shutdown cancellation as failure; the start already reverts its claim."""
    claim: StartClaim | None = None

    def claimed(value: StartClaim | None = None) -> None:
        nonlocal claim
        claim = value
        if on_start_claimed is not None:
            on_start_claimed()

    if claim_guard is not None:
        # Only the upgrade worker knows whether this attempt is terminal.
        await manager.start_computer(
            computer_id, on_start_claimed=claimed, claim_guard=claim_guard
        )
        return

    try:
        await manager.start_computer(computer_id, on_start_claimed=claimed)
    except Exception as exc:
        await report_start_failure(computer_id, exc, claim=claim)
        raise


def schedule(
    manager: Any, computer_id: str, on_start_claimed: Callable[[], None] | None = None
) -> asyncio.Task:
    return schedule_start(
        f"computer:{computer_id}",
        lambda: _run_computer_start(manager, computer_id, on_start_claimed),
    )


async def schedule_claimed(
    manager: Any, computer_id: str, *, claim_guard: sql.Composable | None = None
) -> str:
    """Acknowledge only after the background owner has persisted its start claim."""
    claimed = asyncio.Event()
    if claim_guard is None:
        task = schedule(manager, computer_id, claimed.set)
    else:
        # A conditional no-op must not satisfy an ordinary start request.
        task = schedule_start(
            f"upgrade-start:{computer_id}",
            lambda: _run_computer_start(manager, computer_id, claimed.set, claim_guard),
        )
    waiter = asyncio.create_task(claimed.wait())
    try:
        while True:
            # A deduplicated task owns another request's callback. The durable
            # row lets every waiter observe its claim, including other workers.
            done, _ = await asyncio.wait(
                (task, waiter), timeout=0.1, return_when=asyncio.FIRST_COMPLETED
            )
            # A guarded start that failed after claiming has already handed
            # its outcome to the scanner. Counting it as a pre-claim failure
            # too would spend two retries if it finished before this waiter.
            if task in done and not (claim_guard is not None and claimed.is_set()):
                await task
            computer = await get_computer(computer_id)
            if computer is None:
                raise ValueError(f"Computer {computer_id} not found")
            if done or computer["status"] not in CLAIMABLE_FOR_START:
                return computer["status"]
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)
