"""Shared start claims and failure notifications for routes and background jobs."""

import asyncio
import logging
from typing import Any, Callable

from psycopg import sql

from src.server.database.computer import get_computer
from src.server.models.computer import CLAIMABLE_FOR_START
from src.server.ports.workspace_status_pubsub import publish_computer_status_change
from src.server.services.background_starts import schedule_start
from src.server.services.computer_start_failure import start_failure_from_row
from src.server.utils.error_sanitization import sandbox_failure_http

logger = logging.getLogger(__name__)


async def _report_start_failure(computer_id: str, exc: Exception) -> None:
    """A background start behind 202 must publish failure or subscribers wait until timeout.

    The start hands its claim back before it raises, with its failure in the
    same write, so the row read here is settled and the frame carries the
    failure it records. A start that never claimed the row recorded nothing,
    and whatever the row holds is all there is to say.
    """
    recorded = None
    try:
        row = await get_computer(computer_id)
        failure = start_failure_from_row(row) if row is not None else None
        if failure is not None:
            recorded = failure.model_dump(mode="json")
    except Exception:
        logger.exception("Could not read computer %s after a failed start", computer_id)
    extra: dict[str, Any] = {"error": sandbox_failure_http(exc).detail}
    if recorded is not None:
        extra["start_failure"] = recorded
    await publish_computer_status_change(computer_id, "error", extra=extra)


async def _run_computer_start(
    manager: Any, computer_id: str, on_start_claimed: Callable[[], None] | None = None,
    claim_guard: sql.Composable | None = None,
) -> None:
    """Do not report shutdown cancellation as failure; the start already reverts its claim."""
    try:
        if claim_guard is not None:
            await manager.start_computer(
                computer_id, on_start_claimed=on_start_claimed, claim_guard=claim_guard
            )
        elif on_start_claimed is None:
            await manager.start_computer(computer_id)
        else:
            await manager.start_computer(computer_id, on_start_claimed=on_start_claimed)
    except Exception as exc:
        await _report_start_failure(computer_id, exc)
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
            if task in done:
                await task
            computer = await get_computer(computer_id)
            if computer is None:
                raise ValueError(f"Computer {computer_id} not found")
            if done or computer["status"] not in CLAIMABLE_FOR_START:
                return computer["status"]
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)
