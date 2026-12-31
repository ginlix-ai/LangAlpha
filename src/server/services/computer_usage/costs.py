"""Reads what each computer costs from its provider's own bill.

A run's size and hours are the whole bill only where the provider prices by
size. One that bills use, or the memory a stopped computer keeps, says what
that came to and nothing else does, so the usage sweep reads the bill of every
sandbox on such a kind (``SandboxProvider.reports_costs``) and keeps it by the
hour (``database/computer_costs.py``).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Dict

from harness.core.sandbox.providers import COST_KINDS
from harness.core.sandbox.runtime import SandboxProvider, SandboxRateLimitedError

from src.server.database import computer_costs as costs_db

logger = logging.getLogger(__name__)

# A sandbox's bill is read this often. Daytona's grows for an hour or two after
# the hour it is for, so asking sooner says little more.
READ_EVERY_SECONDS = 3 * 3600
# How much already read is read again, for what the provider restated since. A
# sandbox nobody holds any more is read until its bill has been empty this
# long, rather than until its delete, which the bill can outlast.
OVERLAP = timedelta(days=2)
# A run opens once its files are restored, so the sandbox was up, and billed,
# some minutes before the first one, which may be in the hour before.
SETUP = timedelta(hours=1)
# The longest one read may ask for; Daytona refuses more than 31 days. A longer
# gap is caught up a read at a time.
MAX_SPAN = timedelta(days=30)
READS_PER_CYCLE = 100
CONCURRENCY = 4
FETCH_TIMEOUT_SECONDS = 30.0
ERROR_TEXT_MAX = 300


def _hour(at: datetime) -> datetime:
    return at.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


async def _read(row: Dict[str, Any], provider: SandboxProvider) -> None:
    now = datetime.now(UTC)
    since = row["started_at"] - SETUP
    if row["read_through"] is not None:
        since = max(since, row["read_through"] - OVERLAP)
    since = _hour(since)
    until = min(_hour(now) + timedelta(hours=1), since + MAX_SPAN)
    hours = await asyncio.wait_for(
        provider.cost_hours(row["provider_sandbox_id"], since, until),
        timeout=FETCH_TIMEOUT_SECONDS,
    )
    released, settled = row["released_at"], _hour(now - OVERLAP)
    finished = (
        until > now
        and released is not None
        and released < settled
        and not any(hour.hour >= settled for hour in hours)
    )
    # An hour from before those asked for is kept already, and would clash.
    hours = [hour for hour in hours if since <= hour.hour]
    await costs_db.store_costs(
        row["provider_kind"], row["provider_sandbox_id"], hours,
        since=since, until=min(until, now), finished_at=now if finished else None,
    )


async def collect_costs(
    provider_for: Callable[[Dict[str, Any]], SandboxProvider], *, budget_s: float
) -> int:
    """Read every bill due; returns how many were read. Never raises.

    No read starts past *budget_s*, or after the provider refuses one for
    coming too fast: what is left is due again next cycle. A key that may not
    read bills is asked once, and its answer kept for the rest.
    """
    try:
        due = await costs_db.get_sandboxes_due_costs(
            kinds=COST_KINDS, every_seconds=READ_EVERY_SECONDS, limit=READS_PER_CYCLE
        )
    except Exception as e:
        logger.warning(f"Computer costs not listed: {type(e).__name__}: {e}")
        return 0
    slots = asyncio.Semaphore(CONCURRENCY)
    deadline = time.monotonic() + budget_s
    refused: set[str] = set()
    no_access: dict[str, str] = {}
    errors: list[str] = []

    async def one(row: Dict[str, Any]) -> bool:
        kind = row["provider_kind"]
        async with slots:
            if kind in refused or time.monotonic() > deadline:
                return False
            error = no_access.get(kind)
            if error is None:
                try:
                    await _read(row, provider_for(row))
                    return True
                except SandboxRateLimitedError:
                    refused.add(kind)
                    return False
                except Exception as e:
                    error = f"{type(e).__name__}: {e}"[:ERROR_TEXT_MAX]
                    if isinstance(e, PermissionError):
                        no_access[kind] = error
            errors.append(error)
            try:
                await costs_db.store_costs_error(kind, row["provider_sandbox_id"], error)
            except Exception as e:
                logger.debug(f"Failed cost read not recorded: {type(e).__name__}: {e}")
            return False

    read = sum(await asyncio.gather(*(one(row) for row in due)))
    if errors:
        # Once a cycle, however many failed.
        logger.warning(f"Costs of {len(errors)} computer(s) not read, the first: {errors[0]}")
    return read
