"""Reading each computer's bill: how far back, when to stop, and what a failure costs.

The SQL is pinned against Postgres in ``tests/integration/test_computer_costs_db.py``.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.core.sandbox.runtime import SandboxCostHour, SandboxRateLimitedError
from src.server.services.computer_usage import costs

pytestmark = pytest.mark.asyncio

DAY = timedelta(days=1)


def _row(name="sbx_1", *, started, read_through=None, released=None):
    return {
        "provider_kind": "daytona_v2", "provider_sandbox_id": name, "computer_id": "c-1",
        "started_at": started, "read_through": read_through, "released_at": released,
    }


async def _collect(*rows, hours=(), error=None):
    provider = MagicMock()
    provider.cost_hours = AsyncMock(return_value=list(hours), side_effect=error)
    with patch.object(costs, "costs_db") as db:
        db.get_sandboxes_due_costs = AsyncMock(return_value=list(rows))
        db.store_costs, db.store_costs_error = AsyncMock(), AsyncMock()
        read = await costs.collect_costs(lambda _row: provider, budget_s=60)
    return read, provider.cost_hours, db


async def test_a_read_starts_over_what_may_have_been_restated():
    now = datetime.now(UTC)
    _, asked, db = await _collect(_row(started=now - 9 * DAY, read_through=now - DAY / 4))
    _, since, until = asked.await_args.args
    assert since.minute == until.minute == 0
    assert timedelta(0) <= (now - DAY / 4 - costs.OVERLAP) - since < timedelta(hours=1)
    assert until > now
    stored = db.store_costs.await_args.kwargs
    # The hours still to come are not said to be read.
    assert stored["since"] == since and now <= stored["until"] <= until
    assert stored["finished_at"] is None


async def test_the_first_read_takes_in_the_hour_the_sandbox_was_set_up_in():
    """It was restored before eleven and its first run opened just after."""
    opened = (datetime.now(UTC) - DAY).replace(hour=11, minute=1, second=0, microsecond=0)
    _, asked, _ = await _collect(_row(started=opened))
    assert asked.await_args.args[1] == opened.replace(hour=10, minute=0)


async def test_a_long_gap_is_caught_up_a_span_at_a_time():
    now = datetime.now(UTC)
    _, asked, db = await _collect(_row(started=now - 80 * DAY, released=now - 70 * DAY))
    _, since, until = asked.await_args.args
    assert until - since == costs.MAX_SPAN
    assert db.store_costs.await_args.kwargs["until"] == until
    assert db.store_costs.await_args.kwargs["finished_at"] is None


@pytest.mark.parametrize(
    ("released_ago", "billed_ago", "finished"),
    [
        (5 * DAY, 4 * DAY, True),
        # Deleted here, still billed there.
        (5 * DAY, DAY, False),
        (DAY, 4 * DAY, False),
        # Stopped for months: its disk still costs.
        (None, 4 * DAY, False),
    ],
)
async def test_a_bill_is_finished_once_let_go_and_empty(released_ago, billed_ago, finished):
    now = datetime.now(UTC)
    row = _row(
        started=now - 9 * DAY, read_through=now - DAY / 8,
        released=released_ago and now - released_ago,
    )
    _, _, db = await _collect(row, hours=[SandboxCostHour(hour=now - billed_ago)])
    assert (db.store_costs.await_args.kwargs["finished_at"] is not None) is finished


async def test_a_failed_read_is_kept_with_its_reason_and_the_rest_go_on(caplog):
    now = datetime.now(UTC)
    rows = [_row(f"sbx_{i}", started=now - DAY) for i in range(3)]
    read, asked, db = await _collect(
        *rows, error=[RuntimeError("the key lacks a permission"), [], []]
    )
    assert (read, asked.await_count) == (2, 3)
    db.store_costs_error.assert_awaited_once()
    assert "lacks a permission" in db.store_costs_error.await_args.args[2]
    assert "Costs of 1 computer(s) not read" in caplog.text


async def test_a_key_that_may_not_read_bills_is_asked_once_a_cycle():
    now = datetime.now(UTC)
    rows = [_row(f"sbx_{i}", started=now - DAY) for i in range(20)]
    read, asked, db = await _collect(*rows, error=PermissionError("no read:spending"))
    assert read == 0 and asked.await_count <= costs.CONCURRENCY
    # Each waits its turn again, so the next cycle asks nothing.
    assert db.store_costs_error.await_count == 20


async def test_an_hour_from_before_those_asked_for_is_left_as_it_is():
    now = datetime.now(UTC)
    _, asked, db = await _collect(
        _row(started=now - DAY),
        hours=[SandboxCostHour(hour=now - 3 * DAY), SandboxCostHour(hour=now - DAY / 2)],
    )
    assert [hour.hour for hour in db.store_costs.await_args.args[2]] == [now - DAY / 2]


async def test_a_rate_limit_ends_the_cycle_and_marks_nothing():
    now = datetime.now(UTC)
    rows = [_row(f"sbx_{i}", started=now - DAY) for i in range(20)]
    read, asked, db = await _collect(*rows, error=SandboxRateLimitedError("slow down"))
    assert read == 0 and asked.await_count <= costs.CONCURRENCY
    db.store_costs_error.assert_not_awaited()
    db.store_costs.assert_not_awaited()
