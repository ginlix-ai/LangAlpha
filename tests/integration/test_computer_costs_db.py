"""Each computer's bill by the hour, against a real Postgres."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from harness.core.sandbox.runtime import SandboxCostHour
from src.server.database import computer_costs as costs_db
from src.server.database.computer import create_computer

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

HOUR = timedelta(hours=1)
KIND = "daytona_v2"


async def _sql(pool, query, *params):
    async with pool.connection() as conn:
        cur = await conn.execute(query, params)
        return await cur.fetchall() if cur.description else None


async def _ran(seed_user, pool, *, kind=KIND, ended=None, held_until=None, ref=None, start=None):
    ref = ref or f"sbx_{uuid.uuid4().hex[:8]}"
    computer = await create_computer(seed_user["user_id"], kind=kind, name=ref, provider_ref=ref)
    start = start or datetime.now(UTC) - 5 * HOUR
    await _sql(
        pool,
        "INSERT INTO computer_runs (computer_id, user_id, provider_kind, provider_sandbox_id,"
        " started_at, ended_at, held_until) VALUES (%s, %s, %s, %s, %s, %s, %s)",
        computer["computer_id"], seed_user["user_id"], kind, ref, start, ended, held_until,
    )
    return ref, str(computer["computer_id"])


async def _due(every=3600, limit=50):
    rows = await costs_db.get_sandboxes_due_costs(kinds=[KIND], every_seconds=every, limit=limit)
    return {r["provider_sandbox_id"]: r for r in rows}


async def _store(ref, *hours, since, until, finished_at=None):
    await costs_db.store_costs(
        KIND, ref, hours, since=since, until=until, finished_at=finished_at
    )


async def test_every_sandbox_run_on_the_kind_is_due_until_read(seed_user, test_db_pool):
    now = datetime.now(UTC)
    running, _ = await _ran(seed_user, test_db_pool)
    gone, _ = await _ran(seed_user, test_db_pool, ended=now - HOUR, held_until=now - HOUR)
    other, _ = await _ran(seed_user, test_db_pool, kind="e2b")
    due = await _due()
    assert {running, gone} <= due.keys() and other not in due
    assert due[running]["released_at"] is None and due[gone]["released_at"] is not None

    await _store(running, since=now - 5 * HOUR, until=now)
    await costs_db.store_costs_error(KIND, gone, "RuntimeError: no permission")
    assert not {running, gone} & (await _due()).keys()
    again = await _due(every=0)
    # A failed read moves nothing on.
    assert again[running]["read_through"] == now and again[gone]["read_through"] is None


async def test_a_sandbox_a_computer_stands_on_is_due_before_it_ever_runs(seed_user, test_db_pool):
    """A stopped computer given a new size stands on a copy that has not run."""
    old, computer_id = await _ran(
        seed_user, test_db_pool, ended=datetime.now(UTC), held_until=datetime.now(UTC))
    copy = f"sbx_{uuid.uuid4().hex[:8]}"
    move = "UPDATE computers SET provider_ref = %s, status = %s WHERE computer_id = %s"
    await _sql(test_db_pool, move, copy, "stopped", computer_id)
    due = await _due()
    assert {old, copy} <= due.keys()
    assert str(due[copy]["computer_id"]) == computer_id and due[copy]["released_at"] is None
    await _sql(test_db_pool, move, copy, "deleted", computer_id)
    assert copy not in await _due()


async def test_a_reread_replaces_the_hours_it_covers_and_no_others(seed_user, test_db_pool):
    ref, _ = await _ran(seed_user, test_db_pool)
    at = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - 4 * HOUR
    await _store(
        ref,
        *(SandboxCostHour(hour=at + i * HOUR, usd_paused=0.1, usd_cpu=1) for i in range(3)),
        since=at, until=at + 3 * HOUR,
    )
    # The last hour was taken back, the middle one restated.
    await _store(
        ref, SandboxCostHour(hour=at + HOUR, usd_paused=0.000000004, priced=False),
        since=at + HOUR, until=at + 3 * HOUR,
    )
    rows = await _sql(
        test_db_pool,
        "SELECT hour, usd_cpu, usd_paused, priced FROM computer_cost_hours"
        " WHERE provider_sandbox_id = %s ORDER BY hour", ref,
    )
    assert [(r["hour"], float(r["usd_cpu"]), float(r["usd_paused"]), r["priced"]) for r in rows] == [
        (at, 1, 0.1, True), (at + HOUR, 0, 0.000000004, False),
    ]


async def test_a_finished_bill_is_read_again_only_if_the_sandbox_runs(seed_user, test_db_pool):
    now = datetime.now(UTC)
    ref, computer_id = await _ran(
        seed_user, test_db_pool, ended=now - 4 * HOUR, held_until=now - 4 * HOUR
    )
    await _store(ref, since=now - 5 * HOUR, until=now, finished_at=now)
    assert ref not in await _due(every=0)
    await _sql(
        test_db_pool,
        "INSERT INTO computer_runs (computer_id, user_id, provider_kind, provider_sandbox_id,"
        " started_at) VALUES (%s, %s, %s, %s, NOW() + interval '1 minute')",
        computer_id, seed_user["user_id"], KIND, ref,
    )
    due = (await _due(every=0))[ref]
    assert due["released_at"] is None and str(due["computer_id"]) == computer_id
