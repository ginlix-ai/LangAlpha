"""A job whose type this build has no executor for, against real Postgres.

During a rolling or blue/green deploy an older build drains the same
``hook_outbox`` as the newer one that wrote the job. While a live drainer
runs its type, the older drainer hands it back without spending an attempt,
holding its chain in order meanwhile. With none (a build rolled back, a type
retired, a typo) it is nacked toward dead at once, and its chain moves on.
"""

from __future__ import annotations

import json
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from psycopg.rows import dict_row, tuple_row

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

NEWER_TYPE = "a_newer_builds_type"


def _app_rows(monkeypatch):
    """Hand the outbox tuple rows by default, as the app's pool does; the test
    pool defaults to dict rows, which would hide a positional read."""
    from src.server.database import pool

    test_connection = pool.get_db_connection

    @asynccontextmanager
    async def _get_db_connection(conn=None):
        if conn is not None:
            yield conn
            return
        async with test_connection() as owned:
            owned.row_factory = tuple_row
            try:
                yield owned
            finally:
                owned.row_factory = dict_row

    monkeypatch.setattr(pool, "get_db_connection", _get_db_connection)


@pytest_asyncio.fixture(loop_scope="session")
async def thread(seed_workspace, patched_get_db_connection, monkeypatch):
    from src.server.database.conversation import create_thread
    from src.server.database.runs.lifecycle import start_run

    thread_id = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread_id,
        workspace_id=str(seed_workspace["workspace_id"]),
        current_status="completed",
        msg_type="agent",
    )
    run_id = str(uuid.uuid4())
    await start_run(
        run_id=run_id,
        thread_id=thread_id,
        request_key=str(uuid.uuid4()),
        metadata={"msg_type": "agent", "user_id": seed_workspace["user_id"]},
    )
    _app_rows(monkeypatch)
    return SimpleNamespace(id=thread_id, run_id=run_id)


async def _enqueue(db_conn, thread, hook_type: str, payload: dict) -> str:
    cur = await db_conn.execute(
        """
        INSERT INTO hook_outbox (run_id, conversation_thread_id, hook_type,
                                 payload, ordering_key, idempotency_key)
        VALUES (%s, %s, %s, %s::jsonb, %s, %s)
        RETURNING hook_outbox_id::text AS id
        """,
        (
            thread.run_id,
            thread.id,
            hook_type,
            json.dumps(payload),
            thread.id,
            str(uuid.uuid4()),
        ),
    )
    return (await cur.fetchone())["id"]


async def _row(db_conn, job_id: str) -> dict:
    cur = await db_conn.execute(
        """
        SELECT status, attempts, payload,
               next_retry_at > NOW() AS later,
               next_retry_at <= NOW() + interval '20 seconds' AS soon
        FROM hook_outbox WHERE hook_outbox_id = %s
        """,
        (job_id,),
    )
    return await cur.fetchone()


async def _due_now(db_conn, job_id: str) -> None:
    await db_conn.execute(
        "UPDATE hook_outbox SET next_retry_at = NOW() WHERE hook_outbox_id = %s",
        (job_id,),
    )


async def _claimed() -> dict:
    from src.server.database.runs import outbox

    return {str(r["hook_outbox_id"]): r for r in await outbox.claim_outbox_jobs(limit=50)}


async def _look(job_id: str) -> None:
    """One pass of this build's drainer over the job, which must be due."""
    from src.server.services.hook_outbox import HookOutboxDrainer

    job = (await _claimed())[job_id]
    await HookOutboxDrainer()._execute(job)


async def _newer_build_live(db_conn, seconds_ago: int = 0) -> None:
    await db_conn.execute(
        """
        INSERT INTO hook_executor_presence (hook_type, seen_at)
        VALUES (%s, NOW() - make_interval(secs => %s))
        ON CONFLICT (hook_type) DO UPDATE SET seen_at = EXCLUDED.seen_at
        """,
        (NEWER_TYPE, seconds_ago),
    )


async def test_it_waits_for_a_live_build_that_runs_it_without_spending_attempts(
    thread, db_conn
):
    from src.server.ports import outbox as outbox_port

    payload = {"note": "kept", "due_at": "2026-12-11T00:00:00+00:00"}
    job_id = await _enqueue(db_conn, thread, NEWER_TYPE, payload)
    behind = await _enqueue(db_conn, thread, "burst_release", {})
    await _newer_build_live(db_conn)

    for look in range(1, outbox_port.MAX_ATTEMPTS + 3):
        await _look(job_id)
        row = await _row(db_conn, job_id)
        assert row["status"] == "pending"
        assert row["attempts"] == look
        assert row["payload"]["waited"] == look
        assert row["later"] and row["soon"]
        # This build cannot tell what the newer one's keys mean: they stay.
        assert row["payload"]["note"] == "kept"
        assert row["payload"]["due_at"] == payload["due_at"]
        # Its chain keeps its order behind it meanwhile.
        assert behind not in await _claimed()
        await _due_now(db_conn, job_id)

    # The newer build's drainer takes it.
    ran = AsyncMock()
    with patch.dict(outbox_port._EXECUTORS, {NEWER_TYPE: ran}):
        await _look(job_id)
    ran.assert_awaited_once()
    assert (await _row(db_conn, job_id))["status"] == "done"
    assert behind in await _claimed()


@pytest.mark.parametrize("last_seen", [None, 600], ids=["never", "gone"])
async def test_with_no_live_build_that_runs_it_it_goes_dead_at_once(
    thread, db_conn, last_seen
):
    from src.server.ports import outbox as outbox_port

    if last_seen is not None:
        await _newer_build_live(db_conn, seconds_ago=last_seen)
    job_id = await _enqueue(db_conn, thread, NEWER_TYPE, {})

    for spent in range(1, outbox_port.MAX_ATTEMPTS + 1):
        await _look(job_id)
        row = await _row(db_conn, job_id)
        assert "waited" not in row["payload"]
        assert row["attempts"] == spent
        if spent < outbox_port.MAX_ATTEMPTS:
            assert row["status"] == "pending"
            await _due_now(db_conn, job_id)
    assert row["status"] == "dead"


async def test_a_stale_owner_cannot_hand_back_a_live_claim(thread, db_conn):
    from src.server.database.runs import outbox

    job_id = await _enqueue(db_conn, thread, NEWER_TYPE, {})
    await _newer_build_live(db_conn)
    claimed = (await _claimed())[job_id]

    assert not await outbox.hand_back_unknown_type(
        job_id, attempts=claimed["attempts"] - 1, retry_seconds=5, live_seconds=90
    )
    row = await _row(db_conn, job_id)
    assert row["status"] == "claimed" and "waited" not in row["payload"]


async def test_a_drainer_records_the_types_it_runs(thread, db_conn):
    from src.server.database.runs import outbox

    await outbox.record_executor_presence(["push", NEWER_TYPE])
    await db_conn.execute(
        "UPDATE hook_executor_presence SET seen_at = NOW() - interval '1 hour'"
    )
    await outbox.record_executor_presence([NEWER_TYPE, "push", "push"])

    cur = await db_conn.execute(
        """
        SELECT hook_type, seen_at > NOW() - interval '1 minute' AS fresh
        FROM hook_executor_presence ORDER BY hook_type
        """
    )
    assert [(r["hook_type"], r["fresh"]) for r in await cur.fetchall()] == [
        (NEWER_TYPE, True),
        ("push", True),
    ]
