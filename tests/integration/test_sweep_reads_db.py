"""What the background sweeps read, against real PostgreSQL.

They run for as long as the server does, some ahead of queued work, so what
one reads must follow what it looks for, not how much history is kept.
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest
import pytest_asyncio

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

#: History rows kept, none of which any sweep here is looking for.
KEPT = 5000
#: Rows a sweep may read when it is looking for a handful.
FEW = 100


@pytest_asyncio.fixture(loop_scope="session")
async def reads(seed_workspace, patched_get_db_connection, monkeypatch):
    """Runs a sweep's function and returns its result with the rows it read
    of ``table``, from the counts Postgres keeps for the transaction."""
    from src.server.database import pool

    @asynccontextmanager
    async def _counting(conn=None):
        yield counting

    async def _read(table: str) -> int:
        cur = await counting.execute(
            "SELECT seq_tup_read + COALESCE(idx_tup_fetch, 0) AS n"
            " FROM pg_stat_xact_user_tables WHERE relname = %s",
            (table,),
        )
        return (await cur.fetchone())["n"]

    async def run(table: str, sweep):
        async with counting.transaction():
            before = await _read(table)
            result = await sweep()
            return result, await _read(table) - before

    async with patched_get_db_connection() as counting:
        run.conn = counting
        run.workspace_id = seed_workspace["workspace_id"]
        with monkeypatch.context() as patched:
            patched.setattr(pool, "get_db_connection", _counting)
            yield run


async def _threads(conn, workspace_id, count: int) -> list[str]:
    """Their ids, in the order the search sweep pages them."""
    cur = await conn.execute(
        "INSERT INTO conversation_threads"
        " (conversation_thread_id, workspace_id, current_status, thread_index)"
        " SELECT gen_random_uuid(), %s, 'completed', n FROM generate_series(1, %s) n"
        " RETURNING conversation_thread_id::text AS id",
        (workspace_id, count),
    )
    return sorted((r["id"] for r in await cur.fetchall()), reverse=True)


async def _job(conn, thread: str, hook_type: str, status: str, *, age: timedelta,
               attempts: int = 5, parked: bool = False) -> str:
    cur = await conn.execute(
        "INSERT INTO hook_outbox (conversation_thread_id, hook_type, ordering_key,"
        " idempotency_key, status, attempts, next_retry_at, created_at, completed_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, CASE WHEN %s THEN 'infinity'::timestamptz END,"
        " NOW() - %s, CASE WHEN %s IN ('done', 'dead') THEN NOW() - %s END)"
        " RETURNING hook_outbox_id::text AS id",
        (thread, hook_type, thread, uuid.uuid4().hex, status, attempts, parked, age, status, age),
    )
    return (await cur.fetchone())["id"]


@pytest_asyncio.fixture(loop_scope="session")
async def outbox(reads):
    """An outbox keeping ``KEPT`` finished jobs, some of them dead."""
    [thread] = await _threads(reads.conn, reads.workspace_id, 1)
    await reads.conn.execute(
        "INSERT INTO hook_outbox (conversation_thread_id, hook_type, idempotency_key,"
        " status, created_at, completed_at)"
        " SELECT %s, 'push', gen_random_uuid()::text,"
        " CASE WHEN n %% 100 = 0 THEN 'dead' ELSE 'done' END,"
        " NOW() - n * interval '1 minute', NOW() - n * interval '1 minute'"
        " FROM generate_series(1, %s) n",
        (thread, KEPT),
    )
    return thread


async def test_reviving_dead_cleanup_reads_no_history(outbox, reads):
    """It runs ahead of every claim, so every queued job waits for it."""
    from src.server.database.runs.outbox import revive_dead_cleanup_jobs

    old = timedelta(minutes=11)
    due = await _job(reads.conn, outbox, "watch_clear", "dead", age=old)
    await _job(reads.conn, outbox, "watch_clear", "dead", age=timedelta(minutes=9))
    await _job(reads.conn, outbox, "watch_clear", "dead", age=old, attempts=150)
    await _job(reads.conn, outbox, "watch_clear", "done", age=old)
    # Out of revivals, so history as well.
    await reads.conn.execute(
        "INSERT INTO hook_outbox (conversation_thread_id, hook_type, idempotency_key,"
        " status, attempts, created_at, completed_at)"
        " SELECT %s, 'watch_clear', gen_random_uuid()::text, 'dead', 150,"
        " NOW() - interval '1 day', NOW() - interval '1 day' FROM generate_series(1, 1000)",
        (outbox,),
    )
    await reads.conn.execute("ANALYZE hook_outbox")

    revived, read = await reads("hook_outbox", revive_dead_cleanup_jobs)

    assert [str(r["hook_outbox_id"]) for r in revived] == [due]
    assert read < FEW


async def test_closing_stale_reports_reads_no_history(outbox, reads):
    from src.server.database.runs.notification_parking import stale_parked_reports

    week = timedelta(days=8)
    head = await _job(reads.conn, outbox, "task_report_back", "pending", age=week, parked=True)
    behind = await _job(reads.conn, outbox, "needs_input_wake", "pending", age=timedelta(days=7.5))
    await _job(reads.conn, outbox, "task_report_back", "pending", age=timedelta(days=6))
    await reads.conn.execute("ANALYZE hook_outbox")

    stale, read = await reads("hook_outbox", stale_parked_reports)

    assert {str(r["hook_outbox_id"]): r["head"] for r in stale} == {head: True, behind: False}
    assert read < FEW
