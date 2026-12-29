"""What the background sweeps read, against real PostgreSQL.

They run for as long as the server does, some ahead of queued work, so what
one reads must follow what it looks for, not how much history is kept.
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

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


async def _turn(conn, thread: str, index: int, *, settled: datetime, indexed: bool,
                status: str = "completed") -> None:
    cur = await conn.execute(
        "INSERT INTO conversation_responses (conversation_thread_id, turn_index, status,"
        " created_at) VALUES (%s, %s, 'in_progress', NOW()) RETURNING conversation_response_id AS id",
        (thread, index),
    )
    run = (await cur.fetchone())["id"]
    await conn.execute(
        "UPDATE conversation_responses SET status = %s, usage_settled_at = %s"
        " WHERE conversation_response_id = %s",
        (status, settled, run),
    )
    if indexed:
        await conn.execute(
            "INSERT INTO thread_search_turns (conversation_thread_id, turn_index,"
            " conversation_response_id, attempt_no, user_text, answer_text, turn_at,"
            " read_at, words_read_at) VALUES (%s, %s, %s, 1, '', '', %s, %s, %s)",
            (thread, index, run, settled, settled, settled),
        )


async def test_the_search_sweep_finds_its_windows_stale_turns_a_page_at_a_time(reads):
    from src.server.database.search.index import stale_turns_since

    conn = reads.conn
    now = datetime.now(UTC)
    first, second, third, indexed, early = await _threads(conn, reads.workspace_id, 5)
    for thread, index in ((first, 1), (first, 0), (second, 0), (third, 0)):
        await _turn(conn, thread, index, settled=now, indexed=False)
    await _turn(conn, second, 1, settled=now, indexed=True)
    await _turn(conn, indexed, 0, settled=now, indexed=True)
    await _turn(conn, early, 0, settled=now - timedelta(hours=2), indexed=False)
    since = now - timedelta(hours=1)

    page = await stale_turns_since(since, limit=2)
    rest = await stale_turns_since(since, limit=2, after=page[-1].thread_id)

    assert [(t.thread_id, list(t.turns)) for t in page] == [(first, [0, 1]), (second, [0])]
    assert [(t.thread_id, list(t.turns)) for t in rest] == [(third, [0])]

    await conn.execute("UPDATE workspaces SET status = 'deleted'")
    assert await stale_turns_since(since, limit=2) == []


async def test_the_search_sweep_goes_through_its_window_alone(reads, monkeypatch):
    """Nothing is stale on most passes, so a plan that takes the first few
    stale threads in thread order looks through every thread there is. Which
    one the planner picks depends on its statistics, too many rows for a
    test to seed, so this holds that it has no choice: what the statement
    goes through is the window's runs, all else looked up for each."""
    from src.server.database import pool
    from src.server.database.search.index import stale_turns_since

    sent = {}

    class _Recording:
        @asynccontextmanager
        async def cursor(self, **kwargs):
            yield self

        async def execute(self, sql, params=None):
            sent.update(sql=sql, params=params)

        async def fetchall(self):
            return []

    @asynccontextmanager
    async def _recording_connection(conn=None):
        yield _Recording()

    monkeypatch.setattr(pool, "get_db_connection", _recording_connection)
    await stale_turns_since(datetime.now(UTC), limit=10)

    cur = await reads.conn.execute("EXPLAIN (FORMAT JSON) " + sent["sql"], sent["params"])
    [limit] = (await cur.fetchone())["QUERY PLAN"]
    window, join = limit["Plan"]["Plans"]
    driven_by, _looked_up = join["Plans"]
    assert _tables(window) == {"conversation_responses"}
    assert _tables(driven_by) == set()  # The window alone, held in memory.


def _tables(node: dict) -> set[str]:
    return {node.get("Relation Name")} - {None} | {
        table for child in node.get("Plans", []) for table in _tables(child)
    }


async def test_the_search_sweep_stops_at_a_full_page(reads):
    """After the index was down everything in the window is stale, and every
    page would look through all of it again."""
    from src.server.database.search.index import stale_turns_since

    conn = reads.conn
    now = datetime.now(UTC)
    threads = await _threads(conn, reads.workspace_id, 300)
    for thread in threads:
        await _turn(conn, thread, 0, settled=now, indexed=False)
    await conn.execute("ANALYZE conversation_threads, conversation_responses")

    async def first_page():
        # Which only so small a table invites.
        await conn.execute("SET LOCAL enable_seqscan = off")
        return await stale_turns_since(now - timedelta(hours=1), limit=2)

    page, read = await reads("conversation_threads", first_page)

    assert [t.thread_id for t in page] == threads[:2]
    assert read < FEW
