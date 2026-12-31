"""The exported token and credit totals against ``conversation_usages``, on a
real Postgres.

Every worker reports the whole table, but reads a row's JSON only while the row
is new. Each test reads as one worker does, export after export.
"""

import uuid
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from src.observability import db_callbacks
from src.server.database.conversation import create_usage_record

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

_DAY = timedelta(days=1)


@pytest.fixture
def new_worker(monkeypatch, test_db_uri):
    """Starts a worker's counters over: nothing remembered, no connection."""
    connections = []

    def connect():
        connections.append(psycopg.connect(test_db_uri, autocommit=True))
        return connections[-1]

    def start():
        monkeypatch.setattr(db_callbacks, "_conn", None)
        for name in ("_llm_tokens", "_credits"):
            if total := getattr(db_callbacks, name, None):
                monkeypatch.setattr(db_callbacks, name, type(total)(total._query))

    monkeypatch.setattr(db_callbacks, "_connect", connect)
    start()
    yield start
    for conn in connections:
        conn.close()


async def _write(conn, age=timedelta(0), *, model="m", tokens=100, credits=1.5, is_byok=False):
    await create_usage_record(
        {
            "conversation_usage_id": str(uuid.uuid4()),
            "conversation_response_id": str(uuid.uuid4()),
            "user_id": "user-1",
            "conversation_thread_id": str(uuid.uuid4()),
            "workspace_id": str(uuid.uuid4()),
            "token_usage": {
                "by_model": {
                    model: {"input_tokens": tokens, "cached_tokens": tokens // 4, "output_tokens": 7}
                }
            },
            "token_credits": credits,
            "infrastructure_credits": 0.25,
            "total_credits": credits + 0.25,
            "is_byok": is_byok,
            "created_at": datetime.now(timezone.utc) - age,
        },
        conn=conn,
    )


def _export() -> dict:
    seen = [*db_callbacks.llm_tokens_observe(None), *db_callbacks.credits_observe(None)]
    return {tuple(sorted(o.attributes.items())): o.value for o in seen}


def _series(rows: int, *, model="m", billing="platform", tokens=100, credits=1.5) -> dict:
    """What ``rows`` equal rows export as: every name and label of a series."""
    cached = tokens // 4
    return {
        tuple(sorted({"model": model, "billing_type": billing, "kind": kind}.items())): n * rows
        for kind, n in (("input", tokens - cached), ("cached", cached), ("output", 7))
    } | {
        (("billing_type", billing), ("kind", "token")): credits * rows,
        (("billing_type", billing), ("kind", "infrastructure")): 0.25 * rows,
    }


async def test_every_export_and_every_worker_reports_the_whole_table(
    test_db_pool, cleanup_tables, new_worker
):
    async with test_db_pool.connection() as conn:
        await _write(conn, _DAY)
        await _write(conn)
        await _write(conn, model="own", is_byok=True, tokens=40)
    own = _series(1, model="own", billing="byok", tokens=40)
    assert _export() == _series(2) | own

    async with test_db_pool.connection() as conn:
        await _write(conn)
    assert _export() == _series(3) | own
    assert _export() == _series(3) | own

    new_worker()
    assert _export() == _series(3) | own


async def test_an_export_after_the_first_does_not_read_old_rows(
    test_db_pool, cleanup_tables, new_worker
):
    async with test_db_pool.connection() as conn:
        await _write(conn, _DAY)
    assert _export() == _series(1)

    # Only a read of the old row could see this.
    async with test_db_pool.connection() as conn:
        await conn.execute("UPDATE conversation_usages SET token_usage = '{}', token_credits = 0")
    assert _export() == _series(1)


async def test_a_worker_sums_the_whole_table_anew_once_a_day(
    test_db_pool, cleanup_tables, new_worker, monkeypatch
):
    async with test_db_pool.connection() as conn:
        await _write(conn, _DAY)
        await _write(conn)
        assert _export() == _series(2)
        # As a commit later than the window leaves it.
        await _write(conn, _DAY)
        assert _export() == _series(2)

        with monkeypatch.context() as a_day_on:
            a_day_on.setattr(db_callbacks, "_RESUM_S", 0)
            assert _export() == _series(3)
        assert _export() == _series(3)
        await _write(conn)
        assert _export() == _series(4)


async def test_a_row_is_counted_once_as_it_ages(
    test_db_pool, cleanup_tables, new_worker, monkeypatch
):
    async with test_db_pool.connection() as conn:
        await _write(conn)
    assert _export() == _series(1)

    # The row is now older than the window: added for good, then left alone.
    monkeypatch.setattr(db_callbacks, "_COMMIT_WINDOW", timedelta(0))
    assert _export() == _series(1)
    # A longer window stands in for a clock set back.
    monkeypatch.setattr(db_callbacks, "_COMMIT_WINDOW", timedelta(days=2))
    assert _export() == _series(1)


async def test_a_row_that_commits_late_counts_and_a_rolled_back_one_never_does(
    test_db_pool, cleanup_tables, new_worker
):
    async with test_db_pool.connection() as late, test_db_pool.connection() as conn:
        async with late.transaction():
            await _write(late, timedelta(minutes=1))
            await _write(conn)
            assert _export() == _series(1)
        assert _export() == _series(2)

        async with late.transaction(force_rollback=True):
            await _write(late)
            assert _export() == _series(2)
        assert _export() == _series(2)


@pytest.mark.parametrize("exports_before", [0, 1])
async def test_a_connection_killed_during_an_export_loses_no_rows(
    test_db_pool, cleanup_tables, new_worker, exports_before
):
    async with test_db_pool.connection() as conn:
        await _write(conn, _DAY)
        for _ in range(exports_before):
            assert _export() == _series(1)
        await _write(conn)

        for total in (db_callbacks._llm_tokens, db_callbacks._credits):
            pid = db_callbacks._get_conn().info.backend_pid
            query = total._query
            total._query = query.replace("WHERE", f"WHERE pg_terminate_backend({pid}) AND")
            assert set(_export()) < set(_series(1))
            total._query = query
    assert _export() == _series(2)
