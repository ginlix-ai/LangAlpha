"""The run fence presence lock against a real Postgres: the session's own
settings, who a refusal names, and a session the server ends taken again.

Needs only a database (``TEST_DB_*``); skipped when none answers."""

from __future__ import annotations

import asyncio
import os

import psycopg
import pytest
import pytest_asyncio

from src.server.services.runs import fence_presence

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


def _uri() -> str:
    host = os.getenv("TEST_DB_HOST", "localhost")
    port = os.getenv("TEST_DB_PORT", "5432")
    name = os.getenv("TEST_DB_NAME", "langalpha_test")
    user = os.getenv("TEST_DB_USER", "postgres")
    password = os.getenv("TEST_DB_PASSWORD", "postgres")
    sslmode = os.getenv("TEST_DB_SSLMODE", "prefer")
    return f"postgresql://{user}:{password}@{host}:{port}/{name}?sslmode={sslmode}"


@pytest.fixture(scope="module")
def database() -> str:
    """The test database's URI, asked once for the module, briefly."""
    try:
        psycopg.connect(_uri(), connect_timeout=2).close()
    except psycopg.Error as e:
        pytest.skip(f"no test database: {e}")
    return _uri()


@pytest_asyncio.fixture
async def presence(database, monkeypatch):
    monkeypatch.setattr(fence_presence, "get_db_connection_string", lambda: database)
    monkeypatch.setattr(fence_presence, "CLAIM_WAIT_S", 0)
    yield fence_presence
    await fence_presence.release()


async def test_the_session_names_its_process_and_gives_up_a_lost_holder_quickly(presence):
    conn = await presence._connect()
    try:
        cur = await conn.execute(
            "SELECT current_setting('application_name'), current_setting('tcp_keepalives_idle'), "
            "current_setting('tcp_keepalives_interval'), current_setting('tcp_keepalives_count'), "
            "current_setting('tcp_user_timeout'), current_setting('client_connection_check_interval'), "
            "current_setting('idle_session_timeout')"
        )
        name, idle, interval, count, user_timeout, check, idle_session = await cur.fetchone()
        over_tcp = not conn.info.host.startswith("/")
    finally:
        await conn.close()
    assert name == presence.application_name() and f"pid {os.getpid()}" in name
    # The server's end gives a lost holder up within DEAD_PEER_S; Postgres
    # reports 0 for these on a Unix socket, which has no TCP to probe.
    if over_tcp:
        assert (idle, interval, count) == ("5", "5", "3")
        assert user_timeout == str(presence.DEAD_PEER_S * 1000)
    assert check == "5s" and idle_session == "0"


async def test_a_refused_start_names_the_holding_process(presence, monkeypatch):
    await presence.claim(fenced=False)
    holder = presence.application_name()
    held, presence._conn, presence._watch = (presence._conn, presence._watch), None, None
    monkeypatch.setattr(presence, "_RUN_TOKEN", "second")
    try:
        with pytest.raises(presence.FencePresenceRefused) as refused:
            await presence.claim(fenced=True)
        assert f"Held by {holder} from " in str(refused.value)
        assert "(unfenced)" in str(refused.value)
    finally:
        presence._conn, presence._watch = held


async def test_a_session_the_server_ends_is_taken_again_at_once(presence, database, monkeypatch):
    stopped: list[str] = []

    async def stop_serving(hazard):
        stopped.append(hazard)

    monkeypatch.setattr(presence, "_stop_serving", stop_serving)
    await presence.claim(fenced=False)
    first = presence._conn
    pid = first.info.backend_pid
    async with await psycopg.AsyncConnection.connect(database, autocommit=True) as admin:
        await admin.execute("SELECT pg_terminate_backend(%s)", (pid,))
        for _ in range(50):
            await asyncio.sleep(0.1)
            if presence._conn is not first:
                break
        assert presence._conn is not first and not presence._conn.closed
        cur = await admin.execute(
            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted "
            "AND pid = %s AND mode = 'ExclusiveLock'",
            (presence._conn.info.backend_pid,),
        )
        assert (await cur.fetchone())[0] == 1
    assert stopped == []


async def test_a_fence_session_has_the_server_give_up_a_vanished_owner_in_minutes(database):
    from src.server.services import writer_guard

    pool = await writer_guard.open_writer_pool(database)
    try:
        async with pool.connection() as conn:
            cur = await conn.execute(
                "SELECT current_setting('tcp_keepalives_idle')::int, "
                "current_setting('tcp_keepalives_interval')::int, "
                "current_setting('tcp_keepalives_count')::int"
            )
            idle, interval, count = await cur.fetchone()
            over_tcp = not conn.info.host.startswith("/")
    finally:
        await writer_guard.close_writer_pool()
    if not over_tcp:
        pytest.skip("a Unix socket has no TCP to probe; Postgres reports 0 for these")
    assert idle + interval * count <= 120
    assert (idle, interval, count) == (
        writer_guard.KEEPALIVE_IDLE_S,
        writer_guard.KEEPALIVE_INTERVAL_S,
        writer_guard.KEEPALIVE_COUNT,
    )
