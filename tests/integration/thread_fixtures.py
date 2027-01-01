"""Database helpers for shared and private thread tests."""

import uuid
from contextlib import asynccontextmanager

from psycopg.rows import dict_row, tuple_row

MAYA, LEE, NATE = "pt-maya", "pt-lee", "pt-nate"
HOLDER = "shared-00000000-0000-4000-8000-0000000000cc"


def app_rows(monkeypatch):
    """Hand the caller tuple rows by default, as the app's pool does; the test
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


async def start_agent_run(thread) -> str:
    """Start an agent run on ``thread`` as its user, and return the run's id."""
    from src.server.database.runs.lifecycle import start_run

    run_id = str(uuid.uuid4())
    await start_run(
        run_id=run_id,
        thread_id=thread.id,
        request_key=str(uuid.uuid4()),
        metadata={"msg_type": "agent", "user_id": thread.user_id},
    )
    return run_id


async def seed_shared_threads(conn) -> dict[str, str]:
    ws = uuid.uuid4()
    private, shared = uuid.uuid4(), uuid.uuid4()
    async with conn.cursor() as cur:
        for uid in (MAYA, LEE, NATE):
            await cur.execute("INSERT INTO users (user_id) VALUES (%s)", (uid,))
        await cur.execute(
            "INSERT INTO users (user_id, auth_provider) VALUES (%s, 'shared_workspace')",
            (HOLDER,),
        )
        await cur.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status) VALUES (%s, %s, 'Desk', 'running')",
            (ws, HOLDER),
        )
        await cur.execute(
            "INSERT INTO shared_workspaces (workspace_id, holder_id, org_id, created_by, share_out)"
            " VALUES (%s, %s, 'org', %s, 'members')",
            (ws, HOLDER, MAYA),
        )
        for uid, role in ((MAYA, "manager"), (LEE, "member"), (NATE, "manager")):
            await cur.execute(
                "INSERT INTO shared_workspace_members (workspace_id, user_id, role, added_by, added_at)"
                " VALUES (%s, %s, %s, %s, NOW() - INTERVAL '2 hours')",
                (ws, uid, role, MAYA),
            )
        await cur.execute(
            "INSERT INTO conversation_threads"
            " (conversation_thread_id, workspace_id, current_status, thread_index, title, created_by)"
            " VALUES (%s, %s, 'completed', 0, 'Orchid takeover memo', %s)",
            (private, ws, MAYA),
        )
        await cur.execute(
            "INSERT INTO conversation_threads"
            " (conversation_thread_id, workspace_id, current_status, thread_index, title, created_by,"
            "  workspace_shared_at, workspace_shared_by)"
            " VALUES (%s, %s, 'completed', 1, 'Orchid supply chain', %s, NOW(), %s)",
            (shared, ws, MAYA, MAYA),
        )
    return {"ws": str(ws), "private": str(private), "shared": str(shared)}
