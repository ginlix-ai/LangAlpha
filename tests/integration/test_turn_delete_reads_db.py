"""What deleting turns reads and leaves behind, against real PostgreSQL.

An edit, a regenerate and a thread's deletion take the subagent runs that hang
off a turn with it, so Postgres looks for them, and must find the turn's own
without reading everyone's.
"""

from __future__ import annotations

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

#: Other threads' subagent tasks, one run each.
KEPT = 2000
#: Turns in the thread under test, one subagent run each.
TURNS = 5


async def _thread(conn, workspace_id, turns: int) -> str:
    """A thread whose every turn ran one subagent."""
    cur = await conn.execute(
        "INSERT INTO conversation_threads"
        " (workspace_id, current_status, thread_index)"
        " VALUES (%s, 'completed', (SELECT COUNT(*) FROM conversation_threads))"
        " RETURNING conversation_thread_id::text AS id",
        (workspace_id,),
    )
    thread = (await cur.fetchone())["id"]
    await conn.execute(
        "WITH turns AS ("
        "  INSERT INTO conversation_responses"
        "   (conversation_thread_id, turn_index, status, created_at)"
        "  SELECT %(t)s, n, 'completed', NOW() FROM generate_series(0, %(n)s - 1) n"
        "  RETURNING conversation_response_id, turn_index"
        "), tasks AS ("
        "  INSERT INTO subagent_tasks (thread_id, task_id, latest_run_id)"
        "  SELECT %(t)s, 'k' || n, gen_random_uuid() FROM generate_series(0, %(n)s - 1) n"
        "  RETURNING task_id, latest_run_id"
        ")"
        " INSERT INTO subagent_runs"
        "  (task_run_id, thread_id, task_id, parent_run_id, launch_tool_call_id, status)"
        " SELECT latest_run_id, %(t)s, task_id, conversation_response_id, 'call', 'completed'"
        " FROM tasks JOIN turns ON task_id = 'k' || turn_index",
        {"t": thread, "n": turns},
    )
    return thread


async def _read(conn) -> int:
    cur = await conn.execute(
        "SELECT SUM(seq_tup_read + COALESCE(idx_tup_fetch, 0))::int AS n"
        " FROM pg_stat_xact_user_tables"
        " WHERE relname IN ('subagent_runs', 'subagent_tasks')"
    )
    return (await cur.fetchone())["n"]


@pytest.mark.parametrize("whole_thread", [False, True])
async def test_deleting_turns_reads_no_other_threads_subagents(
    seed_workspace, patched_get_db_connection, whole_thread
):
    from src.server.database.conversation.threads_write import (
        delete_thread,
        truncate_thread_from_turn,
    )

    workspace_id = seed_workspace["workspace_id"]
    async with patched_get_db_connection() as conn:
        async with conn.transaction():
            # Past the guards that want every run born in progress.
            await conn.execute("SET LOCAL session_replication_role = replica")
            kept = await _thread(conn, workspace_id, KEPT)
            thread = await _thread(conn, workspace_id, TURNS)
        await conn.execute("ANALYZE subagent_runs, subagent_tasks")

        async with conn.transaction():
            before = await _read(conn)
            if whole_thread:
                await delete_thread(thread, conn=conn)
            else:
                await truncate_thread_from_turn(thread, TURNS - 1, conn=conn)
            # The task's pointer to its latest run is checked at commit.
            await conn.execute("SET CONSTRAINTS ALL IMMEDIATE")
            read = await _read(conn) - before

        cur = await conn.execute(
            "SELECT thread_id::text AS id, COUNT(*) AS n FROM subagent_runs GROUP BY 1"
        )
        left = {r["id"]: r["n"] for r in await cur.fetchall()}

    assert left == {kept: KEPT} | ({} if whole_thread else {thread: TURNS - 1})
    assert read < 100


async def test_the_recovery_scan_heals_only_tasks_left_with_no_run(
    seed_workspace, patched_get_db_connection
):
    """A task whose latest run went is put on its newest left, and one with
    none is removed."""
    from src.server.database.runs.subagent_repair import repair_dangling_task_chains

    workspace_id = seed_workspace["workspace_id"]
    async with patched_get_db_connection() as conn:
        async with conn.transaction():
            await conn.execute("SET LOCAL session_replication_role = replica")
            thread = await _thread(conn, workspace_id, KEPT)
            await conn.execute(
                "INSERT INTO subagent_runs"
                " (task_run_id, thread_id, task_id, launch_tool_call_id, status, started_at)"
                " VALUES (gen_random_uuid(), %s, 'k1', 'older', 'completed',"
                "         NOW() - INTERVAL '1 day')",
                (thread,),
            )
            await conn.execute(
                "UPDATE subagent_tasks SET updated_at = NOW() - INTERVAL '1 hour'"
            )
        # The cascade an edit sets off, for a task with an older run and one without.
        await conn.execute(
            "DELETE FROM conversation_responses"
            " WHERE conversation_thread_id = %s AND turn_index IN (1, 2)",
            (thread,),
        )

    healed = await repair_dangling_task_chains()

    async with patched_get_db_connection() as conn:
        cur = await conn.execute(
            "SELECT t.task_id, r.launch_tool_call_id AS call FROM subagent_tasks t"
            " LEFT JOIN subagent_runs r ON r.task_run_id = t.latest_run_id"
            " WHERE t.task_id IN ('k0', 'k1', 'k2') ORDER BY 1"
        )
        left = [(r["task_id"], r["call"]) for r in await cur.fetchall()]

    assert healed == {"rewound": 1, "deleted": 1}
    assert left == [("k0", "call"), ("k1", "older")]
