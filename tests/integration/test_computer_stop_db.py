"""What a removal stops on a computer, read from the ledgers on Postgres: a
turn, a subagent run and a command there, and nothing on another computer."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest

from src.server.database import computer_cli_tokens, computer_data_tokens
from src.server.database import workspace as workspaces
from src.server.database.claude_code_hosted import CLI_COMPUTER
from src.server.database.computer import (
    create_computer,
    get_computer,
    get_computer_for_workspace,
    get_computers_by_status,
    list_computers_behind_toolset,
    stamp_running_computer,
)
from src.server.database.conversation.threads_write import create_thread
from src.server.database.home_workspace import STAND_IN_COMPUTER
from src.server.database.runs import command_runs
from src.server.database.user import delete_user_preferences, upsert_user_preferences
from src.server.database.workspace_folders import (
    computer_command_running,
    computer_run_in_progress,
)
from src.server.services.runs import computer_stop
from tests.integration.test_home_follow_ups_db import _manager

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


async def _computer(user_id, name, *, primary=False) -> str:
    row = await create_computer(
        user_id, kind="docker", name=name, is_primary=primary, status="running",
        provider_ref=f"stop-{uuid.uuid4()}",
    )
    return str(row["computer_id"])


async def _workspace(user_id, name, computer_id) -> str:
    row = await workspaces.create_workspace_on_computer(user_id, name, computer_id)
    return str(row["workspace_id"])


async def _turn(connection, user_id, workspace_id, title) -> tuple[str, str]:
    thread_id, run_id = str(uuid.uuid4()), str(uuid.uuid4())
    await create_thread(thread_id, workspace_id, "in_progress", title=title)
    async with connection() as conn:
        await conn.execute(
            "INSERT INTO conversation_responses (conversation_response_id,"
            " conversation_thread_id, turn_index, status, user_id, created_at)"
            " VALUES (%s, %s, 0, 'in_progress', %s, NOW())",
            (run_id, thread_id, user_id),
        )
    return thread_id, run_id


async def _task(connection, user_id, thread_id) -> str:
    async with connection() as conn:
        await conn.execute(
            "INSERT INTO subagent_tasks (thread_id, task_id) VALUES (%s, 'k1')", (thread_id,)
        )
        cur = await conn.execute(
            "INSERT INTO subagent_runs (thread_id, task_id, status, user_id)"
            " VALUES (%s, 'k1', 'in_progress', %s) RETURNING task_run_id::text AS id",
            (thread_id, user_id),
        )
        row = await cur.fetchone()
    return row["id"] if isinstance(row, dict) else row[0]


async def _command(user_id, thread_id, workspace_id, computer_id) -> str:
    command_id = "bg-" + uuid.uuid4().hex[:12]
    await command_runs.record_handoff(
        command_id=command_id, thread_id=thread_id, user_id=user_id,
        workspace_id=workspace_id, computer_id=computer_id, run_id=None,
        tool_call_id="toolu_1", tool="Bash", description="", command_preview="sleep 999",
        log_path="l",
        job_ref={"command_id": command_id, "state_dir": "/s", "log_path": "/l",
                 "trace_path": "/t", "log_relpath": "l"},
        started_at=datetime.now(UTC),
    )
    return command_id


async def test_a_stop_ends_the_computers_work_and_lets_it_go(seed_user, patched_get_db_connection):
    connection = patched_get_db_connection
    user_id = seed_user["user_id"]
    primary = await _computer(user_id, "Primary", primary=True)
    doomed = await _computer(user_id, "Doomed")
    workspace_id = await _workspace(user_id, "Research", doomed)
    elsewhere = await _workspace(user_id, "Elsewhere", primary)
    thread_id, run_id = await _turn(connection, user_id, workspace_id, "Deep dive")
    task_run_id = await _task(connection, user_id, thread_id)
    command_id = await _command(user_id, thread_id, workspace_id, doomed)
    await _turn(connection, user_id, elsewhere, "Keep going")

    assert await computer_stop.running_threads(doomed, user_id) == [
        {"thread_id": thread_id, "title": "Deep dive"}
    ]
    # Another person's work is there to stop, but not theirs to know which it is.
    assert await computer_stop.running_threads(doomed, "someone-else") == [
        {"thread_id": None, "title": None}
    ]

    manager = _manager()
    row = await get_computer(doomed)
    assert await manager.removal_refusal(row, [workspace_id]) == "busy"
    assert await manager.removal_refusal(row, [workspace_id], stopping_work=True) is None
    assert await manager.removal_refusal(row, [], stopping_work=True) == "has_workspaces"

    async def cancel_turn(_thread, run, *, by):
        assert by == "agent"
        async with connection() as conn:
            await conn.execute(
                "UPDATE conversation_responses SET status = 'cancelled'"
                " WHERE conversation_response_id = %s", (run,),
            )

    async def cancel_task(_thread, _task_id, *, task_run_id):
        async with connection() as conn:
            await conn.execute(
                "UPDATE subagent_runs SET status = 'cancelled' WHERE task_run_id = %s",
                (task_run_id,),
            )

    async def stop_command(_thread, command, *, by):
        await command_runs.finalize(
            {"command_id": command, "stopped_by": None}, command_runs.Outcome("stopped")
        )

    turns = AsyncMock(side_effect=cancel_turn)
    tasks = AsyncMock(side_effect=cancel_task)
    commands = AsyncMock(side_effect=stop_command)
    with (
        patch("src.server.services.cancel_dispatch.cancel_workflow", turns),
        patch("src.server.services.cancel_dispatch.cancel_subagent_task", tasks),
        patch("src.server.services.commands.control.stop_thread_command", commands),
    ):
        assert await computer_stop.stop_work_on_computer(doomed) is True

    turns.assert_awaited_once_with(thread_id, run_id, by="agent")
    tasks.assert_awaited_once_with(thread_id, "k1", task_run_id=task_run_id)
    commands.assert_awaited_once_with(thread_id, command_id, by="user")
    async with connection() as conn:
        assert not await computer_run_in_progress(conn, doomed)
        assert not await computer_command_running(conn, doomed)
        assert await computer_run_in_progress(conn, primary)
    assert await manager.removal_refusal(row, [workspace_id]) is None


async def test_work_that_will_not_end_is_left_to_the_removals_own_check(
    seed_user, patched_get_db_connection
):
    user_id = seed_user["user_id"]
    computer = await _computer(user_id, "Primary", primary=True)
    workspace_id = await _workspace(user_id, "Research", computer)
    await _turn(patched_get_db_connection, user_id, workspace_id, "Stuck")

    stop = AsyncMock(side_effect=RuntimeError("no worker"))
    with (
        patch("src.server.services.cancel_dispatch.cancel_workflow", stop),
        patch.object(computer_stop, "STOP_WAIT_S", 1.2),
    ):
        assert await computer_stop.stop_work_on_computer(computer) is False
    stop.assert_awaited_once()


@pytest.mark.parametrize("key", [CLI_COMPUTER, STAND_IN_COMPUTER])
async def test_what_a_computer_runs_for_a_workspace_elsewhere_is_named_and_stopped(
    seed_user, patched_get_db_connection, key
):
    """It holds the computer as busy, though nothing it does is in a folder there."""
    connection = patched_get_db_connection
    user_id = seed_user["user_id"]
    primary = await _computer(user_id, "Primary", primary=True)
    host = await _computer(user_id, "Mac")
    workspace_id = await _workspace(user_id, "Research", primary)
    turn_thread, run_id = await _turn(connection, user_id, workspace_id, "Turn there")
    task_thread, done_id = await _turn(connection, user_id, workspace_id, "Task there")
    task_run_id = await _task(connection, user_id, task_thread)
    async with connection() as conn:
        await conn.execute(
            "UPDATE conversation_responses SET metadata = jsonb_build_object(%s::text, %s::text)"
            " WHERE conversation_response_id = %s", (key, host, run_id),
        )
        await conn.execute(
            "UPDATE conversation_responses SET status = 'completed'"
            " WHERE conversation_response_id = %s", (done_id,),
        )
        await conn.execute(
            "UPDATE subagent_runs SET replay_facts = jsonb_build_object(%s::text, %s::text)"
            " WHERE task_run_id = %s", (key, host, task_run_id),
        )
        assert not await computer_run_in_progress(conn, host)

    manager, row = _manager(), await get_computer(host)
    assert await manager.removal_refusal(row, []) == "busy"
    assert await manager.removal_refusal(row, [], stopping_work=True) is None
    named = await computer_stop.running_threads(host, user_id)
    assert {t["thread_id"]: t["title"] for t in named} == {
        turn_thread: "Turn there", task_thread: "Task there"
    }
    turns, tasks = AsyncMock(), AsyncMock()
    with (
        patch("src.server.services.cancel_dispatch.cancel_workflow", turns),
        patch("src.server.services.cancel_dispatch.cancel_subagent_task", tasks),
        patch.object(computer_stop, "STOP_WAIT_S", 0.3),
    ):
        await computer_stop.stop_work_on_computer(host)
    turns.assert_awaited_once_with(turn_thread, run_id, by="agent")
    tasks.assert_awaited_once_with(task_thread, "k1", task_run_id=task_run_id)


async def test_every_read_the_idle_rule_judges_carries_the_owners_readiness(
    seed_user, patched_get_db_connection
):
    """A read without it would stop a Ready owner's computer at the default."""
    user_id = seed_user["user_id"]
    computer_id = await _computer(user_id, "Ready", primary=True)
    workspace_id = await _workspace(user_id, "Research", computer_id)
    async with patched_get_db_connection() as conn:
        await conn.execute(
            "INSERT INTO computer_data_tokens (computer_id, user_id, updated_at)"
            " VALUES (%s, %s, NOW() - INTERVAL '1 day')", (computer_id, user_id),
        )
        await conn.execute(
            "INSERT INTO computer_cli_tokens"
            " (computer_id, user_id, token_sha256, expires_at, updated_at)"
            " VALUES (%s, %s, 'x', NOW(), NOW() - INTERVAL '1 day')", (computer_id, user_id),
        )

    async def readings() -> set:
        async with patched_get_db_connection() as conn:
            for table in ("computer_data_tokens", "computer_cli_tokens"):
                await conn.execute(f"UPDATE {table} SET attempted_at = NULL")
        due = dict(refresh_below=timedelta(hours=1), retry_after=timedelta(minutes=5), limit=50)
        rows = [
            await get_computer(computer_id),
            await get_computer_for_workspace(workspace_id),
            await computer_data_tokens.load_in_service(computer_id),
        ]
        for many in (
            await get_computers_by_status("running"),
            await list_computers_behind_toolset("t", ["docker"], limit=50),
            await computer_data_tokens.claim_due(**due),
            await computer_cli_tokens.claim_due(settling=timedelta(minutes=1), **due),
        ):
            rows.append(next(r for r in many if str(r["computer_id"]) == computer_id))
        return {row["readiness"] for row in rows}

    assert await readings() == {None}
    await upsert_user_preferences(
        user_id=user_id, other_preference={"computer_readiness": "ready"}
    )
    assert await readings() == {"ready"}
    # A reset of the investing profile is not about computers.
    await delete_user_preferences(user_id)
    assert await readings() == {"ready"}


@pytest.mark.parametrize(("other_writes", "running"), [("last_activity_at = NOW()", True), ("status = 'stopping'", False)])
async def test_a_use_that_waited_on_another_worker_reads_what_that_one_left(
    seed_user, patched_get_db_connection, other_writes, running
):
    """Two workers use a computer at once, or one stops it: the second write
    waits for the first, then finds nothing to do. Only a stop may read as one,
    or a healthy session is dropped."""
    computer_id = await _computer(seed_user["user_id"], "Busy", primary=True)
    async with patched_get_db_connection() as other:
        async with other.transaction():
            await other.execute(
                f"UPDATE computers SET {other_writes}, attended_at = NOW() WHERE computer_id = %s",
                (computer_id,),
            )
            waiting = asyncio.create_task(stamp_running_computer(computer_id, cooldown=True))
            # Held by this transaction, not merely unfinished.
            async with asyncio.timeout(10):
                while not await (await other.execute(
                    "SELECT 1 FROM pg_locks WHERE NOT granted"
                    " AND pg_backend_pid() = ANY(pg_blocking_pids(pid))"
                )).fetchone():
                    await asyncio.sleep(0.02)
    assert await waiting is running
