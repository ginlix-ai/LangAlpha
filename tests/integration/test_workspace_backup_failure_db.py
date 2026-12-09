"""A workspace's failing backups, against a real Postgres.

The row keeps the first failure of a run and the latest code until a
complete backup clears both; the checks of migration 162 hold the pair and
the code; and the workspace reads carry the computer's backup switch, so the
response can tell a failure that is still news from one under a switch the
owner turned off.
"""

import psycopg
import pytest

from src.server.database.computer import create_computer, set_computer_files_backup
from src.server.database.workspace import (
    create_workspace_on_computer,
    get_workspace,
    get_workspaces_for_user,
)
from src.server.database.workspace_file import (
    mark_files_backed_up,
    record_files_backup_failure,
)
from src.server.models.workspace import files_backup_failing

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


async def _workspace(seed_user) -> str:
    computer = await create_computer(seed_user["user_id"], kind="ssh", name="Desk")
    workspace = await create_workspace_on_computer(
        seed_user["user_id"], computer_id=str(computer["computer_id"]), name="Notes"
    )
    return str(workspace["workspace_id"])


async def test_a_run_of_failures_keeps_its_first_time_and_latest_code(seed_user, test_db_pool):
    workspace_id = await _workspace(seed_user)

    await record_files_backup_failure(workspace_id, "unreachable")
    first = await get_workspace(workspace_id)
    await record_files_backup_failure(workspace_id, "result_too_large")
    second = await get_workspace(workspace_id)

    assert second["files_backup_failed_at"] == first["files_backup_failed_at"]
    assert second["files_backup_error"] == "result_too_large"
    failing = files_backup_failing(second)
    assert failing is not None and failing.reason == "result_too_large"


async def test_a_complete_backup_ends_the_run(seed_user, test_db_pool):
    workspace_id = await _workspace(seed_user)
    await record_files_backup_failure(workspace_id, "failed")

    async with test_db_pool.connection() as conn:
        await mark_files_backed_up(workspace_id, conn=conn)

    row = await get_workspace(workspace_id)
    assert row["files_backed_up_at"] is not None
    assert row["files_backup_failed_at"] is None and row["files_backup_error"] is None
    assert files_backup_failing(row) is None


async def test_a_backup_that_did_not_clear_the_run_still_ends_it(seed_user, test_db_pool):
    """A build from before the column marks a backup without clearing the
    failure, as a rollback runs it; the next failure starts a run of its own,
    or the newer backup time would hide every failure after it."""
    workspace_id = await _workspace(seed_user)
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE workspaces SET files_backup_failed_at = NOW() - interval '2 days',"
            " files_backup_error = 'failed', files_backed_up_at = NOW() - interval '1 day'"
            " WHERE workspace_id = %s",
            (workspace_id,),
        )

    await record_files_backup_failure(workspace_id, "unreachable")

    row = await get_workspace(workspace_id)
    assert row["files_backup_failed_at"] > row["files_backed_up_at"]
    failing = files_backup_failing(row)
    assert failing is not None and failing.reason == "unreachable"


@pytest.mark.parametrize(
    "assignment",
    [
        "files_backup_failed_at = NOW()",
        "files_backup_error = 'failed'",
        "files_backup_failed_at = NOW(), files_backup_error = 'disk_full'",
    ],
    ids=["time-alone", "code-alone", "unknown-code"],
)
async def test_the_checks_refuse_a_half_record_and_an_unknown_code(
    seed_user, test_db_pool, assignment
):
    workspace_id = await _workspace(seed_user)
    async with test_db_pool.connection() as conn:
        with pytest.raises(psycopg.errors.CheckViolation):
            await conn.execute(
                f"UPDATE workspaces SET {assignment} WHERE workspace_id = %s", (workspace_id,)
            )


async def test_the_reads_carry_the_computers_switch(seed_user, test_db_pool):
    workspace_id = await _workspace(seed_user)
    await record_files_backup_failure(workspace_id, "failed")
    row = await get_workspace(workspace_id)
    assert files_backup_failing(row) is not None

    await set_computer_files_backup(str(row["computer_id"]), False)

    row = await get_workspace(workspace_id)
    listed, _ = await get_workspaces_for_user(seed_user["user_id"])
    (listed_row,) = [w for w in listed if str(w["workspace_id"]) == workspace_id]
    for read in (row, listed_row):
        assert read["computer_files_backup"] is False
        assert files_backup_failing(read) is None
    # Off hides the failure; the row still holds it for when backups resume.
    assert row["files_backup_error"] == "failed"
