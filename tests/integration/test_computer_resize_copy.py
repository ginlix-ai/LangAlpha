"""A size change by copy, on a real database: where the computer and its
workspaces end up, and what becomes of each of the two sandboxes, whether the
copy worked, failed or was cut."""

import asyncio
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from harness.core.sandbox.runtime import DiskCopyTooLarge
from src.server.contracts.computer_errors import ComputerBusyError, DiskTooSmallError
from src.server.database import abandoned_sandboxes
from src.server.database.computer import (
    create_computer,
    get_computer,
    try_claim_computer_for_start,
    update_computer_status,
)
from src.server.services.computer_manager import _resize_copy
from tests.integration.test_computer_spec_concurrency import _manager

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

OLD, NEW = "sbx_old", "sbx_new"
KIND = "daytona_v2"


@pytest.fixture
def resize(seed_user, test_db_pool, monkeypatch):
    """Change a computer to 'performance' with its provider faked. It holds one
    workspace per entry of ``workspaces``, each in that status."""

    async def run(status, *, workspaces=(), fails=None, meanwhile=None):
        computer = await create_computer(seed_user["user_id"], kind=KIND, name="Resize")
        computer_id = str(computer["computer_id"])
        async with test_db_pool.connection() as conn:
            await conn.execute("DELETE FROM abandoned_sandboxes")
            await conn.execute(
                "UPDATE computers SET status=%s, provider_ref=%s WHERE computer_id=%s",
                (status, OLD, computer_id),
            )
            for i, workspace_status in enumerate(workspaces):
                await conn.execute(
                    "INSERT INTO workspaces (workspace_id, user_id, name, status, sandbox_id,"
                    " computer_id, dir_name) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    (uuid4(), seed_user["user_id"], f"w{i}", workspace_status, OLD,
                     computer_id, f"w{i}"),
                )
        copy = SimpleNamespace(id=NEW, stop=AsyncMock())

        async def create_copy_of(ref, *, tier, on_created):
            assert (ref, tier) == (OLD, "performance")
            await on_created(NEW)
            if meanwhile:
                await meanwhile()
            if fails:
                raise fails
            return copy

        sandbox = SimpleNamespace(config=None, close=AsyncMock(), create_copy_of=create_copy_of)
        monkeypatch.setattr(_resize_copy, "Sandbox", MagicMock(return_value=sandbox))
        monkeypatch.setattr(_resize_copy, "certify_platform_secrets", AsyncMock(return_value=7))
        manager = _manager()
        started = []

        async def start(row, **_):
            started.append(row["provider_ref"])
            await update_computer_status(
                computer_id, "running", start_claim=row["start_claim_id"]
            )

        monkeypatch.setattr(manager, "_core_config_for", MagicMock())
        for step in (
            "_backup_machine_files_to_db", "_retire_session_and_tasks",
            "_fold_usage_before_delete", "_destroy_sandbox",
        ):
            monkeypatch.setattr(manager, step, AsyncMock())
        manager._back_up_stopped_sandbox = AsyncMock(return_value=False)
        manager._assert_machine_is_replaceable = AsyncMock(
            return_value=SimpleNamespace(sandbox=None)
        )
        manager._build_started_machine = start
        error = None
        try:
            await manager.set_computer_spec(computer_id, "performance")
        except (Exception, asyncio.CancelledError) as e:
            error = e
        async with test_db_pool.connection() as conn:
            cur = await conn.execute(
                "SELECT DISTINCT sandbox_id FROM workspaces WHERE computer_id=%s", (computer_id,)
            )
            workspace_refs = [r["sandbox_id"] for r in await cur.fetchall()]
        row = await get_computer(computer_id)
        return SimpleNamespace(
            error=error,
            at=(row["status"], row["provider_ref"], row["resource_tier"]),
            secret_version=row["platform_secret_version"],
            workspace_refs=workspace_refs,
            started=started,
            stopped=copy.stop.await_count,
            deleted=[c.args[0] for c in manager._destroy_sandbox.await_args_list],
            swept=[r for r in (OLD, NEW) if await abandoned_sandboxes.is_recorded(KIND, r)],
        )

    return run


@pytest.mark.parametrize("workspaces", [(), ("stopped",)])
async def test_a_stopped_computer_rests_on_its_copy(resize, workspaces):
    done = await resize("stopped", workspaces=workspaces)
    assert done.error is None
    assert done.at == ("stopped", NEW, "performance")
    assert done.secret_version == 7
    assert (done.stopped, done.started) == (1, [])
    assert (done.deleted, done.swept) == ([OLD], [])


@pytest.mark.parametrize("workspaces", [(), ("running",)])
async def test_a_running_computer_runs_on_its_copy(resize, workspaces):
    """With no workspace too: programs are installed on the computer."""
    done = await resize("running", workspaces=workspaces)
    assert done.error is None
    assert done.at == ("running", NEW, "performance")
    assert (done.stopped, done.started) == (0, [NEW])
    assert (done.deleted, done.swept) == ([OLD], [])


async def test_a_workspace_out_of_step_with_its_computer_follows_it_too(resize):
    """Left on the old id, its next opening would rebuild the computer."""
    done = await resize("running", workspaces=("running", "stopped"))
    assert done.workspace_refs == [NEW]


@pytest.mark.parametrize(("status", "started"), [("stopped", []), ("running", [OLD])])
async def test_a_failed_copy_puts_the_computer_back_as_it_was(resize, status, started):
    done = await resize(
        status, workspaces=(status,), fails=DiskCopyTooLarge(6 * 1024**3, 4 * 1024**3)
    )
    assert isinstance(done.error, DiskTooSmallError)
    assert done.at == (status, OLD, "standard")
    assert done.workspace_refs == [OLD]
    assert (done.started, done.deleted) == (started, [])
    # The provider deletes it, and the sweep makes sure.
    assert done.swept == [NEW]


@pytest.mark.parametrize("finished", [False, True])
async def test_a_copy_the_sweep_has_claimed_is_not_used(resize, test_db_pool, finished):
    """It holds off while the copy is renewed, which a database out of reach
    for long enough stops; by the bind it may be deleting the copy."""

    async def sweep():
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE abandoned_sandboxes SET attempted_at = NOW() - INTERVAL '1 hour'"
            )
        claimed = await abandoned_sandboxes.claim_due(retry_after=timedelta(minutes=5), limit=5)
        assert [row["ref"] for row in claimed] == [NEW]
        # Too late to renew, and so once the sweep is done with it.
        await abandoned_sandboxes.renew(KIND, NEW)
        if finished:
            await abandoned_sandboxes.drop(KIND, NEW)
            await abandoned_sandboxes.renew(KIND, NEW)

    done = await resize("running", workspaces=("running",), meanwhile=sweep)
    assert isinstance(done.error, ComputerBusyError)
    assert done.at == ("running", OLD, "standard")
    assert done.workspace_refs == [OLD]
    assert (done.started, done.deleted) == ([OLD], [])
    assert done.swept == ([] if finished else [NEW])


async def test_a_copy_cut_short_is_left_to_the_sweep(resize):
    done = await resize("running", workspaces=("running",), fails=asyncio.CancelledError())
    assert isinstance(done.error, asyncio.CancelledError)
    assert done.at == ("stopped", OLD, "standard")
    assert (done.deleted, done.swept) == ([], [NEW])


async def test_a_start_that_takes_a_size_back_writes_it_with_the_copy(
    seed_user, test_db_pool, monkeypatch
):
    computer_id = str(
        (await create_computer(seed_user["user_id"], kind=KIND, name="Lapsed"))["computer_id"]
    )
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='stopped', provider_ref=%s, resource_tier='performance'"
            " WHERE computer_id=%s",
            (OLD, computer_id),
        )
    claimed = await try_claim_computer_for_start(computer_id, from_status="stopped")

    async def create_copy_of(ref, *, tier, on_created):
        await on_created(NEW)
        return SimpleNamespace(id=NEW)

    sandbox = SimpleNamespace(config=None, close=AsyncMock(), create_copy_of=create_copy_of)
    monkeypatch.setattr(_resize_copy, "Sandbox", MagicMock(return_value=sandbox))
    monkeypatch.setattr(_resize_copy, "certify_platform_secrets", AsyncMock(return_value=7))
    manager = _manager()
    monkeypatch.setattr(manager, "_core_config_for", MagicMock())
    monkeypatch.setattr(manager, "_destroy_sandbox", AsyncMock())

    await manager._swap_for_copy(
        manager._binding_from_computer("", claimed), OLD, tier="standard", claim_id=None,
        start_claim=claimed["start_claim_id"], rests=False,
    )

    row = await get_computer(computer_id)
    assert (row["status"], row["provider_ref"], row["resource_tier"]) == (
        "starting", NEW, "standard"
    )
    assert not await abandoned_sandboxes.is_recorded(KIND, OLD)
