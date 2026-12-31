"""Moving a whole computer, against a real database.

Reaching a sandbox (the backup, the stop, the start) is stubbed; the rows are
not: what holds messages and when, what the owner's report carries, what a
computer reads after a move that lands, one that does not start and one that
goes back, and what is deleted when.
"""

import json
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.config.agent import AgentConfig, SkillsConfig
from harness.config.core import (
    DaytonaConfig, DaytonaV2Config, FilesystemConfig, LoggingConfig, MCPConfig,
    SandboxConfig, SecurityConfig,
)
from harness.core.sandbox.runtime import RuntimeState, SandboxFailureKind
from src.server.database import workspace as workspaces
from src.server.database.computer import (
    create_computer, get_computer, try_bind_computer_provider_ref, try_claim_computer_for_start,
)
from src.server.database.computer_kind_move import forget_previous_sandbox
from src.server.database.computer_move import (
    begin_computer_move, cancel_computer_move, claim_computer_move, files_left_by,
    let_go_of_kept_sandboxes, latest_computer_moves,
)
from src.server.database.home_workspace import get_home_workspace_id
from src.server.database.workspace import workspace_is_moving
from src.server.database.workspace_folders import WorkspaceFolderMoving, workspace_folder_in_use
from src.server.database.workspace_move import MoveRefused
from src.server.database.workspace_names import HOME_FOLDER
from src.server.services.computer_manager import ComputerManager
from src.server.services.computer_move import computer_move_from_row
from src.server.services.persistence.sync_result import BackupIncomplete, UnsavedFile
from src.server.services.workspace_move import claim_workspace_move

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

OLD, NEW = "7d5d7c9e-old", "sbx_new"
V2 = {"kind": "daytona_v2", "resource_tier": "performance", "name": "Bigger"}


@pytest.fixture(autouse=True)
def _no_side_channels():
    with (
        patch("src.server.services.preview_capabilities.revoke", AsyncMock()),
        patch("src.server.database.computer._publish_shadowed", AsyncMock()),
        patch("src.server.services.computer_manager._computer_move._SAVE_AGAIN_AFTER_S", 0),
        patch("src.server.services.computer_manager._computer_move._START_AGAIN_AFTER_S", 0),
        patch("src.server.services.computer_manager._computer_move._STEP_RETRY_S", 0.01),
    ):
        yield


async def _sql(pool, query, *params):
    async with pool.connection() as conn:
        cur = await conn.execute(query, params)
        return await cur.fetchall() if cur.description else None


class _Machine:
    """A manager whose sandboxes are stand-ins: ``unsaved`` is what each
    backup of a workspace leaves out, one entry a call."""

    def __init__(self, pool, *, unsaved=(), starts=True, binds=NEW):
        self.pool, self.unsaved, self.starts, self.binds = pool, list(unsaved), starts, binds
        self.saved, self.started = [], 0
        m = self.manager = ComputerManager(
            AgentConfig(
                security=SecurityConfig(), logging=LoggingConfig(), mcp=MCPConfig(),
                sandbox=SandboxConfig(
                    provider="daytona_v2",
                    daytona=DaytonaConfig(api_key="test"),
                    daytona_v2=DaytonaV2Config(api_key="test"),
                ),
                filesystem=FilesystemConfig(), skills=SkillsConfig(enabled=False),
            )
        )
        runtime = SimpleNamespace(
            end_processes=AsyncMock(), release_memory=AsyncMock(return_value=True),
            stop=AsyncMock(), refresh_state=AsyncMock(return_value=RuntimeState.STOPPED),
        )

        @asynccontextmanager
        async def detached(_ref, *, binding=None):
            yield runtime

        async def missing(_ref):
            if _ref in (OLD, NEW) and self._known(_ref):
                return runtime
            raise LookupError("no such sandbox")

        self.kind = None

        def provider(binding):
            self.kind = binding.kind
            return SimpleNamespace(
                get=missing, classify_error=lambda _e: SandboxFailureKind.SANDBOX_GONE
            )

        session = SimpleNamespace(sandbox=SimpleNamespace(runtime=runtime))
        m._detached_runtime, m._cached_provider = detached, provider
        m._wake_move_source = AsyncMock(return_value=session)
        m._save_kept_edits = AsyncMock()
        m._what_stays = AsyncMock(return_value={"packages": ["ffmpeg"], "outside": [], "left_out": []})
        m._fold_usage_before_delete = AsyncMock()
        m._end_replaced_usage_run = AsyncMock()
        m._lay_on_kept_disk = AsyncMock()
        m.backup_project_files = self._save
        m.stop_computer = self._stop
        m.start_computer = self._start

        async def stopped_backup(_binding, _ref, *, back_up=None, **_k):
            await back_up(session)
            return False

        m._back_up_stopped_sandbox = stopped_backup

    def _known(self, ref):
        return ref == {"daytona": OLD, "daytona_v2": NEW}[self.kind]

    async def _save(self, workspace_id, *, leaving=None, **kwargs):
        assert kwargs["strict"] and kwargs["whole_history"] and leaving is not None
        assert await workspace_is_moving(workspace_id), "nothing may write while it is read"
        self.saved.append(workspace_id)
        left = [f for f in (self.unsaved.pop(0) if self.unsaved else ()) if f.path not in leaving]
        if left:
            raise BackupIncomplete("left some", left)
        return True

    async def _stop(self, computer_id, *, back_up=True):
        await _sql(self.pool, "UPDATE computers SET status='stopped' WHERE computer_id=%s", computer_id)

    async def _start(self, computer_id):
        self.started += 1
        if not self.starts:
            raise RuntimeError("no capacity")
        row = await get_computer(computer_id)
        claimed = await try_claim_computer_for_start(computer_id)
        ref = self.binds if row["provider_ref"] == OLD and row["kind"] == "daytona_v2" else row["provider_ref"]
        assert await try_bind_computer_provider_ref(
            computer_id, provider_ref=ref, expected_previous_provider_ref=row["provider_ref"],
            platform_secret_version=0, start_claim=claimed["start_claim_id"],
        )
        return await get_computer(computer_id)

    async def run(self, move):
        await self.manager.run_accepted_computer_move(move)
        return (await latest_computer_moves([str(move["source_computer_id"])], report=True))[
            str(move["source_computer_id"])
        ]


async def _source(seed_user, *, kind="daytona", ref=OLD, name="Research box", primary=False):
    row = await create_computer(
        seed_user["user_id"], kind=kind, name=name, status="running", provider_ref=ref,
        is_primary=primary,
    )
    return str(row["computer_id"])


async def _workspace(seed_user, computer_id, name="research"):
    row = await workspaces.create_workspace_on_computer(seed_user["user_id"], name, computer_id)
    return str(row["workspace_id"])


async def _claim(seed_user, source, **kwargs):
    return await claim_computer_move(
        user_id=seed_user["user_id"], source_computer_id=source, **(kwargs or {"target": V2})
    )


async def _go(seed_user, move, skipped=()):
    return await begin_computer_move(str(move["move_id"]), seed_user["user_id"], skipped=skipped)


async def _given_up(pool):
    return [
        tuple(r.values()) if isinstance(r, dict) else tuple(r)
        for r in await _sql(pool, "SELECT kind, ref FROM abandoned_sandboxes ORDER BY created_at")
    ]


async def test_messages_wait_for_the_backup_and_not_for_the_report(seed_user, test_db_pool):
    source = await _source(seed_user)
    workspace = await _workspace(seed_user, source)
    machine = _Machine(test_db_pool)
    move = await _claim(seed_user, source)
    assert await workspace_is_moving(workspace)
    # A save let in before the move and slow to reach the folder is refused,
    # where the move's own backup is not.
    with pytest.raises(WorkspaceFolderMoving):
        async with workspace_folder_in_use(workspace, changing=True):
            pass
    async with workspace_folder_in_use(workspace):
        pass

    row = await machine.run(move)
    assert (row["phase"], row["total_count"], machine.saved) == ("ready", 1, [workspace])
    assert not await workspace_is_moving(workspace)
    assert row["report"]["packages"] == ["ffmpeg"]
    assert row["report"]["needs_bytes"] < row["report"]["has_bytes"]
    assert (await get_computer(source))["kind"] == "daytona"


async def test_a_file_caught_mid_write_is_tried_again_before_it_is_shown(seed_user, test_db_pool):
    source = await _source(seed_user)
    await _workspace(seed_user, source)
    busy, large = UnsavedFile("feed.db", "changed"), UnsavedFile("x" * 9, "path_too_long")

    row = await _Machine(test_db_pool, unsaved=[[busy], []]).run(await _claim(seed_user, source))
    assert row["report"]["unsaved"] == []
    machine = _Machine(test_db_pool, unsaved=[[busy, large], [busy]])
    row = await machine.run(await _claim(seed_user, source))
    assert [f["path"] for f in row["report"]["unsaved"]] == ["feed.db"]
    # One no other try could save is not worth the wait.
    machine = _Machine(test_db_pool, unsaved=[[large]])
    await machine.run(await _claim(seed_user, source))
    assert len(machine.saved) == 1


async def test_a_cloud_computer_moves_as_itself_and_keeps_the_way_back(seed_user, test_db_pool):
    source = await _source(seed_user)
    workspace = await _workspace(seed_user, source)
    file = UnsavedFile("feed.db", "changed")
    machine = _Machine(test_db_pool, unsaved=[[file], [file], [file]])
    ready = await machine.run(await _claim(seed_user, source))
    row = await machine.run(await _go(seed_user, ready, ready["report"]["unsaved"]))
    assert row["phase"] == "done", row["error"]

    computer = await get_computer(source)
    assert (computer["kind"], computer["provider_ref"], computer["resource_tier"]) == (
        "daytona_v2", NEW, "performance",
    )
    assert (computer["name"], computer["status"]) == ("Bigger", "running")
    left = computer["config"]["moved_from"]
    assert (left["kind"], left["provider_ref"], left["name"]) == ("daytona", OLD, "Research box")
    assert "previous" not in left
    # Asked of the move, so that the row every message reads stays short.
    assert [f["path"] for f in await files_left_by(left["move_id"])] == ["feed.db"]
    shadow = await workspaces.get_workspace(workspace)
    assert (shadow["sandbox_id"], shadow["resource_tier"]) == (NEW, "performance")
    assert not await workspace_is_moving(workspace)

    assert await let_go_of_kept_sandboxes() == 0
    await _sql(
        test_db_pool,
        "UPDATE computers SET config = jsonb_set(config, '{moved_from,until}',"
        " to_jsonb(NOW() - interval '1 minute')) WHERE computer_id=%s", source,
    )
    assert await let_go_of_kept_sandboxes() == 1
    assert await _given_up(test_db_pool) == [("daytona", OLD)]
    assert "moved_from" not in (await get_computer(source))["config"]


async def test_what_the_last_copy_finds_new_is_shown_before_anything_moves(seed_user, test_db_pool):
    source = await _source(seed_user)
    await _workspace(seed_user, source)
    old, new = UnsavedFile("feed.db", "changed"), UnsavedFile("late.csv", "unreadable")
    machine = _Machine(test_db_pool, unsaved=[[old], [old], [old, new], [old, new]])
    ready = await machine.run(await _claim(seed_user, source))
    row = await machine.run(await _go(seed_user, ready, ready["report"]["unsaved"]))
    assert row["phase"] == "ready"
    assert [f["path"] for f in row["report"]["unsaved"]] == ["feed.db", "late.csv"]
    computer = await get_computer(source)
    assert (computer["kind"], computer["provider_ref"], computer["status"]) == (
        "daytona", OLD, "stopped",
    )


async def test_one_that_does_not_start_there_is_back_as_it_was(seed_user, test_db_pool):
    source = await _source(seed_user)
    await _workspace(seed_user, source)
    before = await get_computer(source)
    machine = _Machine(test_db_pool, starts=False)
    row = await machine.run(await _go(seed_user, await machine.run(await _claim(seed_user, source))))
    assert (row["phase"], row["error"]["code"]) == ("failed", "start_failed")

    after = await get_computer(source)
    for key in ("kind", "provider_ref", "resource_tier", "name", "platform_secret_version"):
        assert after[key] == before[key], key
    assert after["status"] == "stopped" and "moved_from" not in after["config"]
    assert await _given_up(test_db_pool) == []


@pytest.mark.parametrize("status, phase", [("running", "done"), ("stopped", "failed")])
async def test_one_that_came_up_there_is_never_switched_back(seed_user, test_db_pool, status, phase):
    """A message starts it once the switch lets messages on, so work can be on
    the new disk by the time the move's own tries have failed."""
    source = await _source(seed_user)
    await _workspace(seed_user, source)
    machine = _Machine(test_db_pool)

    async def start(computer_id):
        await _sql(
            test_db_pool, "UPDATE computers SET provider_ref=%s, status=%s WHERE computer_id=%s",
            NEW, status, computer_id,
        )
        raise RuntimeError("lost the connection")

    ready = await machine.run(await _claim(seed_user, source))
    machine.manager.start_computer = start
    row = await machine.run(await _go(seed_user, ready))
    assert row["phase"] == phase
    computer = await get_computer(source)
    assert (computer["kind"], computer["provider_ref"], computer["status"]) == (
        "daytona_v2", NEW, status,
    )
    assert computer["config"]["moved_from"]["provider_ref"] == OLD
    assert await _given_up(test_db_pool) == []


@pytest.mark.parametrize("status", ["running", "error"])
async def test_a_move_from_the_backup_asks_nothing_of_the_old_provider(seed_user, test_db_pool, status):
    source = await _source(seed_user)
    await _workspace(seed_user, source)
    await _sql(test_db_pool, "UPDATE computers SET status=%s WHERE computer_id=%s", status, source)
    machine = _Machine(test_db_pool)
    down = AsyncMock(side_effect=RuntimeError("provider is down"))
    machine.manager.stop_computer = machine.manager._settle_left_sandbox = down
    ready = await machine.run(await _claim(seed_user, source, target=V2, from_backup=True))
    row = await machine.run(await _go(seed_user, ready))
    assert row["phase"] == "done", row["error"]
    assert machine.saved == []
    computer = await get_computer(source)
    assert computer["status"] == "running"
    # What that disk holds past the backup, a move back has to look for.
    assert computer["config"]["moved_from"]["unread_since"]


async def test_a_runner_that_went_quiet_cannot_switch_over_work_let_on_since(seed_user, test_db_pool):
    source = await _source(seed_user)
    workspace = await _workspace(seed_user, source)
    machine = _Machine(test_db_pool)
    moving = await _go(seed_user, await machine.run(await _claim(seed_user, source)))
    save = machine.manager.backup_project_files

    async def then_quiet(*args, **kwargs):
        await save(*args, **kwargs)
        await _sql(
            test_db_pool,
            "UPDATE computer_moves SET heartbeat_at = NOW() - interval '1 hour' WHERE move_id=%s",
            moving["move_id"],
        )
        assert not await workspace_is_moving(workspace)

    machine.manager.backup_project_files = then_quiet
    await machine.run(moving)
    computer = await get_computer(source)
    assert (computer["kind"], computer["provider_ref"], computer["status"]) == (
        "daytona", OLD, "stopped",
    )


async def test_a_sandbox_kept_is_let_go_beside_a_report_nobody_read(seed_user, test_db_pool):
    source = await _source(seed_user)
    await _workspace(seed_user, source)
    machine = _Machine(test_db_pool)
    await machine.run(await _go(seed_user, await machine.run(await _claim(seed_user, source))))
    # Where a move never finished starting, the one before it is kept too.
    earlier = {"kind": "e2b", "provider_ref": "earlier", "gone": False}
    await _sql(
        test_db_pool,
        "UPDATE computers SET config = jsonb_set(jsonb_set(config, '{moved_from,previous}', %s::jsonb),"
        " '{moved_from,until}', to_jsonb(NOW() - interval '1 minute')) WHERE computer_id=%s",
        json.dumps(earlier), source,
    )
    back = {"back": True, "kind": "daytona", "resource_tier": "standard", "name": "Bigger"}
    assert (await machine.run(await _claim(seed_user, source, target=back)))["phase"] == "ready"
    assert await let_go_of_kept_sandboxes() == 1
    assert sorted(await _given_up(test_db_pool)) == [("daytona", OLD), ("e2b", "earlier")]


async def test_moving_back_returns_to_the_kept_sandbox_and_keeps_the_other(seed_user, test_db_pool):
    source = await _source(seed_user)
    await _workspace(seed_user, source)
    machine = _Machine(test_db_pool)
    await machine.run(await _go(seed_user, await machine.run(await _claim(seed_user, source))))

    left = (await get_computer(source))["config"]["moved_from"]
    back = {"back": True, "kind": left["kind"], "resource_tier": left["resource_tier"], "name": "Bigger"}
    ready = await machine.run(await _claim(seed_user, source, target=back))
    row = await machine.run(await _go(seed_user, ready))
    assert row["phase"] == "done", row["error"]
    machine.manager._lay_on_kept_disk.assert_awaited_once()
    computer = await get_computer(source)
    assert (computer["kind"], computer["provider_ref"], computer["resource_tier"]) == (
        "daytona", OLD, "standard",
    )
    assert computer["config"]["moved_from"]["provider_ref"] == NEW
    assert await _given_up(test_db_pool) == []


async def test_a_move_back_that_fails_at_the_switch_leaves_no_memory_held(seed_user, test_db_pool):
    source = await _source(seed_user)
    await _workspace(seed_user, source)
    machine = _Machine(test_db_pool)
    await machine.run(await _go(seed_user, await machine.run(await _claim(seed_user, source))))
    left = (await get_computer(source))["config"]["moved_from"]
    back = {"back": True, "kind": left["kind"], "resource_tier": left["resource_tier"], "name": "Bigger"}
    move = await _go(seed_user, await machine.run(await _claim(seed_user, source, target=back)))
    rested, settle = [], machine.manager._settle_left_sandbox

    async def noted(binding, ref):
        rested.append((binding.kind, ref))
        await settle(binding, ref)

    async def cancel(*_a):
        assert await cancel_computer_move(source, seed_user["user_id"], str(move["move_id"]))

    machine.manager._settle_left_sandbox = noted
    machine.manager._lay_on_kept_disk = AsyncMock(side_effect=cancel)
    assert (await machine.run(move))["phase"] == "cancelled"
    assert rested == [("daytona_v2", NEW), ("daytona", OLD)]
    assert (await get_computer(source))["provider_ref"] == NEW


async def test_the_sandbox_before_is_forgotten_only_as_the_one_that_was_read(seed_user, test_db_pool):
    source = await _source(seed_user)
    await _sql(
        test_db_pool, "UPDATE computers SET config=%s WHERE computer_id=%s",
        json.dumps({"moved_from": {"previous": {"provider_ref": "later"}}}), source,
    )
    for ref, there in (("earlier", True), ("later", False)):
        await forget_previous_sandbox(source, ref)
        assert ("previous" in (await get_computer(source))["config"]["moved_from"]) is there


async def test_each_workspace_then_home_goes_to_a_computer_that_is_there(seed_user, test_db_pool):
    user = seed_user["user_id"]
    source = await _source(seed_user, primary=True)
    target = await _source(seed_user, kind="docker", ref=f"t-{uuid.uuid4()}", name="Target")
    moved = {await _workspace(seed_user, source, n) for n in ("one", "two")}
    home = str((await workspaces.get_or_create_home_workspace(user))["workspace_id"])
    assert home == get_home_workspace_id(user)
    await workspaces.bind_workspace_to_computer(
        home, source, expected_computer_id=None, dir_name=HOME_FOLDER
    )
    machine, order = _Machine(test_db_pool), []

    async def run_step(step, *, leaving=None):
        order.append(str(step["workspace_id"]))
        # The user's own move beside it is refused, on any computer.
        with pytest.raises(MoveRefused, match="move_in_progress"):
            await claim_workspace_move(user_id=user, workspace_id=home, target_computer_id=target, make_primary=True)
        await _sql(
            test_db_pool, "UPDATE workspaces SET computer_id=%s WHERE workspace_id=%s",
            target, step["workspace_id"],
        )
        await _sql(
            test_db_pool, "UPDATE workspace_moves SET phase='done' WHERE move_id=%s", step["move_id"]
        )
        return True

    machine.manager._run_move = run_step
    ready = await machine.run(await _claim(seed_user, source, target_computer_id=target))
    row = await machine.run(await _go(seed_user, ready))
    assert (row["phase"], row["done_count"], row["total_count"]) == ("done", 3, 3), row["error"]
    assert set(order[:2]) == moved and order[2] == home
    assert (await get_computer(source))["status"] == "stopped"


async def _across(seed_user, pool, names=("one", "two")):
    source = await _source(seed_user)
    target = await _source(seed_user, kind="docker", ref=f"t-{uuid.uuid4()}", name="Target")
    for name in names:
        await _workspace(seed_user, source, name)
    machine = _Machine(pool)
    ready = await machine.run(await _claim(seed_user, source, target_computer_id=target))
    return machine, source, await _go(seed_user, ready)


async def test_a_cancel_starts_no_more_of_its_workspaces(seed_user, test_db_pool):
    machine, source, move = await _across(seed_user, test_db_pool)
    steps = []

    async def run_step(step, *, leaving=None):
        steps.append(step["move_id"])
        await _sql(
            test_db_pool, "UPDATE workspaces SET computer_id=%s WHERE workspace_id=%s",
            step["target_computer_id"], step["workspace_id"],
        )
        await _sql(
            test_db_pool, "UPDATE workspace_moves SET phase='done' WHERE move_id=%s", step["move_id"]
        )
        assert await cancel_computer_move(source, seed_user["user_id"], str(move["move_id"]))
        # Nor does a claim the runner was already on its way to.
        left = await workspaces.get_live_workspace_ids_for_computer(source)
        with pytest.raises(MoveRefused, match="superseded"):
            await claim_workspace_move(
                user_id=seed_user["user_id"], workspace_id=left[0],
                target_computer_id=str(step["target_computer_id"]), step_of=move,
            )
        return True

    machine.manager._run_move = run_step
    assert (await machine.run(move))["phase"] == "cancelled"
    assert len(steps) == 1


async def test_what_a_pause_kept_running_is_ended_before_the_last_copy(seed_user, test_db_pool):
    """The computer went idle while its owner read the report."""
    machine, source = _Machine(test_db_pool), await _source(seed_user)
    await _workspace(seed_user, source)
    move = await _go(seed_user, await machine.run(await _claim(seed_user, source)))
    await machine._stop(source)
    runtime, saved = (await machine.manager._wake_move_source()).sandbox.runtime, len(machine.saved)

    async def end():
        assert len(machine.saved) == saved

    runtime.end_processes.side_effect = end
    assert (await machine.run(move))["phase"] == "done"
    runtime.end_processes.assert_awaited_once()


@pytest.mark.parametrize("cancelled_by", ["opening", "ending"])
async def test_a_cancel_leaves_alone_what_starts_on_the_computer_after_it(
    seed_user, test_db_pool, cancelled_by
):
    machine, source = _Machine(test_db_pool), await _source(seed_user)
    await _workspace(seed_user, source)
    move = await _claim(seed_user, source)
    assert (await machine.run(move))["phase"] == "ready"
    move = await _go(seed_user, move)
    manager = machine.manager
    runtime = (await manager._wake_move_source()).sandbox.runtime

    async def cancel():
        assert await cancel_computer_move(source, seed_user["user_id"], str(move["move_id"]))

    @asynccontextmanager
    async def detached(_ref, *, binding=None):
        if cancelled_by == "opening":
            await cancel()
        yield runtime

    manager._detached_runtime = detached
    if cancelled_by == "ending":
        runtime.end_processes.side_effect = cancel
    assert (await machine.run(move))["phase"] == "cancelled"
    assert runtime.end_processes.await_count == (cancelled_by == "ending")
    assert (await get_computer(source))["status"] == "running"


async def test_a_cancel_as_the_report_changes_lets_go_of_the_computer_made_for_it(seed_user, test_db_pool):
    machine, source, move = await _across(seed_user, test_db_pool, ("one",))

    async def run_step(_step, *, leaving=None):
        assert await cancel_computer_move(source, seed_user["user_id"], str(move["move_id"]))
        raise BackupIncomplete("left some", [UnsavedFile("late.bin", "too_large")])

    machine.manager._run_move = run_step
    machine.manager.start_computer = AsyncMock()
    assert (await machine.run({**move, "target": V2}))["phase"] == "cancelled"
    made = await get_computer(str(move["target_computer_id"]))
    assert made["config"].get("retire_when_empty") is True


async def test_a_workspace_whose_own_step_was_cancelled_did_not_move(seed_user, test_db_pool):
    machine, source, move = await _across(seed_user, test_db_pool, ("one",))

    async def run_step(step, *, leaving=None):
        await _sql(
            test_db_pool, "UPDATE workspace_moves SET phase='cancelled' WHERE move_id=%s",
            step["move_id"],
        )
        return False

    machine.manager._run_move = run_step
    row = await machine.run(move)
    assert (row["phase"], row["error"]["code"], row["done_count"]) == ("failed", "interrupted", 0)


async def test_only_one_move_and_a_report_gives_way_to_the_next(seed_user, test_db_pool):
    source, other = await _source(seed_user), await _source(seed_user, ref="other", name="Other")
    workspace = await _workspace(seed_user, source)
    first = await _claim(seed_user, source)
    for refused in (
        _claim(seed_user, other),
        claim_workspace_move(
            user_id=seed_user["user_id"], workspace_id=workspace, target_computer_id=other
        ),
    ):
        with pytest.raises(MoveRefused, match="move_in_progress"):
            await refused
    ready = await _Machine(test_db_pool).run(first)
    second = await _claim(seed_user, other)
    assert (await latest_computer_moves([source], report=True))[source]["phase"] == "cancelled"
    with pytest.raises(MoveRefused, match="not_ready"):
        await _go(seed_user, ready)
    user = seed_user["user_id"]
    assert not await cancel_computer_move(other, user, str(first["move_id"]))
    assert await cancel_computer_move(other, user, str(second["move_id"]))
    assert (await _Machine(test_db_pool).run(second))["phase"] == "cancelled"


async def test_a_lost_runner_holds_nothing_and_the_sweep_settles_it(seed_user, test_db_pool):
    source = await _source(seed_user)
    workspace = await _workspace(seed_user, source)
    move = await _claim(seed_user, source)
    stale = "UPDATE computer_moves SET heartbeat_at = NOW() - interval '1 hour' WHERE source_computer_id=%s"
    await _sql(test_db_pool, stale, source)
    assert not await workspace_is_moving(workspace)
    row = (await latest_computer_moves([source], report=True))[source]
    assert computer_move_from_row(row).error.code == "interrupted"
    machine = _Machine(test_db_pool)
    await machine.manager.reap_computer_moves()
    assert (await latest_computer_moves([source], report=True))[source]["phase"] == "failed"
    assert (await machine.run(move))["phase"] == "failed"

    # One lost after the switch is carried on: the computer is there already.
    ready = await machine.run(await _claim(seed_user, source))
    moving = await _go(seed_user, ready)
    machine.manager._start_moved = AsyncMock()
    await machine.run(moving)
    assert (await get_computer(source))["kind"] == "daytona_v2"
    await _sql(test_db_pool, stale, source)
    del machine.manager._start_moved
    await machine.manager.reap_computer_moves()
    assert (await latest_computer_moves([source], report=True))[source]["phase"] == "done"
    assert (await get_computer(source))["status"] == "running"
