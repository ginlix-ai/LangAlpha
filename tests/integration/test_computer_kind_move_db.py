"""A computer's move to another provider kind, against a real database.

The provider work (the backup of the stopped sandbox) is stubbed; what the row
says before, during and after is not. A move that fails leaves the row where it
was, one that lands leaves the next start to find its sandbox gone, and the
sandbox left behind is given up only when nothing can go back to it.
"""

import asyncio
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.config.agent import AgentConfig, SkillsConfig
from harness.config.core import (
    CustomSizes, DaytonaConfig, DaytonaV2Config, FilesystemConfig, LoggingConfig, MCPConfig,
    PlatformSecretDefinition, SandboxConfig, SecurityConfig,
)
from harness.core.sandbox.runtime import RuntimeState, SandboxFailureKind
from src.server.database import abandoned_sandboxes
from src.server.database.computer import (
    create_computer,
    get_computer,
    returns_stopped,
    try_bind_computer_provider_ref,
    try_claim_computer_for_start,
)
from src.server.database.computer_kind_move import (
    MAX_ATTEMPTS,
    ask_kind_move,
    list_due_kind_moves,
    withdraw_kind_move,
)
from src.server.services.computer_manager import ComputerManager

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

OLD_REF, NEW_REF = "7d5d7c9e-old", "sbx_new"


@pytest.fixture(autouse=True)
def _no_side_channels():
    with (
        patch("src.server.services.preview_capabilities.revoke", AsyncMock()),
        patch("src.server.database.computer._publish_shadowed", AsyncMock()),
    ):
        yield


def _manager(backup=None, says=SandboxFailureKind.SANDBOX_GONE):
    manager = ComputerManager(
        AgentConfig(
            security=SecurityConfig(), logging=LoggingConfig(), mcp=MCPConfig(),
            sandbox=SandboxConfig(
                provider="daytona",
                daytona=DaytonaConfig(api_key="test"),
                daytona_v2=DaytonaV2Config(api_key="test"),
            ),
            filesystem=FilesystemConfig(), skills=SkillsConfig(enabled=False),
        )
    )
    manager._back_up_stopped_sandbox = backup or AsyncMock(return_value=False)
    manager._fold_usage_before_delete = AsyncMock()
    manager.released = []
    # Of the sandbox a move leaves: how the backup left it, and its stop.
    manager.left_state, manager.stop_left = RuntimeState.STOPPED, AsyncMock()

    def provider_for(binding):
        async def get(ref):
            if (binding.kind, ref) not in (("daytona_v2", NEW_REF), ("daytona", OLD_REF)):
                raise LookupError("no such sandbox")

            async def release_memory():
                manager.released.append(ref)
                return True

            return SimpleNamespace(
                release_memory=release_memory, stop=manager.stop_left,
                refresh_state=AsyncMock(return_value=manager.left_state),
            )

        return SimpleNamespace(get=get, classify_error=lambda _e: says)

    manager._cached_provider = provider_for
    return manager


async def _sql(pool, query, *params):
    async with pool.connection() as conn:
        cur = await conn.execute(query, params)
        return await cur.fetchall() if cur.description else None


async def _resting(seed_user, pool, *, ref=OLD_REF, name="Mover"):
    computer = await create_computer(seed_user["user_id"], kind="daytona", name=name)
    computer_id = str(computer["computer_id"])
    await _sql(
        pool,
        "UPDATE computers SET status='stopped', provider_ref=%s, toolset_version='t1',"
        " stopped_at=NOW() - interval '1 hour' WHERE computer_id=%s",
        ref, computer_id,
    )
    return computer_id


async def _rest(pool, computer_id):
    await _sql(
        pool,
        "UPDATE computers SET status='stopped', stopped_at=NOW() - interval '1 hour'"
        " WHERE computer_id=%s", computer_id,
    )


async def _start_on(pool, computer_id, ref):
    """What the next start does: claim, find the old ref gone, bind a new one."""
    row = await get_computer(computer_id)
    claimed = await try_claim_computer_for_start(computer_id)
    assert await try_bind_computer_provider_ref(
        computer_id, provider_ref=ref, expected_previous_provider_ref=row["provider_ref"],
        platform_secret_version=0, start_claim=claimed["start_claim_id"],
    )
    await _rest(pool, computer_id)


async def _given_up(pool):
    return [tuple(r.values()) if isinstance(r, dict) else tuple(r) for r in await _sql(
        pool, "SELECT kind, ref FROM abandoned_sandboxes ORDER BY created_at"
    )]


async def test_a_move_keeps_the_ref_for_the_next_start_to_miss(seed_user, test_db_pool):
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager()
    assert await ask_kind_move([computer_id], "daytona_v2") == [computer_id]
    assert await manager.run_asked_kind_moves() == 1

    row = await get_computer(computer_id)
    assert (row["kind"], row["status"], row["provider_ref"]) == ("daytona_v2", "stopped", OLD_REF)
    assert row["toolset_version"] is None
    left = row["config"]["moved_from"]
    assert (left["kind"], left["provider_ref"], left["gone"]) == ("daytona", OLD_REF, False)
    assert "kind_move" not in row["config"]
    assert await _given_up(test_db_pool) == []
    assert await manager.run_asked_kind_moves() == 0


async def test_a_move_asks_that_the_files_fit_a_disk_of_the_same_size(seed_user, test_db_pool):
    """Docker holds no computer to its size unless told to."""
    computer_id = await _resting(seed_user, test_db_pool)
    await _sql(test_db_pool, "UPDATE computers SET kind='docker' WHERE computer_id=%s", computer_id)
    manager = _manager()
    tiers = manager.config.sandbox
    row = await get_computer(computer_id)
    size = tiers.daytona_v2.resource_tiers[row["resource_tier"]].disk
    tiers.docker.resource_tiers[row["resource_tier"]].disk = size
    await ask_kind_move([computer_id], "daytona_v2")
    await manager.run_asked_kind_moves()
    assert manager._back_up_stopped_sandbox.await_args.kwargs["disk_guard"] == size


@pytest.mark.parametrize(
    ("tier", "disk"), [("c1-m6-d10", 10), ("c2-m4-d10", 10), ("c1-m7-d10", None)]
)
async def test_a_size_of_the_owners_own_moves_where_it_is_offered(
    seed_user, test_db_pool, tier, disk
):
    """The second is a preset there, whatever it was called before."""
    computer_id = await _resting(seed_user, test_db_pool)
    await _sql(
        test_db_pool, "UPDATE computers SET resource_tier=%s WHERE computer_id=%s",
        tier, computer_id,
    )
    manager = _manager()
    sandbox = manager.config.sandbox
    sandbox.daytona_v2 = DaytonaV2Config(
        api_key="test",
        custom_sizes=CustomSizes(cpu=[1, 2, 4], memory=[2, 4, 6, 8], disk=[5, 10, 20]),
    )
    await ask_kind_move([computer_id], "daytona_v2")
    assert await manager.run_asked_kind_moves() == (disk is not None)

    row = await get_computer(computer_id)
    assert row["resource_tier"] == tier
    if disk is None:
        assert row["kind"] == "daytona"
        assert "does not offer" in row["config"]["kind_move"]["error"]
    else:
        assert row["kind"] == "daytona_v2"
        assert manager._back_up_stopped_sandbox.await_args.kwargs["disk_guard"] == disk


async def test_a_failed_backup_leaves_the_computer_where_it_was(seed_user, test_db_pool):
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager(AsyncMock(side_effect=RuntimeError("one file could not be saved")))
    await ask_kind_move([computer_id], "daytona_v2")
    assert await manager.run_asked_kind_moves() == 0

    row = await get_computer(computer_id)
    assert (row["kind"], row["status"], row["provider_ref"]) == ("daytona", "stopped", OLD_REF)
    asked = row["config"]["kind_move"]
    assert asked["attempts"] == 1 and "one file could not be saved" in asked["error"]

    # Tried again only later, and not for ever.
    await _rest(test_db_pool, computer_id)
    assert await list_due_kind_moves() == []
    for attempts, due in ((1, 1), (MAX_ATTEMPTS, 0)):
        await _sql(
            test_db_pool,
            "UPDATE computers SET config = jsonb_set(config, '{kind_move}', config->'kind_move'"
            " || jsonb_build_object('attempts', %s::int, 'tried_at', NOW() - interval '2 hours'))"
            " WHERE computer_id=%s", attempts, computer_id,
        )
        assert len(await list_due_kind_moves()) == due


async def test_a_withdrawal_or_a_newer_ask_outlives_a_move_under_way(seed_user, test_db_pool):
    withdrawn = await _resting(seed_user, test_db_pool)

    async def withdraw(*_a, **_k):
        assert await withdraw_kind_move([withdrawn]) == [withdrawn]
        return False

    await ask_kind_move([withdrawn], "daytona_v2")
    assert await _manager(withdraw).run_asked_kind_moves() == 0
    row = await get_computer(withdrawn)
    assert (row["kind"], row["status"]) == ("daytona", "stopped")
    assert "moved_from" not in row["config"]

    async def ask_again_then_fail(*_a, **_k):
        await ask_kind_move([withdrawn], "e2b")
        raise RuntimeError("late")

    await _rest(test_db_pool, withdrawn)
    await ask_kind_move([withdrawn], "daytona_v2")
    assert await _manager(ask_again_then_fail).run_asked_kind_moves() == 0
    asked = (await get_computer(withdrawn))["config"]["kind_move"]
    assert (asked["kind"], asked["attempts"]) == ("e2b", 0)


async def test_a_failure_counts_against_the_ask_it_was_made_for(seed_user, test_db_pool):
    computer_id = await _resting(seed_user, test_db_pool)
    await ask_kind_move([computer_id], "e2b")
    listed = await list_due_kind_moves()
    await ask_kind_move([computer_id], "daytona_v2")  # before a worker has its key
    manager = _manager(AsyncMock(side_effect=RuntimeError("no")))
    assert await manager._take_asked_kind_move(str(listed[0]["computer_id"])) is False
    asked = (await get_computer(computer_id))["config"]["kind_move"]
    assert (asked["kind"], asked["attempts"]) == ("daytona_v2", 1)


async def test_two_workers_move_a_computer_once(seed_user, test_db_pool):
    computer_id = await _resting(seed_user, test_db_pool)
    entered = asyncio.Event()

    async def slow_backup(*_a, **_k):
        entered.set()
        await asyncio.sleep(0.3)
        return False

    first, second = _manager(slow_backup), _manager()
    await ask_kind_move([computer_id], "daytona_v2")
    running = asyncio.create_task(first.run_asked_kind_moves())
    await asyncio.wait_for(entered.wait(), 5)
    # Its owner's start meets a computer already claimed, by no start.
    assert await try_claim_computer_for_start(computer_id) is None
    assert returns_stopped(await get_computer(computer_id))
    assert await second.run_asked_kind_moves() == 0
    assert await running == 1
    second._back_up_stopped_sandbox.assert_not_awaited()
    # The start that comes after clears the mark.
    claimed = await try_claim_computer_for_start(computer_id)
    assert claimed["status"] == "starting" and not returns_stopped(claimed)


async def test_a_move_not_started_since_is_undone_without_a_backup(seed_user, test_db_pool):
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager()
    for kind in ("daytona_v2", "daytona"):
        await ask_kind_move([computer_id], kind)
        assert await manager.run_asked_kind_moves() == 1
        await _rest(test_db_pool, computer_id)

    row = await get_computer(computer_id)
    assert (row["kind"], row["provider_ref"]) == ("daytona", OLD_REF)
    assert "moved_from" not in row["config"]
    manager._back_up_stopped_sandbox.assert_awaited_once()
    assert await _given_up(test_db_pool) == []


@pytest.mark.parametrize("after", [("tmp", "Y"), ("X", None)])
async def test_an_undo_is_refused_once_a_failed_start_settled_other_folders(
    seed_user, test_db_pool, after
):
    computer_id = await _resting(seed_user, test_db_pool)
    # Renamed to each other's names while stopped: on the disk they wait where they were.
    ids = [
        str((await _sql(
            test_db_pool,
            "INSERT INTO workspaces (workspace_id, user_id, name, status, computer_id, dir_name)"
            " VALUES (gen_random_uuid(), %s, %s, 'stopped', %s, %s) RETURNING workspace_id",
            seed_user["user_id"], name, computer_id, folder,
        ))[0]["workspace_id"])
        for name, folder in (("Y", "X"), ("X", "Y"))
    ]
    manager = _manager()
    await ask_kind_move([computer_id], "daytona_v2")
    assert await manager.run_asked_kind_moves() == 1
    # What a first start does before the sandbox it then fails to finish.
    for workspace_id, folder in zip(ids, after, strict=True):
        await _sql(
            test_db_pool, "UPDATE workspaces SET dir_name=%s WHERE workspace_id=%s",
            folder, workspace_id,
        )
    await _rest(test_db_pool, computer_id)
    await ask_kind_move([computer_id], "daytona")
    assert await manager.run_asked_kind_moves() == 0
    row = await get_computer(computer_id)
    assert row["kind"] == "daytona_v2"
    assert "its folders changed" in row["config"]["kind_move"]["error"]


async def test_a_sandbox_a_computer_names_is_never_swept(seed_user, test_db_pool):
    await _resting(seed_user, test_db_pool)
    for ref in (OLD_REF, "left"):
        await abandoned_sandboxes.record("daytona", ref, "test")
    due = await abandoned_sandboxes.claim_due(retry_after=timedelta(minutes=1), limit=10)
    assert [row["ref"] for row in due] == ["left"]


async def test_a_computer_resized_since_its_move_is_not_put_back_on_the_old_size(
    seed_user, test_db_pool
):
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager()
    await ask_kind_move([computer_id], "daytona_v2")
    await manager.run_asked_kind_moves()
    await _sql(
        test_db_pool, "UPDATE computers SET resource_tier='max' WHERE computer_id=%s", computer_id
    )
    await _rest(test_db_pool, computer_id)
    await ask_kind_move([computer_id], "daytona")
    assert await manager.run_asked_kind_moves() == 0
    row = await get_computer(computer_id)
    assert row["kind"] == "daytona_v2"
    assert "KindMoveRefused" in row["config"]["kind_move"]["error"]


async def test_moving_back_after_a_start_gives_up_the_first_original(seed_user, test_db_pool):
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager()
    await ask_kind_move([computer_id], "daytona_v2")
    await manager.run_asked_kind_moves()
    await _start_on(test_db_pool, computer_id, NEW_REF)
    await ask_kind_move([computer_id], "daytona")
    assert await manager.run_asked_kind_moves() == 1

    row = await get_computer(computer_id)
    assert (row["kind"], row["provider_ref"]) == ("daytona", NEW_REF)
    assert row["config"]["moved_from"]["provider_ref"] == NEW_REF
    assert manager._back_up_stopped_sandbox.await_count == 2
    assert await _given_up(test_db_pool) == [("daytona", OLD_REF)]
    # Each it left keeps its disk alone: no sweep looks at it again.
    assert manager.released == [OLD_REF, NEW_REF]


async def test_an_original_outlives_no_worker_that_dies_as_it_moves_on(seed_user, test_db_pool):
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager()
    await ask_kind_move([computer_id], "daytona_v2")
    await manager.run_asked_kind_moves()
    await _start_on(test_db_pool, computer_id, NEW_REF)
    await ask_kind_move([computer_id], "daytona")
    manager._end_replaced_usage_run = AsyncMock(side_effect=asyncio.CancelledError)
    with pytest.raises(asyncio.CancelledError):
        await manager.run_asked_kind_moves()

    assert (await get_computer(computer_id))["kind"] == "daytona"
    assert await _given_up(test_db_pool) == [("daytona", OLD_REF)]


async def test_removing_a_moved_computer_gives_up_what_it_left(seed_user, test_db_pool):
    await create_computer(seed_user["user_id"], kind="daytona", name="Primary", is_primary=True)
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager()
    manager._teardown_machine = AsyncMock()
    await ask_kind_move([computer_id], "daytona_v2")
    await manager.run_asked_kind_moves()
    await manager.remove_computer(computer_id)
    assert await _given_up(test_db_pool) == [("daytona", OLD_REF)]


async def test_who_may_be_asked_to_move(seed_user, test_db_pool):
    always_on = await _resting(seed_user, test_db_pool, ref="a", name="Always on")
    there = await _resting(seed_user, test_db_pool, ref="b", name="There already")
    fresh = await _resting(seed_user, test_db_pool, ref="c", name="Just stopped")
    await _sql(test_db_pool, "UPDATE computers SET is_always_on=TRUE WHERE computer_id=%s", always_on)
    await _sql(test_db_pool, "UPDATE computers SET kind='daytona_v2' WHERE computer_id=%s", there)
    await _sql(test_db_pool, "UPDATE computers SET stopped_at=NOW() WHERE computer_id=%s", fresh)
    assert await ask_kind_move([always_on, there, fresh], "daytona_v2") == [fresh]
    assert await list_due_kind_moves() == []
    assert await withdraw_kind_move([always_on, fresh]) == [fresh]
    assert "kind_move" not in (await get_computer(fresh))["config"]


async def test_a_move_leaves_no_sandbox_running(seed_user, test_db_pool):
    """The backup's own stop is best effort, and nothing looks at the old
    sandbox once the row is on another kind."""
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager()
    manager.left_state = RuntimeState.RUNNING
    manager.stop_left.side_effect = RuntimeError("the daemon refused")
    await ask_kind_move([computer_id], "daytona_v2")
    assert await manager.run_asked_kind_moves() == 0
    row = await get_computer(computer_id)
    assert (row["kind"], row["status"]) == ("daytona", "stopped")
    assert "the daemon refused" in row["config"]["kind_move"]["error"]

    manager.stop_left.side_effect = None
    await _rest(test_db_pool, computer_id)
    await ask_kind_move([computer_id], "daytona_v2")
    assert await manager.run_asked_kind_moves() == 1
    assert manager.stop_left.await_count == 2


async def test_a_provider_that_does_not_say_gone_refuses_the_move(seed_user, test_db_pool):
    """The next start would find the old ref neither there nor gone, for ever."""
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager(says=SandboxFailureKind.UNKNOWN)
    await ask_kind_move([computer_id], "daytona_v2")
    assert await manager.run_asked_kind_moves() == 0
    manager._back_up_stopped_sandbox.assert_not_awaited()
    assert (await get_computer(computer_id))["kind"] == "daytona"


async def test_a_kind_its_first_start_would_be_refused_on_is_refused(
    seed_user, test_db_pool, monkeypatch
):
    monkeypatch.setattr("src.config.env.HOST_MODE", "platform")
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager()
    manager.config.sandbox.platform_secrets = [
        PlatformSecretDefinition(
            source_env_var="FMP_API_KEY", sandbox_env_var="FMP_API_KEY",
            name_suffix="fmp", description="", hosts=("example.com",),
        )
    ]
    await ask_kind_move([computer_id], "docker")
    assert await manager.run_asked_kind_moves() == 0
    row = await get_computer(computer_id)
    assert row["kind"] == "daytona"
    assert "docker cannot hold platform Secrets" in row["config"]["kind_move"]["error"]


async def test_a_server_without_the_new_kinds_key_refuses(seed_user, test_db_pool):
    computer_id = await _resting(seed_user, test_db_pool)
    manager = _manager()
    manager.config.sandbox.daytona_v2.api_key = ""
    await ask_kind_move([computer_id], "daytona_v2")
    assert await manager.run_asked_kind_moves() == 0
    manager._back_up_stopped_sandbox.assert_not_awaited()
    assert (await get_computer(computer_id))["kind"] == "daytona"
