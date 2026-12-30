"""What the server carries out for a computer after the request that asked:
removing it once its workspaces and Home have moved off it, and making a new
computer primary once its first start completes. Both are kept on the
computer's row, so these run on Postgres, a fresh manager standing in for a
worker after a restart.
"""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.agent import AgentConfig, SkillsConfig
from harness.config.core import (
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)
from src.server.database import workspace as workspaces
from src.server.database.computer import create_computer, get_computer
from src.server.database.workspace_move import (
    advance_workspace_move,
    commit_workspace_move,
    finish_workspace_move,
    stage_workspace_move,
)
from src.server.database.workspace_names import HOME_FOLDER
from src.server.models.computer import ComputerKeyRemoval
from src.server.services.removal_moves import RemovalPlan
from src.server.services.ssh_removal import MachineLeft
from src.server.services.workspace_manager import WorkspaceManager
from src.server.services.workspace_move import move_error_detail

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

_SCHEDULE = "src.server.services.computer_manager._move.schedule_start"


def _manager() -> WorkspaceManager:
    manager = WorkspaceManager(
        AgentConfig(
            security=SecurityConfig(),
            logging=LoggingConfig(),
            mcp=MCPConfig(),
            sandbox=SandboxConfig(provider="docker"),
            filesystem=FilesystemConfig(),
            skills=SkillsConfig(enabled=False),
        )
    )
    # Retiring a computer tears its sandbox down; there is none here.
    manager._teardown_machine = AsyncMock()
    return manager


async def _computer(user_id, name, *, primary=False, kind="docker", config=None) -> str:
    row = await create_computer(
        user_id,
        kind=kind,
        name=name,
        is_primary=primary,
        status="running",
        provider_ref=f"follow-up-{uuid.uuid4()}",
        config=config,
    )
    return str(row["computer_id"])


async def _home_on(user_id, computer_id) -> str:
    home = str((await workspaces.get_or_create_home_workspace(user_id))["workspace_id"])
    assert await workspaces.bind_workspace_to_computer(
        home, computer_id, expected_computer_id=None, dir_name=HOME_FOLDER
    )
    return home


async def _commit(move) -> None:
    """Run Home's move to its end as its runner would, short of the files."""
    move_id, runner = str(move["move_id"]), str(move["runner_id"])
    assert await advance_workspace_move(move_id, runner, "backing_up")
    assert await stage_workspace_move(
        move_id, runner, source_folder=HOME_FOLDER, leftovers_path=None
    )
    assert await commit_workspace_move(move_id, runner)
    assert await finish_workspace_move(move_id, runner, "done")


async def _fail(move, code) -> None:
    move_id, runner = str(move["move_id"]), str(move["runner_id"])
    assert await finish_workspace_move(
        move_id, runner, "failed", error=move_error_detail(code)
    )


def _home_goes(new) -> RemovalPlan:
    return RemovalPlan(home_to=new, from_backup=True)


async def _removing_primary(user_id):
    old = await _computer(user_id, "Old Mac", primary=True, kind="ssh")
    new = await _computer(user_id, "Cloud")
    home = await _home_on(user_id, old)
    return old, new, home


# ---------------------------------------------------------------------------
# Removing the primary with home_to
# ---------------------------------------------------------------------------


async def test_removing_the_primary_moves_home_then_removes_it(seed_user):
    """The move's runner settles the removal as it ends."""
    user_id = seed_user["user_id"]
    old, new, home = await _removing_primary(user_id)
    manager = _manager()
    manager.run_accepted_move = AsyncMock(side_effect=_commit)
    scheduled = MagicMock()

    left = MachineLeft(
        key=ComputerKeyRemoval(outcome="unreached", fingerprint="SHA256:abc"),
        tunnel_released=True,
    )
    with patch(_SCHEDULE, scheduled), patch(
        "src.server.services.ssh_removal.leave_machine", AsyncMock(return_value=left)
    ) as leave:
        move = await manager.move_then_remove(await get_computer(old), _home_goes(new))
        assert move is not None
        waiting = (await get_computer(old))["config"]["removal"]
        assert waiting["state"] == "waiting_for_home"
        assert waiting["move_id"] == str(move["move_id"])

        _key, run = scheduled.call_args.args
        await run()

    assert str((await workspaces.get_workspace(home))["computer_id"]) == new
    assert (await get_computer(new))["is_primary"] is True
    assert await get_computer(old) is None
    leave.assert_awaited_once()
    manager._teardown_machine.assert_awaited_once()
    # What it left on the machine is told off the row it leaves.
    gone = await get_computer(old, include_deleted=True)
    assert gone["config"]["removal"]["state"] == "removed"
    assert gone["config"]["removal"]["removed"]["key"] == {
        "outcome": "unreached",
        "used_by": None,
        "fingerprint": "SHA256:abc",
        "comment": None,
    }


async def test_removing_a_primary_that_is_away_restores_home_from_its_backup(
    seed_user, test_db_pool
):
    """A machine that can't be reached can't hand Home's files over."""
    user_id = seed_user["user_id"]
    old, new, home = await _removing_primary(user_id)
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "INSERT INTO workspace_files (workspace_id, file_path, file_name, file_size)"
            " VALUES (%s, 'notes.md', 'notes.md', 1)",
            (home,),
        )

    with patch(_SCHEDULE, MagicMock()), patch(
        "src.server.services.ssh_tunnel_reach.computer_unreachable",
        AsyncMock(side_effect=lambda computer: str(computer["computer_id"]) == old),
    ):
        move = await _manager().move_then_remove(await get_computer(old), _home_goes(new))

    assert move["from_backup"] is True


async def test_a_removal_waiting_on_home_survives_a_restart(seed_user):
    """The worker that accepted it went before the move ended; another
    worker's sweep finds the move committed and removes the computer."""
    user_id = seed_user["user_id"]
    old, new, home = await _removing_primary(user_id)
    with patch(_SCHEDULE, MagicMock()):
        move = await _manager().move_then_remove(await get_computer(old), _home_goes(new))
    await _commit(move)

    after_restart = _manager()
    left = MachineLeft(key=None, tunnel_released=True)
    with patch(
        "src.server.services.ssh_removal.leave_machine", AsyncMock(return_value=left)
    ):
        await after_restart.remove_after_moves()

    assert str((await workspaces.get_workspace(home))["computer_id"]) == new
    assert await get_computer(old) is None


async def test_a_move_that_fails_leaves_the_computer_and_says_so(seed_user):
    user_id = seed_user["user_id"]
    old, new, home = await _removing_primary(user_id)
    with patch(_SCHEDULE, MagicMock()):
        move = await _manager().move_then_remove(await get_computer(old), _home_goes(new))
    await _fail(move, "source_unavailable")

    manager = _manager()
    await manager.remove_after_moves()

    row = await get_computer(old)
    assert row is not None and row["is_primary"] is True
    assert row["config"]["removal"] == {
        "state": "home_did_not_move",
        "move_id": str(move["move_id"]),
        "error": {
            "code": "source_unavailable",
            "message": move_error_detail("source_unavailable")["message"],
        },
    }
    assert str((await workspaces.get_workspace(home))["computer_id"]) == old
    manager._teardown_machine.assert_not_awaited()
    # Settled once: a later pass finds nothing waiting.
    await manager.remove_after_moves()
    assert (await get_computer(old))["config"]["removal"]["state"] == "home_did_not_move"


async def test_a_move_still_running_is_left_alone(seed_user):
    user_id = seed_user["user_id"]
    old, new, _ = await _removing_primary(user_id)
    with patch(_SCHEDULE, MagicMock()):
        await _manager().move_then_remove(await get_computer(old), _home_goes(new))

    manager = _manager()
    await manager.remove_after_moves()

    row = await get_computer(old)
    assert row["config"]["removal"]["state"] == "waiting_for_home"
    manager._teardown_machine.assert_not_awaited()


async def test_the_owner_s_checks_run_with_home_leaving(seed_user):
    """Home on the primary and its being primary refuse nothing once Home is
    leaving; a workspace the owner was not shown still does."""
    user_id = seed_user["user_id"]
    old, _, _ = await _removing_primary(user_id)
    manager = _manager()
    computer = await get_computer(old)

    assert await manager.removal_refusal(computer) == "primary"
    assert await manager.removal_refusal(computer, home_leaves=True) is None
    research = await workspaces.create_workspace_on_computer(user_id, "Research", old)
    assert await manager.removal_refusal(computer, home_leaves=True) == "has_workspaces"
    assert (
        await manager.removal_refusal(
            computer, [str(research["workspace_id"])], home_leaves=True
        )
        is None
    )


# ---------------------------------------------------------------------------
# Removing a computer whose workspaces move first
# ---------------------------------------------------------------------------


async def _workspace_on(user_id, name, computer_id) -> str:
    row = await workspaces.create_workspace_on_computer(user_id, name, computer_id)
    return str(row["workspace_id"])


async def _commit_folder(move) -> None:
    move_id, runner = str(move["move_id"]), str(move["runner_id"])
    assert await advance_workspace_move(move_id, runner, "backing_up")
    assert await stage_workspace_move(
        move_id, runner, source_folder=move["source_folder"], leftovers_path=None
    )
    assert await commit_workspace_move(move_id, runner)
    assert await finish_workspace_move(move_id, runner, "done")


async def _where(workspace_id) -> str:
    return str((await workspaces.get_workspace(workspace_id))["computer_id"])


def _leaves_nothing():
    return patch(
        "src.server.services.ssh_removal.leave_machine",
        AsyncMock(return_value=MachineLeft(key=None, tunnel_released=True)),
    )


async def test_the_workspaces_move_one_by_one_then_home_then_it_is_removed(seed_user):
    """One move at a time, each started as the last is settled; the ones its
    owner chose to delete go with the computer, and Home goes last."""
    user_id = seed_user["user_id"]
    old, new, home = await _removing_primary(user_id)
    kept = [await _workspace_on(user_id, name, old) for name in ("Research", "Earnings")]
    dropped = await _workspace_on(user_id, "Scratch", old)
    manager = _manager()
    moved: list[str] = []

    async def run_move(move):
        # What a client reading the removal sees while this one runs.
        intent = (await get_computer(old))["config"]["removal"]
        assert intent["move_id"] == str(move["move_id"])
        if intent["state"] == "moving_workspaces":
            assert intent["workspace_id"] == str(move["workspace_id"])
            assert (intent["moved"], intent["to_move"]) == (len(moved), 2)
        else:
            assert intent["state"] == "waiting_for_home"
        moved.append(str(move["workspace_id"]))
        await _commit_folder(move)

    manager.run_accepted_move = AsyncMock(side_effect=run_move)
    scheduled = MagicMock()
    with (
        patch(_SCHEDULE, scheduled),
        _leaves_nothing(),
        patch("src.server.services.activity.record") as record,
    ):
        assert await manager.move_then_remove(
            await get_computer(old),
            RemovalPlan(
                move_to=new, move_workspaces=kept, home_to=new, delete_workspaces=[dropped]
            ),
        )
        for ran in range(3):
            assert scheduled.call_count == ran + 1
            _key, run = scheduled.call_args.args
            await run()

    assert moved == [*kept, home]
    assert [await _where(w) for w in moved] == [new, new, new]
    assert (await get_computer(new))["is_primary"] is True
    assert await get_computer(old) is None
    gone = (await get_computer(old, include_deleted=True))["config"]["removal"]
    assert (gone["state"], gone["moved"], gone["to_move"]) == ("removed", 2, 2)
    # In the log as a removal answering at once is.
    record.assert_called_once()
    assert record.call_args.args == (user_id, "computer.removed")
    assert record.call_args.kwargs["detail"]["workspaces_deleted"] == 1
    assert gone["removed"]["workspaces_deleted"] == [dropped]


async def test_a_workspace_that_cannot_move_keeps_the_computer_and_the_rest(seed_user):
    user_id = seed_user["user_id"]
    old, new, home = await _removing_primary(user_id)
    first, second, third = [
        await _workspace_on(user_id, name, old) for name in ("One", "Two", "Three")
    ]
    manager = _manager()
    with patch(_SCHEDULE, MagicMock()):
        move = await manager.move_then_remove(
            await get_computer(old),
            RemovalPlan(move_to=new, move_workspaces=[first, second, third], home_to=new),
        )
        await _commit_folder(move)
        # The worker went as the first ended: another one's sweep goes on.
        manager = _manager()
        starting = manager.move_for_removal
        started = []

        async def start(*args, **kwargs):
            started.append(await starting(*args, **kwargs))
            return started[-1]

        manager.move_for_removal = start
        await manager.remove_after_moves()
        assert [str(m["workspace_id"]) for m in started] == [second]
        await _fail(started[0], "no_room")
        await manager.remove_after_moves()

    removal = (await get_computer(old))["config"]["removal"]
    assert (removal["state"], removal["workspace_id"]) == ("workspaces_not_moved", second)
    assert (removal["moved"], removal["to_move"]) == (1, 3)
    assert removal["workspace_name"] == "Two"
    assert removal["error"]["code"] == "no_room"
    assert [await _where(w) for w in (first, second, third, home)] == [new, old, old, old]
    assert (await get_computer(old))["is_primary"] is True
    manager._teardown_machine.assert_not_awaited()


async def test_a_refusal_midway_names_the_workspace_it_stopped_at(seed_user):
    """Work started on the computer between two moves holds the next one."""
    user_id = seed_user["user_id"]
    old, new = await _computer(user_id, "Old", kind="ssh"), await _computer(
        user_id, "Cloud", primary=True
    )
    first, second = [await _workspace_on(user_id, name, old) for name in ("One", "Two")]
    manager = _manager()
    with patch(_SCHEDULE, MagicMock()):
        move = await manager.move_then_remove(
            await get_computer(old), RemovalPlan(move_to=new, move_workspaces=[first, second])
        )
        await _commit_folder(move)
        with patch(
            "src.server.database.workspace_move.workspace_has_live_runs",
            AsyncMock(return_value=True),
        ):
            await manager.remove_after_moves()

    removal = (await get_computer(old))["config"]["removal"]
    assert (removal["state"], removal["workspace_id"]) == ("workspaces_not_moved", second)
    assert removal["error"]["code"] == "turn_active"
    assert [await _where(first), await _where(second)] == [new, old]


async def test_a_workspace_deleted_meanwhile_is_passed_over(seed_user):
    user_id = seed_user["user_id"]
    old, new = await _computer(user_id, "Old", kind="ssh"), await _computer(
        user_id, "Cloud", primary=True
    )
    first, second = [await _workspace_on(user_id, name, old) for name in ("One", "Two")]
    manager = _manager()
    with patch(_SCHEDULE, MagicMock()), _leaves_nothing():
        move = await manager.move_then_remove(
            await get_computer(old), RemovalPlan(move_to=new, move_workspaces=[first, second])
        )
        await _commit_folder(move)
        await workspaces.delete_workspace(second)
        await manager.remove_after_moves()

    assert await get_computer(old) is None
    assert await _where(first) == new


async def _two_leaving(user_id):
    old, new = await _computer(user_id, "Old", kind="ssh"), await _computer(
        user_id, "Cloud", primary=True
    )
    ids = [await _workspace_on(user_id, name, old) for name in ("One", "Two")]
    return old, new, ids


async def test_a_worker_that_lost_the_removal_starts_no_move_over_it(seed_user, test_db_pool):
    """One stalled past its lease, the removal since carried on by another
    worker and then cancelled by its owner."""
    from src.server.database.computer import take_removal_intent
    from src.server.database.workspace_move import MoveRefused, cancel_workspace_move

    user_id = seed_user["user_id"]
    old, new, (first, second) = await _two_leaving(user_id)
    stalled = _manager()
    with patch(_SCHEDULE, MagicMock()):
        move = await stalled.move_then_remove(
            await get_computer(old), RemovalPlan(move_to=new, move_workspaces=[first, second])
        )
        await _commit_folder(move)
        taken_at = await take_removal_intent(old, str(move["move_id"]))
        row = await get_computer(old)
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE computers SET config = jsonb_set(config, '{removal,taken_at}',"
                " to_jsonb((NOW() - INTERVAL '1 hour')::text)) WHERE computer_id = %s",
                (old,),
            )
        await _manager().remove_after_moves()
        assert await cancel_workspace_move(second, user_id)
        await _manager().remove_after_moves()
        ended = (await get_computer(old))["config"]["removal"]
        assert (ended["state"], ended["error"]["code"]) == ("workspaces_not_moved", "cancelled")

        step = await stalled._next_step(
            row, RemovalPlan(move_to=new, move_workspaces=[second], moved=1, to_move=2)
        )
        with pytest.raises(MoveRefused, match="superseded"):
            await stalled._start_step(row, step, taken_at)

    assert (await get_computer(old))["config"]["removal"] == ended
    assert await _where(second) == old


async def test_only_the_removal_moves_workspaces_off_a_computer_it_waits_on(seed_user):
    """Between its moves the user has none under way. One claimed from another
    tab then left behind what only the removal's own backup takes, and the
    removal passed it over as gone and deleted the disk."""
    from src.server.database.computer import end_removal_intent, take_removal_intent
    from src.server.database.workspace_move import MoveRefused, claim_workspace_move

    user_id = seed_user["user_id"]
    old, new, (first, second) = await _two_leaving(user_id)
    manager = _manager()

    plan = RemovalPlan(move_to=new, move_workspaces=[first, second])
    with patch(_SCHEDULE, MagicMock()):
        move = await manager.move_then_remove(await get_computer(old), plan)
        await _commit_folder(move)
        with pytest.raises(MoveRefused, match="move_in_progress"):
            await claim_workspace_move(
                user_id=user_id, workspace_id=second, target_computer_id=new
            )

        # Asked for anew while a worker settles it, which may be deleting by
        # now; once it lets go, the owner's word replaces it.
        taken_at = await take_removal_intent(old, str(move["move_id"]))
        again = RemovalPlan(move_to=new, move_workspaces=[second])
        with pytest.raises(MoveRefused, match="move_in_progress"):
            await manager.move_then_remove(await get_computer(old), again)
        assert await end_removal_intent(old, taken_at)
        assert await manager.move_then_remove(await get_computer(old), again)


async def test_a_worker_that_lost_the_removal_deletes_nothing_more(seed_user, test_db_pool):
    """Each workspace deleted takes a last backup, so a removal can outlast
    its lease with nothing wrong. It holds on as it goes; once another has
    it, the workspaces left are the other's to decide on."""
    from src.server.database.computer import removal_held

    user_id = seed_user["user_id"]
    old, new, (first, second) = await _two_leaving(user_id)
    third = await _workspace_on(user_id, "Three", old)
    manager = _manager()
    removal = {}

    async def delete(workspace_id, **_):
        removal[str(workspace_id)] = (await get_computer(old))["config"]["removal"]
        await workspaces.delete_workspace(workspace_id)
        # Taken by another once the first has gone.
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE computers SET config = jsonb_set(config, '{removal,taken_at}',"
                " to_jsonb(clock_timestamp()::text)) WHERE computer_id = %s",
                (old,),
            )

    manager.delete_workspace = delete
    with patch(_SCHEDULE, MagicMock()), _leaves_nothing():
        move = await manager.move_then_remove(
            await get_computer(old),
            RemovalPlan(move_to=new, move_workspaces=[first], delete_workspaces=[second, third]),
        )
        await _commit_folder(move)
        await manager.remove_after_moves()

    assert len(removal) == 1 and removal_held(next(iter(removal.values())))
    row = await get_computer(old)
    assert row is not None and row["config"]["removal"]["state"] == "moving_workspaces"
    left = {second, third} - set(removal)
    assert [await _where(i) for i in left] == [old]


async def test_a_removal_lost_during_a_last_backup_leaves_that_workspace(seed_user, test_db_pool):
    """The backup outlasted the lease, and its owner asked anew for the
    workspace to move."""
    user_id = seed_user["user_id"]
    old, new, (first, second) = await _two_leaving(user_id)
    manager = _manager()

    async def backup(workspace_id, **_):
        assert workspace_id == second
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE computers SET config = jsonb_set(config, '{removal,taken_at}',"
                " to_jsonb(clock_timestamp()::text)) WHERE computer_id = %s",
                (old,),
            )

    manager.backup_project_files = backup
    with patch(_SCHEDULE, MagicMock()), _leaves_nothing():
        move = await manager.move_then_remove(
            await get_computer(old),
            RemovalPlan(move_to=new, move_workspaces=[first], delete_workspaces=[second]),
        )
        await _commit_folder(move)
        await manager.remove_after_moves()

    assert await _where(second) == old
    assert (await get_computer(old))["config"]["removal"]["state"] == "moving_workspaces"


async def test_home_leaves_from_its_backup_only_as_the_removal_decided(seed_user):
    """Read again as Home's move started, a machine that went away in between
    sent Home off its last backup without its owner having agreed."""
    user_id = seed_user["user_id"]
    old, new, _ = await _removing_primary(user_id)
    reach = AsyncMock(side_effect=[False, False, True, True])
    with (
        patch(_SCHEDULE, MagicMock()),
        patch("src.server.services.ssh_tunnel_reach.computer_unreachable", reach),
    ):
        move = await _manager().move_then_remove(
            await get_computer(old), RemovalPlan(home_to=new, from_backup=False)
        )
    assert move["from_backup"] is False


async def test_the_files_over_a_limit_are_read_off_the_backup(seed_user, test_db_pool):
    from src.server.database.workspace_file import list_files_over

    user_id = seed_user["user_id"]
    workspace = await _workspace_on(user_id, "Big", await _computer(user_id, "Cloud", primary=True))
    async with test_db_pool.connection() as conn:
        for name, size in (("at.bin", 100), ("over.bin", 101)):
            await conn.execute(
                "INSERT INTO workspace_files (workspace_id, file_path, file_name, file_size)"
                " VALUES (%s, %s, %s, %s)",
                (workspace, name, name, size),
            )
    assert await list_files_over(workspace, 100) == [("over.bin", 101)]


@pytest.mark.parametrize("agreed", [False, True])
async def test_a_machine_lost_midway_is_left_only_for_backups_its_owner_agreed_to(
    seed_user, test_db_pool, agreed
):
    user_id = seed_user["user_id"]
    old, new, (first, second) = await _two_leaving(user_id)
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "INSERT INTO workspace_files (workspace_id, file_path, file_name, file_size)"
            " VALUES (%s, 'notes.md', 'notes.md', 1)",
            (second,),
        )
    with patch(_SCHEDULE, MagicMock()):
        move = await _manager().move_then_remove(
            await get_computer(old),
            RemovalPlan(move_to=new, move_workspaces=[first, second], from_backup=agreed),
        )
        await _commit_folder(move)
        with patch(
            "src.server.services.ssh_tunnel_reach.computer_unreachable",
            AsyncMock(side_effect=lambda computer: str(computer["computer_id"]) == old),
        ):
            await _manager().remove_after_moves()

    removal = (await get_computer(old))["config"]["removal"]
    if agreed:
        assert (removal["state"], removal["workspace_id"]) == ("moving_workspaces", second)
    else:
        assert (removal["state"], removal["workspace_id"]) == ("workspaces_not_moved", second)
        assert (removal["moved"], removal["error"]["code"]) == (1, "source_unavailable")
    assert await _where(second) == old


async def test_moves_sure_to_be_refused_are_told_before_any_work_is_stopped(seed_user):
    from src.server.database.computer import set_computer_files_backup
    from src.server.database.workspace_move import MoveRefused

    user_id = seed_user["user_id"]
    old, new, (first, second) = await _two_leaving(user_id)
    manager = _manager()
    plan = RemovalPlan(move_to=new, move_workspaces=[first], home_to=new)
    computer = await get_computer(old)
    await manager.check_removal_moves(computer, plan)

    async def refused(plan) -> str:
        with pytest.raises(MoveRefused) as e:
            await manager.check_removal_moves(computer, plan)
        return e.value.code

    mac = await _computer(user_id, "Mac", kind="ssh")
    await set_computer_files_backup(mac, False)
    assert await refused(plan.model_copy(update={"home_to": mac})) == "not_backed_up"
    assert await refused(plan.model_copy(update={"move_to": str(uuid.uuid4())})) == (
        "target_unavailable"
    )
    with patch(
        "src.server.services.ssh_tunnel_reach.computer_unreachable",
        AsyncMock(side_effect=lambda row: str(row["computer_id"]) == new),
    ):
        assert await refused(plan) == "target_unreachable"
    with patch(_SCHEDULE, MagicMock()):
        await manager.move_then_remove(await get_computer(old), plan)
    assert await refused(plan) == "move_in_progress"
    # One that moves nothing has no move to wait for.
    await manager.check_removal_moves(computer, RemovalPlan(delete_workspaces=[second]))


async def test_a_removal_held_by_a_worker_is_told_before_any_work_is_stopped(seed_user):
    """Its last move is done, so chats run in what stays, and a worker that
    went midway holds it until its lease lapses."""
    from src.server.database.computer import take_removal_intent
    from src.server.database.workspace_move import MoveRefused

    user_id = seed_user["user_id"]
    old, new, (first, second) = await _two_leaving(user_id)
    manager = _manager()
    plan = RemovalPlan(move_to=new, move_workspaces=[first, second])
    with patch(_SCHEDULE, MagicMock()):
        move = await manager.move_then_remove(await get_computer(old), plan)
    await _commit_folder(move)
    computer = await get_computer(old)
    # Held by no one, its owner may ask for it anew.
    await manager.check_removal_moves(computer, plan)

    assert await take_removal_intent(old, str(move["move_id"]))
    for refuse in (manager.check_removal_moves, manager.move_then_remove):
        with pytest.raises(MoveRefused, match="move_in_progress"):
            await refuse(computer, plan)


async def test_a_source_sure_to_refuse_is_told_before_any_work_is_stopped(seed_user, test_db_pool):
    from src.server.database.workspace_move import MoveRefused

    user_id = seed_user["user_id"]
    old, new, (first, second) = await _two_leaving(user_id)
    home = await _home_on(user_id, old)
    computer = await get_computer(old)
    manager = _manager()
    plan = RemovalPlan(move_to=new, move_workspaces=[first, second])

    async def refused(**change) -> tuple:
        with pytest.raises(MoveRefused) as e:
            await manager.check_removal_moves(computer, plan.model_copy(update=change))
        return e.value.code, e.value.workspace_name

    assert await refused(move_to=old) == ("same_computer", "One")
    assert await refused(move_workspaces=[first, home]) == ("not_movable", "Home")
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "INSERT INTO workspace_files (workspace_id, file_path, file_name, file_size)"
            " VALUES (%s, 'notes.md', 'notes.md', 1)",
            (first,),
        )
    with patch(
        "src.server.services.ssh_tunnel_reach.computer_unreachable",
        AsyncMock(side_effect=lambda computer: str(computer["computer_id"]) == old),
    ):
        assert await refused() == ("source_unavailable", "One")
        assert await refused(from_backup=True) == ("no_backup", "Two")
        assert (await refused(from_backup=True, move_workspaces=[first], home_to=new))[0] == (
            "no_backup"
        )
        await manager.check_removal_moves(
            computer, plan.model_copy(update={"from_backup": True, "move_workspaces": [first]})
        )


# ---------------------------------------------------------------------------
# Make primary, asked with the create
# ---------------------------------------------------------------------------


async def _new_mac(user_id, *, files_backup=True) -> str:
    row = await create_computer(
        user_id,
        kind="ssh",
        name="This Mac",
        is_primary=True,
        status="running",
        provider_ref=f"follow-up-{uuid.uuid4()}",
        config={"make_primary": {"state": "pending"}},
        files_backup=files_backup,
    )
    return str(row["computer_id"])


async def test_a_new_mac_becomes_primary_once_its_first_start_completes(seed_user):
    user_id = seed_user["user_id"]
    cloud = await _computer(user_id, "Cloud", primary=True)
    home = await _home_on(user_id, cloud)
    mac = await _new_mac(user_id)
    assert (await get_computer(mac))["is_primary"] is False
    manager = _manager()
    manager.run_accepted_move = AsyncMock(side_effect=_commit)
    scheduled = MagicMock()

    with patch(_SCHEDULE, scheduled):
        await manager.apply_make_primary_intent(mac, user_id)
        _key, run = scheduled.call_args.args
        await run()

    row = await get_computer(mac)
    assert row["is_primary"] is True
    assert "make_primary" not in row["config"]
    assert str((await workspaces.get_workspace(home))["computer_id"]) == mac


async def test_make_primary_asked_with_the_create_survives_a_restart(seed_user):
    """The worker the start completed on went before applying it: another
    worker's sweep finds it pending on a running computer."""
    user_id = seed_user["user_id"]
    await _computer(user_id, "Cloud", primary=True)
    await workspaces.get_or_create_home_workspace(user_id)
    mac = await _new_mac(user_id)

    await _manager().apply_pending_make_primary()

    row = await get_computer(mac)
    assert row["is_primary"] is True
    assert "make_primary" not in row["config"]


async def test_make_primary_that_cannot_apply_is_dropped_and_shown(seed_user):
    user_id = seed_user["user_id"]
    cloud = await _computer(user_id, "Cloud", primary=True)
    await _home_on(user_id, cloud)
    mac = await _new_mac(user_id, files_backup=False)

    await _manager().apply_make_primary_intent(mac, user_id)

    row = await get_computer(mac)
    assert row["is_primary"] is False
    assert row["config"]["make_primary"]["state"] == "dropped"
    assert row["config"]["make_primary"]["error"]["code"] == "not_backed_up"
    assert (await get_computer(cloud))["is_primary"] is True


async def test_a_make_primary_that_must_wait_stays_pending(seed_user):
    """Home's move refused for now (another move under way) is tried again."""
    user_id = seed_user["user_id"]
    cloud = await _computer(user_id, "Cloud", primary=True)
    other = await _computer(user_id, "Other")
    home = await _home_on(user_id, cloud)
    mac = await _new_mac(user_id)
    with patch(_SCHEDULE, MagicMock()):
        assert await _manager().make_primary(user_id, other)

        await _manager().apply_make_primary_intent(mac, user_id)

    intent = (await get_computer(mac))["config"]["make_primary"]
    assert intent["state"] == "pending" and "taken_at" not in intent
    assert intent["tried_at"]
    assert str((await workspaces.get_workspace(home))["computer_id"]) == cloud


async def test_a_make_primary_whose_worker_went_midway_is_taken_again(seed_user, test_db_pool):
    """Taken, it stays on the row; held past its lease it is pending again."""
    from src.server.database.computer import list_pending_make_primary, take_make_primary_intent

    user_id = seed_user["user_id"]
    await _computer(user_id, "Cloud", primary=True)
    mac = await _new_mac(user_id)

    assert await take_make_primary_intent(mac) is not None
    assert await take_make_primary_intent(mac) is None
    assert mac not in {str(r["computer_id"]) for r in await list_pending_make_primary()}

    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET config = jsonb_set(config, '{make_primary,taken_at}',"
            " to_jsonb((NOW() - interval '1 hour')::text)) WHERE computer_id = %s",
            (mac,),
        )
    assert mac in {str(r["computer_id"]) for r in await list_pending_make_primary()}
    await _manager().apply_pending_make_primary()

    row = await get_computer(mac)
    assert row["is_primary"] is True
    assert "make_primary" not in row["config"]


async def test_making_another_computer_primary_ends_a_pending_make_primary(seed_user):
    """The later choice stands: a new Mac still starting does not take Home
    back once it does."""
    user_id = seed_user["user_id"]
    cloud = await _computer(user_id, "Cloud", primary=True)
    other = await _computer(user_id, "Other")
    await _home_on(user_id, cloud)
    mac = await _new_mac(user_id)
    manager = _manager()
    manager.run_accepted_move = AsyncMock(side_effect=_commit)
    scheduled = MagicMock()

    with patch(_SCHEDULE, scheduled):
        await manager.make_primary(user_id, other)
        _key, run = scheduled.call_args.args
        await run()

    assert (await get_computer(other))["is_primary"] is True
    assert "make_primary" not in (await get_computer(mac))["config"]


async def test_a_removal_is_recorded_with_the_move_or_not_at_all(seed_user):
    from src.server.database.workspace_move import MoveRefused

    user_id = seed_user["user_id"]
    old, new, _ = await _removing_primary(user_id)
    third = await _computer(user_id, "Third")
    other = await _workspace_on(user_id, "Other", third)
    manager = _manager()
    with patch(_SCHEDULE, MagicMock()):
        move = await manager.move_then_remove(await get_computer(old), _home_goes(new))
        assert (await get_computer(old))["config"]["removal"]["move_id"] == str(move["move_id"])
        # A second removal meets the first move and records nothing of its own.
        with pytest.raises(MoveRefused):
            await manager.move_then_remove(
                await get_computer(third), RemovalPlan(move_to=new, move_workspaces=[other])
            )
    assert "removal" not in (await get_computer(third))["config"]


async def test_one_worker_at_a_time_settles_a_removal(seed_user):
    """The move's runner and every worker's sweep reach the same row."""
    from src.server.database.computer import take_removal_intent

    user_id = seed_user["user_id"]
    old, new, _ = await _removing_primary(user_id)
    with patch(_SCHEDULE, MagicMock()):
        move = await _manager().move_then_remove(await get_computer(old), _home_goes(new))
    await _commit(move)

    assert await take_removal_intent(old, str(move["move_id"])) is not None
    other_worker = _manager()
    await other_worker.remove_after_moves()

    assert await get_computer(old) is not None
    other_worker._teardown_machine.assert_not_awaited()


async def test_a_make_primary_taken_before_another_choice_does_not_undo_it(seed_user):
    """Taken, then ended by a Make primary of another computer while its
    worker checked the machine: applied late, it changes nothing."""
    from src.server.database.computer import take_make_primary_intent
    from src.server.database.workspace_move import MoveRefused, set_primary_computer

    user_id = seed_user["user_id"]
    await _computer(user_id, "Cloud", primary=True)
    other = await _computer(user_id, "Other")
    mac = await _new_mac(user_id)
    stamp = await take_make_primary_intent(mac)

    # Home is on no computer yet, so each flip lands at once.
    assert await set_primary_computer(user_id, other)
    with pytest.raises(MoveRefused) as refused:
        await set_primary_computer(user_id, mac, intent_taken_at=stamp)

    assert refused.value.code == "superseded"
    assert (await get_computer(other))["is_primary"] is True
    assert (await get_computer(mac))["is_primary"] is False


async def test_a_move_claimed_from_a_machine_home_has_left_is_refused(seed_user):
    """``from_backup`` was judged on the machine Home was on; Home on another
    since, the claim is refused to be read again rather than skip its files."""
    from src.server.database.workspace_move import MoveRefused, claim_workspace_move

    user_id = seed_user["user_id"]
    cloud = await _computer(user_id, "Cloud", primary=True)
    target = await _computer(user_id, "Target")
    home = await _home_on(user_id, cloud)

    with pytest.raises(MoveRefused) as refused:
        await claim_workspace_move(
            user_id=user_id,
            workspace_id=home,
            target_computer_id=target,
            make_primary=True,
            from_backup=True,
            expected_source=str(uuid.uuid4()),
        )

    assert refused.value.code == "move_in_progress"
