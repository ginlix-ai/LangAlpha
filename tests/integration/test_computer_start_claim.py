"""A start's writes fence on its own claim, against a real database.

A start the stuck-start reaper reverted may still be running on its worker.
Once another start has claimed the row, the first one's revert, renewal,
bind, promotion and failure record would each act on the second start unless
they match on the claim. These run the single statements on Postgres: the old
start is refused and the row stays the new start's.
"""

import asyncio
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest

from src.server.database.computer import (
    create_computer,
    get_computer,
    owns_start_claim,
    set_claimed_computer_resource_tier,
    touch_computer_starting,
    try_bind_computer_provider_ref,
    try_claim_computer_for_start,
    update_computer_status,
    update_ssh_runtime,
)
from src.server.database.workspace import (
    create_workspace_on_computer,
    update_workspace_status,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest.fixture(autouse=True)
def _quiet():
    with (
        patch("src.server.database.computer._publish_shadowed", AsyncMock()),
        patch("src.server.database.computer._note_usage", AsyncMock()),
        patch("src.server.database.workspace.publish_status_change", AsyncMock()),
        patch(
            "src.server.services.computer_usage.transitions.note_mirrored_status",
            AsyncMock(),
        ),
    ):
        yield


async def _stopped_computer(seed_user, test_db_pool, name):
    computer = await create_computer(seed_user["user_id"], kind="docker", name=name)
    computer_id = str(computer["computer_id"])
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='stopped', provider_ref='old-sandbox'"
            " WHERE computer_id=%s",
            (computer_id,),
        )
    return computer_id


async def _claim_id(test_db_pool, computer_id):
    async with test_db_pool.connection() as conn:
        cur = await conn.execute(
            "SELECT start_claim_id::text AS claim FROM computers WHERE computer_id=%s",
            (computer_id,),
        )
        return (await cur.fetchone())["claim"]


async def _reaped_then_claimed_again(seed_user, test_db_pool, name):
    """Start A claims, the reaper reverts it, start B claims: (id, A, B)."""
    computer_id = await _stopped_computer(seed_user, test_db_pool, name)
    first = await try_claim_computer_for_start(computer_id)
    # The reaper names no claim: it takes over whichever start is stuck.
    assert await update_computer_status(computer_id, "stopped", expected="starting")
    second = await try_claim_computer_for_start(computer_id)
    assert first["start_claim_id"] and second["start_claim_id"]
    assert first["start_claim_id"] != second["start_claim_id"]
    return computer_id, first["start_claim_id"], second["start_claim_id"]


async def _still_the_second_start(test_db_pool, computer_id, second):
    row = await get_computer(computer_id)
    assert row["status"] == "starting"
    assert row["provider_ref"] == "old-sandbox"
    assert await _claim_id(test_db_pool, computer_id) == second


async def test_the_claim_carries_its_id_and_no_other_read_does(seed_user, test_db_pool):
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Claim id")
    claimed = await try_claim_computer_for_start(computer_id)

    assert claimed["start_claim_id"] == await _claim_id(test_db_pool, computer_id)
    assert "start_claim_id" not in await get_computer(computer_id)


async def test_a_reaped_start_cannot_revert_the_next_one(seed_user, test_db_pool):
    computer_id, first, second = await _reaped_then_claimed_again(
        seed_user, test_db_pool, "Claim revert"
    )

    assert not await owns_start_claim(computer_id, first)
    assert await owns_start_claim(computer_id, second)
    refused = await update_computer_status(computer_id, "stopped", start_claim=first)

    assert refused is None
    await _still_the_second_start(test_db_pool, computer_id, second)
    assert await update_computer_status(computer_id, "stopped", start_claim=second)


async def test_a_reaped_starts_failure_does_not_land_on_the_next_one(
    seed_user, test_db_pool
):
    """The failure goes in the release's own write, so a start that fails
    after the reaper took it over leaves nothing on the next start's row,
    which the serializer would show and the client offer to repair."""
    computer_id, first, second = await _reaped_then_claimed_again(
        seed_user, test_db_pool, "Claim failure"
    )
    failure = {"code": "start_failed", "message": "Not reachable", "owner": None}

    refused = await update_computer_status(
        computer_id, "stopped", start_claim=first, start_failure=failure
    )

    assert refused is None
    await _still_the_second_start(test_db_pool, computer_id, second)
    assert (await get_computer(computer_id))["start_failure"] is None
    released = await update_computer_status(
        computer_id, "stopped", start_claim=second, start_failure=failure
    )
    assert released["status"] == "stopped"
    assert released["start_failure"]["code"] == "start_failed"
    assert released["start_failure"]["at"]
    assert await _claim_id(test_db_pool, computer_id) is None


async def test_a_reaped_start_cannot_renew_the_next_one(seed_user, test_db_pool):
    computer_id, first, second = await _reaped_then_claimed_again(
        seed_user, test_db_pool, "Claim renew"
    )
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET updated_at = NOW() - interval '1 hour'"
            " WHERE computer_id=%s",
            (computer_id,),
        )
    stale = (await get_computer(computer_id))["updated_at"]

    assert not await touch_computer_starting(computer_id, start_claim=first)
    assert (await get_computer(computer_id))["updated_at"] == stale
    assert await touch_computer_starting(computer_id, start_claim=second)
    assert (await get_computer(computer_id))["updated_at"] > stale


async def test_a_reaped_start_cannot_bind_into_the_next_one(seed_user, test_db_pool):
    computer_id, first, second = await _reaped_then_claimed_again(
        seed_user, test_db_pool, "Claim bind"
    )
    bind = dict(
        expected_previous_provider_ref="old-sandbox", platform_secret_version=0
    )

    refused = await try_bind_computer_provider_ref(
        computer_id, provider_ref="zombie-sandbox", start_claim=first, **bind
    )

    assert refused is None
    await _still_the_second_start(test_db_pool, computer_id, second)
    bound = await try_bind_computer_provider_ref(
        computer_id, provider_ref="new-sandbox", start_claim=second, **bind
    )
    assert bound["status"] == "running"
    assert bound["provider_ref"] == "new-sandbox"
    assert await _claim_id(test_db_pool, computer_id) is None


async def test_a_reaped_start_cannot_bind_over_the_running_row_the_next_one_left(
    seed_user, test_db_pool
):
    """A claimed bind lands only on its own 'starting'. The next start
    promoted on the sandbox the row already named, so the reaped start's
    previous ref still matches and only the claim tells them apart."""
    computer_id, first, second = await _reaped_then_claimed_again(
        seed_user, test_db_pool, "Claim promoted"
    )
    assert await update_computer_status(computer_id, "running", start_claim=second)

    refused = await try_bind_computer_provider_ref(
        computer_id,
        provider_ref="zombie-sandbox",
        expected_previous_provider_ref="old-sandbox",
        platform_secret_version=0,
        start_claim=first,
    )

    assert refused is None
    row = await get_computer(computer_id)
    assert (row["status"], row["provider_ref"]) == ("running", "old-sandbox")
    # A recovery after a promotion holds no claim, and binds as any other.
    bound = await try_bind_computer_provider_ref(
        computer_id,
        provider_ref="rebuilt",
        expected_previous_provider_ref="old-sandbox",
        platform_secret_version=0,
    )
    assert bound["provider_ref"] == "rebuilt"


async def test_a_reaped_start_cannot_promote_the_next_one(seed_user, test_db_pool):
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Claim promote")
    workspace = await create_workspace_on_computer(
        seed_user["user_id"], "Claim promote", computer_id
    )
    workspace_id = str(workspace["workspace_id"])
    first = (await try_claim_computer_for_start(computer_id))["start_claim_id"]
    assert await update_computer_status(computer_id, "stopped", expected="starting")
    second = (await try_claim_computer_for_start(computer_id))["start_claim_id"]

    refused = await update_workspace_status(
        workspace_id, "running", expected_computer_always_on=False, start_claim=first
    )

    assert refused is None
    await _still_the_second_start(test_db_pool, computer_id, second)
    async with test_db_pool.connection() as conn:
        cur = await conn.execute(
            "SELECT status FROM workspaces WHERE workspace_id=%s", (workspace_id,)
        )
        assert (await cur.fetchone())["status"] == "starting"
    promoted = await update_workspace_status(
        workspace_id, "running", expected_computer_always_on=False, start_claim=second
    )
    assert promoted["status"] == "running"
    assert (await get_computer(computer_id))["status"] == "running"
    assert await _claim_id(test_db_pool, computer_id) is None


async def test_a_caller_naming_no_claim_matches_on_status(seed_user, test_db_pool):
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Claim none")
    await try_claim_computer_for_start(computer_id)

    assert await try_bind_computer_provider_ref(
        computer_id,
        provider_ref="unclaimed",
        expected_previous_provider_ref="old-sandbox",
        platform_secret_version=0,
    )


async def test_a_claimless_rebuild_binds_over_running_and_not_into_a_start(
    seed_user, test_db_pool
):
    """A reconnect to a running row holds no claim; when its sandbox is gone
    it rebuilds, and that bind must not land in a start that claimed the row
    meanwhile, though the row still names the old sandbox."""
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Claimless rebuild")
    claimed = await try_claim_computer_for_start(computer_id)
    bind = dict(expected_previous_provider_ref="old-sandbox", platform_secret_version=0)

    refused = await try_bind_computer_provider_ref(
        computer_id, provider_ref="rebuilt", expected_running=True, **bind
    )

    assert refused is None
    await _still_the_second_start(test_db_pool, computer_id, claimed["start_claim_id"])
    assert await update_computer_status(
        computer_id, "running", start_claim=claimed["start_claim_id"]
    )
    bound = await try_bind_computer_provider_ref(
        computer_id, provider_ref="rebuilt", expected_running=True, **bind
    )
    assert bound["provider_ref"] == "rebuilt"


async def test_leaving_starting_clears_the_claim(seed_user, test_db_pool):
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Claim cleared")
    await try_claim_computer_for_start(computer_id)
    assert await _claim_id(test_db_pool, computer_id) is not None

    assert await update_computer_status(computer_id, "stopped", expected="starting")

    assert await _claim_id(test_db_pool, computer_id) is None


async def test_a_reaped_start_cannot_write_the_reclaimed_tier(seed_user, test_db_pool):
    """The tier reclaim writes the tier with its claim's renewal: a start the
    reaper took over writes neither, and the live claim writes both."""
    computer_id, first, second = await _reaped_then_claimed_again(
        seed_user, test_db_pool, "tier-reclaim"
    )
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET resource_tier='elevated' WHERE computer_id=%s",
            (computer_id,),
        )

    assert not await set_claimed_computer_resource_tier(
        computer_id, "standard", start_claim=first
    )
    assert (await get_computer(computer_id))["resource_tier"] == "elevated"
    await _still_the_second_start(test_db_pool, computer_id, second)

    assert await set_claimed_computer_resource_tier(
        computer_id, "standard", start_claim=second
    )
    assert (await get_computer(computer_id))["resource_tier"] == "standard"


@pytest.mark.parametrize("outcome", ["running", "stopped"])
@pytest.mark.parametrize("custom", [False, True])
async def test_only_the_owning_start_settles_an_upgrade(seed_user, test_db_pool, outcome, custom):
    from uuid import uuid4

    user_id = seed_user["user_id"]
    previous = {"runtime_profile": "minimal", "reuse_dependencies": True}
    choice = {"runtime_profile": "full"}
    if custom:
        previous["runtime_options"] = ["documents"]
        choice = {"runtime_profile": "minimal", "runtime_options": ["documents", "images"]}
    row = await create_computer(
        user_id, kind="ssh", name=f"Upgrade {outcome}", provider_config=previous
    )
    computer_id = str(row["computer_id"])
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='stopped', provider_ref='old-sandbox'"
            " WHERE computer_id=%s",
            (computer_id,),
        )
    assert await update_ssh_runtime(
        computer_id, user_id=user_id, expected=previous,
        choice=choice, decision_locked=True,
    )
    switched = await get_computer(computer_id)
    # The previous backend recognizes only the scalar "minimal" on rollback.
    assert switched["config"]["ssh_runtime_before_upgrade"] == (
        {"runtime_profile": "minimal", "runtime_options": ["documents"]} if custom else "minimal"
    )
    claim = await try_claim_computer_for_start(computer_id)
    assert not await update_computer_status(computer_id, "stopped", start_claim=str(uuid4()))
    assert (await get_computer(computer_id))["provider_config"] == {**previous, **choice}
    assert await update_computer_status(computer_id, outcome, start_claim=claim["start_claim_id"])
    if outcome == "running":
        assert await update_computer_status(computer_id, "stopped")
    settled = await get_computer(computer_id)
    assert "ssh_runtime_before_upgrade" not in settled["config"]
    assert settled["provider_config"] == ({**previous, **choice} if outcome == "running" else previous)


async def test_upgrade_intent_fences_late_workers_and_survives_a_stopped_switch(seed_user, test_db_pool):
    from src.server.database import runtime_upgrade as jobs

    user = seed_user["user_id"]
    previous = {"runtime_profile": "minimal"}
    row = await create_computer(user, kind="ssh", name="Switch", provider_config=previous)
    cid = str(row["computer_id"])
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='running', provider_ref='old-sandbox' WHERE computer_id=%s",
            (cid,),
        )
    row = await get_computer(cid)
    assert await jobs.enqueue(row, ("documents",))
    assert not await jobs.enqueue(row, ("images",))
    assert cid in await jobs.outstanding()
    original = jobs.pending(await get_computer(cid))
    from contextlib import nullcontext
    from uuid import uuid4

    from src.server.services import runtime_upgrade as worker
    from src.server.services.computer_manager._lifecycle import SessionLifecycleMixin

    workspace = await create_workspace_on_computer(user, "Busy workspace", cid)
    thread, response = uuid4(), uuid4()
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "INSERT INTO conversation_threads"
            " (conversation_thread_id, workspace_id, current_status, thread_index, created_by)"
            " VALUES (%s, %s, 'completed', 0, %s)",
            (thread, workspace["workspace_id"], user),
        )
        await conn.execute(
            "INSERT INTO conversation_responses"
            " (conversation_response_id, conversation_thread_id, turn_index, status, user_id, created_at)"
            " VALUES (%s, %s, 0, 'in_progress', %s, NOW())",
            (response, thread, user),
        )
    manager = SessionLifecycleMixin()
    manager.prepare_ssh_upgrade = AsyncMock()
    manager.upgrade_ssh_runtime = AsyncMock()
    with (
        patch.object(worker, "try_own_session_lock", lambda key: nullcontext(True)),
        patch("src.server.services.computer_manager.ComputerManager.get_instance", return_value=manager),
    ):
        await worker.resume(cid)
        assert jobs.pending(await get_computer(cid))["phase"] == "waiting"
        manager.upgrade_ssh_runtime.assert_not_awaited()
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE conversation_responses SET status='completed' WHERE conversation_response_id=%s",
                (response,),
            )
        await worker.resume(cid)
        manager.prepare_ssh_upgrade.assert_awaited_once()
        manager.upgrade_ssh_runtime.assert_awaited_once()

    assert not await jobs.advance(cid, original, "failed")
    switching = jobs.pending(await get_computer(cid))
    assert switching["phase"] == "switching"
    assert await update_computer_status(cid, "stopping")
    with (
        patch.object(worker, "try_own_session_lock", lambda key: nullcontext(True)),
        patch("src.server.services.computer_manager.ComputerManager.get_instance", return_value=manager),
    ):
        await worker.resume(cid)
        manager.upgrade_ssh_runtime.assert_awaited_once()
        assert jobs.pending(await get_computer(cid)) == switching
    assert await update_computer_status(cid, "stopped")
    assert not await update_ssh_runtime(cid, user_id=user, expected=previous, choice={"runtime_profile": "full"})
    # Drain after the selection is saved, before the start is claimed.
    import asyncio
    from src.server.services.computer_manager._repair import ComputerRepairMixin

    repair = ComputerRepairMixin()
    repair._machine_decision_lock = lambda key: nullcontext(True)
    repair._machine_has_active_tasks = AsyncMock(return_value=False)
    repair._forget_machine_handles = AsyncMock()
    with pytest.raises(asyncio.CancelledError):
        await repair.upgrade_ssh_runtime(
            await get_computer(cid), options=("documents",),
            start=AsyncMock(side_effect=asyncio.CancelledError),
        )
    switched = await get_computer(cid)
    job = jobs.pending(switched)
    assert job["phase"] == "restarting"
    assert switched["config"]["ssh_runtime_before_upgrade"] == "minimal"
    with (
        patch.object(worker, "try_own_session_lock", lambda key: nullcontext(True)),
        patch("src.server.services.computer_manager.ComputerManager.get_instance", return_value=manager),
        patch("src.server.services.computer_start.schedule_claimed", AsyncMock(return_value="starting")) as start,
    ):
        await worker.resume(cid)
        start.assert_awaited_once_with(manager, cid, claim_guard=ANY)
        claim = await try_claim_computer_for_start(cid, guard=start.await_args.kwargs["claim_guard"])
        assert claim
        assert await update_computer_status(cid, "running", start_claim=claim["start_claim_id"])
        assert await update_computer_status(cid, "stopped")
        await worker.resume(cid)
        assert "runtime_upgrade" not in (await get_computer(cid))["config"]
    assert cid not in await jobs.outstanding()


@pytest.mark.parametrize(
    "failure", ["policy", "before_claim", "after_claim", "cancelled", "lost_race", "recovered", "exhausted"]
)
async def test_upgrade_restart_failure(seed_user, test_db_pool, failure):
    from contextlib import nullcontext

    from fastapi import HTTPException

    from src.server.services import runtime_upgrade as worker
    from src.server.database import runtime_upgrade as jobs
    from src.server.services.computer_manager._repair import ComputerRepairMixin

    user = seed_user["user_id"]
    previous = {"runtime_profile": "minimal"}
    row = await create_computer(user, kind="ssh", name="Restart", provider_config=previous)
    cid = str(row["computer_id"])
    async with test_db_pool.connection() as conn:
        await conn.execute("UPDATE computers SET status='running' WHERE computer_id=%s", (cid,))
    assert await jobs.enqueue(await get_computer(cid), ("documents",))
    assert await jobs.advance(cid, jobs.pending(await get_computer(cid)), "switching")
    assert await update_computer_status(cid, "stopped")

    manager = ComputerRepairMixin()
    manager._machine_decision_lock = lambda key: nullcontext(True)
    manager._machine_has_active_tasks = AsyncMock(return_value=False)
    manager._forget_machine_handles = AsyncMock()

    async def unavailable(*args, **kwargs):
        raise worker.SSHConnectError("timeout", "offline")

    raced = asyncio.Event()

    async def lose_race(key, *, on_start_claimed, claim_guard):
        # A competing start already failed after our read, restoring Minimal.
        claim = await try_claim_computer_for_start(key)
        assert await update_computer_status(
            key, "stopped", start_claim=claim["start_claim_id"],
            start_failure={"code": "auth_failed", "message": "denied"},
        )
        assert await try_claim_computer_for_start(key, guard=claim_guard) is None
        raced.set()

    async def fail_fast(key, *, on_start_claimed, claim_guard):
        claim = await try_claim_computer_for_start(key, guard=claim_guard)
        # Fail before the scheduler regains control. Only the scanner should
        # spend a retry, even if the claim and failure arrive together.
        assert await update_computer_status(
            key,
            "stopped",
            start_claim=claim["start_claim_id"],
            start_failure={"code": "timeout", "message": "offline"},
        )
        on_start_claimed(claim["start_claim_id"])
        await unavailable()

    manager.start_computer = AsyncMock(
        side_effect=lose_race if failure in {"lost_race", "recovered"} else unavailable
    )

    with (
        patch.object(worker, "try_own_session_lock", lambda key: nullcontext(True)),
        patch("src.server.services.computer_manager.ComputerManager.get_instance", return_value=manager),
        patch.object(worker.account, "refuse_machine_use", AsyncMock()) as policy,
        patch.object(worker.computer_start, "publish_computer_status_change", AsyncMock()) as publish,
    ):
        if failure == "exhausted":
            manager.start_computer.side_effect = fail_fast
            for attempt in range(3):
                await worker.resume(cid)
                publish.assert_not_awaited()
                await worker.resume(cid)
                if attempt < 2:
                    publish.assert_not_awaited()
            assert manager.start_computer.await_count == 3
            publish.assert_awaited_once_with(cid, "error", extra=ANY)
            assert (
                publish.await_args.kwargs["extra"]["start_failure"]["code"] == "timeout"
            )
            assert (await get_computer(cid))["config"]["runtime_upgrade"][
                "phase"
            ] == "failed"
            return
        if failure == "before_claim":
            for attempt in range(1, 3):
                await worker.resume(cid)
                pending = jobs.pending(await get_computer(cid))
                assert pending["phase"] == "restarting" and pending["retries"] == attempt
        else:
            with patch("src.server.services.computer_start.schedule_claimed", AsyncMock(return_value="starting")):
                await worker.resume(cid)
            if failure == "policy":
                policy.side_effect = HTTPException(403)
            elif failure in {"lost_race", "recovered"}:
                await worker.resume(cid)
                # The scanner moves on once it sees the competing claim, which
                # can be before that start has failed.
                await asyncio.wait_for(raced.wait(), 10)
                manager.start_computer.assert_awaited_once()
                assert (await get_computer(cid))["status"] == "stopped"
                if failure == "recovered":
                    # A normal start brought Minimal back before the scanner ran.
                    claim = await try_claim_computer_for_start(cid)
                    assert await update_computer_status(cid, "running", start_claim=claim["start_claim_id"])
            else:
                claim = await try_claim_computer_for_start(cid)
                assert await update_computer_status(
                    cid, "stopped", start_claim=claim["start_claim_id"],
                    start_failure=None if failure == "cancelled" else {"code": "timeout", "message": "offline"},
                )
        await worker.resume(cid)
        row = await get_computer(cid)
        assert row["provider_config"] == previous
        assert "ssh_runtime_before_upgrade" not in row["config"]
        if failure in {"after_claim", "cancelled"}:
            assert jobs.pending(row)["phase"] == "switching"
            assert jobs.pending(row)["retries"] == 1
            with patch("src.server.services.computer_start.schedule_claimed", AsyncMock(return_value="starting")) as start:
                await worker.resume(cid)
                start.assert_awaited_once_with(manager, cid, claim_guard=ANY)
                assert (await get_computer(cid))["provider_config"]["runtime_options"] == ["documents"]
        else:
            assert row["config"]["runtime_upgrade"]["phase"] == "failed"
            if failure == "recovered":
                assert row["status"] == "running"
                assert cid not in await jobs.outstanding()
                assert await jobs.enqueue(row, ("documents",))


async def test_a_workspace_start_during_a_switch_settles_it(seed_user, test_db_pool):
    """Opening a workspace can win the claim of a computer stopped to switch its
    runtime. That start runs the new choice, not the one its caller read before
    the stop, and its promotion ends the switch: the job is done, and the next
    stop keeps the choice instead of taking it back."""
    from contextlib import nullcontext

    from src.server.database import runtime_upgrade as jobs
    from src.server.services import runtime_upgrade as worker
    from src.server.services.computer_manager import ComputerManager

    user = seed_user["user_id"]
    row = await create_computer(
        user, kind="ssh", name="Opened mid switch", provider_config={"runtime_profile": "minimal"}
    )
    cid = str(row["computer_id"])
    workspace = await create_workspace_on_computer(user, "Opened mid switch", cid)
    ws_id = str(workspace["workspace_id"])
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='running', provider_ref='machine' WHERE computer_id=%s", (cid,)
        )
    manager = ComputerManager(config=MagicMock())
    before = await manager.resolve_binding(ws_id)
    assert await jobs.enqueue(await get_computer(cid), ())
    assert await jobs.advance(cid, jobs.pending(await get_computer(cid)), "switching")
    assert await update_computer_status(cid, "stopped")
    full = {"runtime_profile": "full"}
    assert await update_ssh_runtime(
        cid, user_id=user, expected=before.provider_config, choice=full, decision_locked=True
    )

    binding, _ = await manager._claim_machine_for_start(before, from_status="stopped")
    assert binding.provider_config == full
    assert (binding.dir_name, binding.files_epoch) == (before.dir_name, before.files_epoch)
    assert await update_workspace_status(
        ws_id, "running", expected_computer_always_on=False, start_claim=binding.start_claim
    )
    with (
        patch.object(worker, "try_own_session_lock", lambda key: nullcontext(True)),
        patch("src.server.services.computer_manager.ComputerManager.get_instance", return_value=manager),
    ):
        await worker.resume(cid)

    assert cid not in await jobs.outstanding()
    assert await update_computer_status(cid, "stopped")
    settled = await get_computer(cid)
    assert settled["provider_config"] == full
    assert not {"runtime_upgrade", "ssh_runtime_before_upgrade"} & set(settled["config"])


@pytest.mark.parametrize("locked", [False, True])
async def test_full_drops_custom_key_for_pre_options_workers(seed_user, test_db_pool, locked):
    user = seed_user["user_id"]
    before = {"runtime_profile": "minimal", "runtime_options": ["documents"], "reuse_dependencies": True}
    row = await create_computer(user, kind="ssh", name="Full", provider_config=before)
    cid = str(row["computer_id"])
    assert await update_computer_status(cid, "stopped")
    updated = await update_ssh_runtime(
        cid, user_id=user, expected=before, decision_locked=locked,
        choice={"runtime_profile": "full", "runtime_options": []},
    )
    assert updated["provider_config"] == {"runtime_profile": "full", "reuse_dependencies": True}
