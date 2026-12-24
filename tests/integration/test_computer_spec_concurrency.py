"""The spec change claim on the computer row, against a real database.

The claim, the heartbeat and the settle are single conditional UPDATEs, so
these run them on Postgres rather than on string-matched mocks: a peer is
turned away before it can tear anything down, a failed change puts the tier
back, a change that went stale can be taken over while one that keeps
reporting in cannot, a takeover rebuilds rather than answering unchanged, and
a runner that lost its claim stops before teardown.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.agent import AgentConfig, SkillsConfig
from harness.config.core import (
    FilesystemConfig, LoggingConfig, MCPConfig, SandboxConfig, SecurityConfig,
)
from src.server.database.computer import create_computer, get_computer
from src.server.database.computer_spec_change import (
    claim_computer_spec_change,
    settle_computer_spec_change,
)
from src.server.database.sql_fences import SPEC_CHANGE_STALE_SECONDS
from src.server.contracts.computer_errors import ComputerBusyError, SpecChangeLostError
from src.server.services.computer_manager import ComputerManager
from src.server.services.spec_change import SPEC_CHANGE_IN_PROGRESS

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


def _manager():
    return ComputerManager(
        AgentConfig(
            security=SecurityConfig(), logging=LoggingConfig(), mcp=MCPConfig(),
            sandbox=SandboxConfig(provider="docker"), filesystem=FilesystemConfig(),
            skills=SkillsConfig(enabled=False),
        )
    )


async def _stopped_computer(seed_user, test_db_pool, name):
    computer = await create_computer(seed_user["user_id"], kind="docker", name=name)
    computer_id = str(computer["computer_id"])
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='stopped', provider_ref='spec-test' WHERE computer_id=%s",
            (computer_id,),
        )
    return computer_id


async def test_a_peer_is_turned_away_before_it_tears_anything_down(seed_user, test_db_pool):
    first, second = _manager(), _manager()
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec race")
    entered, release, peer_entered = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def first_teardown(*_args, **_kwargs):
        entered.set()
        await release.wait()

    async def second_teardown(*_args, **_kwargs):
        peer_entered.set()

    first._replace_stopped_sandbox = first_teardown
    second._replace_stopped_sandbox = second_teardown
    task = asyncio.create_task(first.set_computer_spec(computer_id, "performance"))
    try:
        await asyncio.wait_for(entered.wait(), 5)
        with pytest.raises(ComputerBusyError, match=SPEC_CHANGE_IN_PROGRESS):
            await second.set_computer_spec(computer_id, "max")
        assert not peer_entered.is_set()
        release.set()
        await asyncio.wait_for(task, 5)
    finally:
        release.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    row = await get_computer(computer_id)
    assert row["resource_tier"] == "performance"
    assert row["spec_change"]["state"] == "succeeded"


async def test_a_failed_change_puts_the_last_good_tier_back(seed_user, test_db_pool):
    manager = _manager()
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec revert")

    async def teardown_ok(*_args, **_kwargs):
        return None

    async def teardown_refused(*_args, **_kwargs):
        raise RuntimeError("provider refused teardown")

    manager._replace_stopped_sandbox = teardown_ok
    await manager.set_computer_spec(computer_id, "performance")
    manager._replace_stopped_sandbox = teardown_refused
    with pytest.raises(RuntimeError, match="provider refused teardown"):
        await manager.set_computer_spec(computer_id, "max")

    row = await get_computer(computer_id)
    assert row["resource_tier"] == "performance"
    assert row["spec_change"]["state"] == "failed"
    assert row["spec_change"]["target_tier"] == "max"


async def _bind(test_db_pool, computer_id, ref, built_tier):
    """Bind *ref* through the real statement, as a start that built it at
    *built_tier* would, and put the row back to stopped for what follows."""
    from src.server.database.computer import try_bind_computer_provider_ref

    current = (await get_computer(computer_id))["provider_ref"]
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='starting' WHERE computer_id=%s", (computer_id,)
        )
    with (
        patch("src.server.database.computer._publish_shadowed", AsyncMock()),
        patch("src.server.database.computer._note_usage", AsyncMock()),
    ):
        bound = await try_bind_computer_provider_ref(
            computer_id,
            provider_ref=ref,
            expected_previous_provider_ref=current,
            platform_secret_version=0,
            built_tier=built_tier,
        )
    assert bound is not None
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='stopped' WHERE computer_id=%s", (computer_id,)
        )
    return bound


async def _age_claim(test_db_pool, computer_id, *keys):
    """Move the record's clocks past the stale window, as a dead worker's would be."""
    async with test_db_pool.connection() as conn:
        for key in keys:
            await conn.execute(
                "UPDATE computers SET spec_change = jsonb_set(spec_change, %s, "
                "to_jsonb(NOW() - make_interval(secs => %s))) WHERE computer_id=%s",
                ([key], SPEC_CHANGE_STALE_SECONDS + 60, computer_id),
            )


async def test_only_a_stale_change_can_be_taken_over(seed_user, test_db_pool):
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec stale")
    held = await claim_computer_spec_change(computer_id, target_tier="performance")
    assert held is not None
    assert await claim_computer_spec_change(computer_id, target_tier="max") is None

    # An old start alone is not stale: the worker may still be reporting in.
    await _age_claim(test_db_pool, computer_id, "started_at")
    assert await claim_computer_spec_change(computer_id, target_tier="max") is None

    await _age_claim(test_db_pool, computer_id, "heartbeat_at")
    taken = await claim_computer_spec_change(computer_id, target_tier="max")
    assert taken is not None
    assert taken["spec_change"]["claim_id"] != held["spec_change"]["claim_id"]
    assert taken["spec_change"]["target_tier"] == "max"


async def test_a_heartbeat_keeps_a_long_change_from_being_taken_over(
    seed_user, test_db_pool
):
    """A change that outlives the stale window is still owned while its
    runner heartbeats; once the runner is gone the next stamp never comes
    and the row can be taken over."""
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec long")
    held = await claim_computer_spec_change(computer_id, target_tier="performance")
    claim_id = held["spec_change"]["claim_id"]
    manager = _manager()
    manager.spec_change_heartbeat_s = 0.05

    async with manager._spec_change_heartbeat(computer_id, claim_id):
        await _age_claim(test_db_pool, computer_id, "started_at", "heartbeat_at")
        await asyncio.sleep(0.3)
        assert await claim_computer_spec_change(computer_id, target_tier="max") is None
        row = await get_computer(computer_id)
        assert row["spec_change"]["claim_id"] == claim_id
        assert not row["spec_change_stale"]

    await _age_claim(test_db_pool, computer_id, "heartbeat_at")
    taken = await claim_computer_spec_change(computer_id, target_tier="max")
    assert taken is not None and taken["spec_change"]["claim_id"] != claim_id


async def test_a_takeover_rebuilds_rather_than_answering_unchanged(
    seed_user, test_db_pool
):
    """The dead worker persisted its target tier and never rebuilt. A retry
    to that tier is not the no-op the row makes it look like: the claim
    puts the tier back where the change started and the change runs."""
    manager = _manager()
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec phantom")
    dead = await claim_computer_spec_change(computer_id, target_tier="performance")
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET resource_tier='performance' WHERE computer_id=%s",
            (computer_id,),
        )
    await _age_claim(test_db_pool, computer_id, "started_at", "heartbeat_at")
    assert (await get_computer(computer_id))["spec_change_stale"]

    rebuilt = []

    async def teardown(binding, *_args, **_kwargs):
        rebuilt.append(binding.resource_tier)

    manager._replace_stopped_sandbox = teardown
    await manager.set_computer_spec(computer_id, "performance")

    # The stopped path is handed the tier the machine is really at.
    assert rebuilt == ["standard"]
    row = await get_computer(computer_id)
    assert row["resource_tier"] == "performance"
    assert row["spec_change"]["state"] == "succeeded"
    assert row["spec_change"]["from_tier"] == "standard"
    assert row["spec_change"]["claim_id"] != dead["spec_change"]["claim_id"]


async def test_a_takeover_back_to_the_old_tier_still_rebuilds(
    seed_user, test_db_pool
):
    """The dead worker may have torn the machine down, or built one at its
    target, before it died, and the row cannot tell. A retry back to the old
    tier then reads as unchanged once the claim has reverted the row, yet the
    machine may be at the target size: the takeover has to rebuild it."""
    manager = _manager()
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec back")
    await claim_computer_spec_change(computer_id, target_tier="performance")
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET resource_tier='performance' WHERE computer_id=%s",
            (computer_id,),
        )
    await _age_claim(test_db_pool, computer_id, "started_at", "heartbeat_at")

    rebuilt = []

    async def teardown(binding, *_args, **_kwargs):
        rebuilt.append(binding.resource_tier)

    manager._replace_stopped_sandbox = teardown
    await manager.set_computer_spec(computer_id, "standard")

    assert rebuilt, "the takeover answered unchanged over a machine of unknown size"
    row = await get_computer(computer_id)
    assert row["resource_tier"] == "standard"
    assert row["spec_change"]["state"] == "succeeded"
    assert row["spec_change"]["took_over"] is True


async def test_a_runner_that_lost_its_claim_stops_before_teardown(
    seed_user, test_db_pool
):
    """The backup ran past the stale window and a peer took the change over.
    The ownership check ahead of the destroy misses on the real row, so the
    sandbox the peer is about to back up is left intact and the row stays
    the peer's."""
    manager = _manager()
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec lost")
    probe = MagicMock(initialize=AsyncMock(), stop=AsyncMock(), sandbox=object())
    manager._sync_machine_assets = AsyncMock()
    manager._destroy_sandbox = AsyncMock()
    peer = {}

    async def backup_then_lose(*_args, **_kwargs):
        await _age_claim(test_db_pool, computer_id, "started_at", "heartbeat_at")
        peer.update(await claim_computer_spec_change(computer_id, target_tier="max"))
        return 1

    manager._backup_machine_files_to_db = backup_then_lose
    with (
        patch("src.server.services.computer_manager._spec.Session", return_value=probe),
        # No skill edit is set aside on this computer.
        patch("src.server.services.computer_manager._spec.adopt_before_teardown", AsyncMock()),
    ):
        with pytest.raises(SpecChangeLostError):
            await manager.set_computer_spec(computer_id, "performance")

    manager._destroy_sandbox.assert_not_awaited()
    probe.stop.assert_awaited_once()
    row = await get_computer(computer_id)
    assert row["status"] == "stopped"
    assert row["spec_change"]["claim_id"] == peer["spec_change"]["claim_id"]
    # The loser's settle matched nothing: the peer's change is still running
    # from the tier the takeover reverted to.
    assert row["spec_change"]["state"] == "in_progress"
    assert row["resource_tier"] == "standard"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("before_tier_write", "tier_write", "after_tier_write", "built_at", "reached"),
    [
        (None, True, "spec-new", "max", True),
        (None, True, "spec-recovered", "standard", False),
        (None, True, "spec-attached", None, False),
        (None, True, None, None, False),
        ("spec-recovered", True, None, None, False),
        (None, False, "spec-new", "max", False),
    ],
    ids=[
        "rebuilt",
        "bound-since-at-the-old-size",
        "attached-since",
        "never-bound",
        "bound-before-the-tier-write",
        "no-tier-write",
    ],
)
async def test_a_failed_change_whose_rebuild_bound_a_new_sandbox_keeps_its_tier(
    seed_user, test_db_pool, before_tier_write, tier_write, after_tier_write, built_at, reached
):
    """A rebuild cut after its bind keeps a sandbox built at the target size:
    the settle reads that off the row and counts the change reached, so the
    tier is not reverted under it. The baseline is the sandbox the change's
    tier write was fenced on, and the size is the one the bind says it built:
    a sandbox another worker bound before it, one bound since at the old size
    (a recovery sized before the tier write) or attached rather than built,
    and a change that never wrote its tier all revert."""
    from src.server.database.computer import set_computer_resource_tier

    computer_id = await _stopped_computer(
        seed_user, test_db_pool, f"spec-settle-{before_tier_write}-{tier_write}-{after_tier_write}"
    )
    claimed = await claim_computer_spec_change(computer_id, target_tier="max")
    claim_id = claimed["spec_change"]["claim_id"]

    async def bind(ref, built_tier):
        await _bind(test_db_pool, computer_id, ref, built_tier)

    if before_tier_write:
        await bind(before_tier_write, "standard")
    if tier_write:
        written = await set_computer_resource_tier(
            computer_id,
            "max",
            expected_status="stopped",
            expected_provider_ref=before_tier_write or "spec-test",
            spec_claim_id=claim_id,
        )
        assert written["spec_change"]["from_ref"] == (before_tier_write or "spec-test")
    else:
        # Persisted by some other writer; the change never got that far.
        async with test_db_pool.connection() as conn:
            await conn.execute(
                "UPDATE computers SET resource_tier='max' WHERE computer_id=%s",
                (computer_id,),
            )
    if after_tier_write:
        await bind(after_tier_write, built_at)

    row = await settle_computer_spec_change(
        computer_id,
        claim_id=claim_id,
        error={"code": "interrupted", "message": "m", "files": []},
    )

    assert row["spec_change"]["state"] == ("succeeded" if reached else "failed")
    assert row["resource_tier"] == ("max" if reached else claimed["spec_change"]["from_tier"])


@pytest.mark.asyncio
async def test_the_changes_tier_write_lands_only_for_its_own_claim(seed_user, test_db_pool):
    from src.server.database.computer import set_computer_resource_tier

    computer_id = await _stopped_computer(seed_user, test_db_pool, "spec-tier-claim")
    await claim_computer_spec_change(computer_id, target_tier="max")

    assert (
        await set_computer_resource_tier(
            computer_id,
            "max",
            expected_status="stopped",
            expected_provider_ref="spec-test",
            spec_claim_id="someone-else",
        )
        is None
    )


async def test_a_takeover_of_a_change_that_rebuilt_keeps_its_tier(seed_user, test_db_pool):
    """The dead worker bound a sandbox built at its target and died before it
    settled. The takeover is that settle, so the row keeps the target tier
    over the machine it describes, and a retry to the old tier is a real
    change from there rather than one the row already reads as done."""
    from src.server.database.computer import set_computer_resource_tier

    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec rebuilt dead")
    dead = await claim_computer_spec_change(computer_id, target_tier="max")
    await set_computer_resource_tier(
        computer_id,
        "max",
        expected_status="stopped",
        expected_provider_ref="spec-test",
        spec_claim_id=dead["spec_change"]["claim_id"],
    )
    await _bind(test_db_pool, computer_id, "spec-at-max", "max")
    await _age_claim(test_db_pool, computer_id, "started_at", "heartbeat_at")

    taken = await claim_computer_spec_change(computer_id, target_tier="standard")

    assert taken["resource_tier"] == "max"
    # The size it reached is the owner's, as its settle would have marked it.
    assert taken["config"]["sized_by_owner"] is True
    assert taken["spec_change"]["from_tier"] == "max"
    assert taken["spec_change"]["took_over"] is False
    assert "from_ref" not in taken["spec_change"]
    # Cancelled before its own tier write, the replacement leaves the row
    # at the size the machine was built at.
    row = await settle_computer_spec_change(
        computer_id,
        claim_id=taken["spec_change"]["claim_id"],
        error={"code": "interrupted", "message": "m", "files": []},
    )
    assert row["spec_change"]["state"] == "failed"
    assert row["resource_tier"] == "max"


async def test_a_change_waits_for_a_first_build_already_starting(seed_user, test_db_pool):
    """A first build sized itself off the row when it claimed the start, so a
    tier written under it would name a size it never built, and its bind
    would then read as the change's. The change is refused instead, and the
    row keeps the tier the build is using."""
    manager = _manager()
    computer = await create_computer(seed_user["user_id"], kind="docker", name="Spec first build")
    computer_id = str(computer["computer_id"])
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='starting', provider_ref=NULL WHERE computer_id=%s",
            (computer_id,),
        )

    with pytest.raises(ComputerBusyError, match="starting"):
        await manager.set_computer_spec(computer_id, "max")

    row = await get_computer(computer_id)
    assert row["resource_tier"] == "standard"
    assert row["spec_change"] is None


async def test_a_start_claimed_under_a_never_started_change_turns_its_tier_write_away(
    seed_user, test_db_pool
):
    """The change read the computer unbuilt under the machine lock;
    a start that claimed it before the tier write sizes from the old tier, so
    the write, fenced on the status read, lands nowhere and the change fails
    without having recorded a sandbox to call its own."""
    from src.server.database.computer import set_computer_resource_tier

    computer = await create_computer(seed_user["user_id"], kind="docker", name="Spec raced start")
    computer_id = str(computer["computer_id"])
    claimed = await claim_computer_spec_change(computer_id, target_tier="max")
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='starting' WHERE computer_id=%s",
            (computer_id,),
        )

    assert (
        await set_computer_resource_tier(
            computer_id,
            "max",
            expected_status="creating",
            expected_provider_ref=None,
            spec_claim_id=claimed["spec_change"]["claim_id"],
        )
        is None
    )
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='running', provider_ref='spec-standard'"
            " WHERE computer_id=%s",
            (computer_id,),
        )
    row = await settle_computer_spec_change(
        computer_id,
        claim_id=claimed["spec_change"]["claim_id"],
        error={"code": "interrupted", "message": "m", "files": []},
    )
    assert row["spec_change"]["state"] == "failed"
    assert row["resource_tier"] == "standard"


async def test_a_takeover_of_a_change_bound_since_at_another_size_reverts(
    seed_user, test_db_pool
):
    """A recovery sized before the dead change's tier write bound its sandbox
    after it. That sandbox is at the old size, so the takeover reverts the
    tier to it, leaves the owner's mark alone, and rebuilds blind."""
    from src.server.database.computer import set_computer_resource_tier

    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec bound old size")
    dead = await claim_computer_spec_change(computer_id, target_tier="max")
    await set_computer_resource_tier(
        computer_id,
        "max",
        expected_status="stopped",
        expected_provider_ref="spec-test",
        spec_claim_id=dead["spec_change"]["claim_id"],
    )
    await _bind(test_db_pool, computer_id, "spec-recovered", "standard")
    await _age_claim(test_db_pool, computer_id, "started_at", "heartbeat_at")

    taken = await claim_computer_spec_change(computer_id, target_tier="max")

    assert taken["resource_tier"] == "standard"
    assert taken["spec_change"]["took_over"] is True
    assert not (taken.get("config") or {}).get("sized_by_owner")


async def test_a_bind_outside_a_change_leaves_its_record_alone(seed_user, test_db_pool):
    """Only a change in progress takes the bind's size: a finished record is
    history, and a bind must not rewrite it."""
    computer_id = await _stopped_computer(seed_user, test_db_pool, "Spec bind after")
    claimed = await claim_computer_spec_change(computer_id, target_tier="max")
    await settle_computer_spec_change(computer_id, claim_id=claimed["spec_change"]["claim_id"])

    bound = await _bind(test_db_pool, computer_id, "spec-later", "standard")

    assert "bound_tier" not in bound["spec_change"]
