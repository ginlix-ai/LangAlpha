"""A start's writes fence on its own claim, against a real database.

A start the stuck-start reaper reverted may still be running on its worker.
Once another start has claimed the row, the first one's revert, renewal,
bind, promotion and failure record would each act on the second start unless
they match on the claim. These run the single statements on Postgres: the old
start is refused and the row stays the new start's.
"""

from unittest.mock import AsyncMock, patch

import pytest

from src.server.database.computer import (
    create_computer,
    get_computer,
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
async def test_only_the_owning_start_settles_an_upgrade(seed_user, test_db_pool, outcome):
    from uuid import uuid4

    user_id = seed_user["user_id"]
    previous = {"runtime_profile": "minimal", "reuse_dependencies": True}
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
        choice={"runtime_profile": "full"}, decision_locked=True,
    )
    claim = await try_claim_computer_for_start(computer_id)
    assert not await update_computer_status(computer_id, "stopped", start_claim=str(uuid4()))
    assert (await get_computer(computer_id))["provider_config"]["runtime_profile"] == "full"
    assert await update_computer_status(computer_id, outcome, start_claim=claim["start_claim_id"])
    if outcome == "running":
        assert await update_computer_status(computer_id, "stopped")
    settled = await get_computer(computer_id)
    assert "ssh_runtime_before_upgrade" not in settled["config"]
    assert settled["provider_config"] == {
        **previous, "runtime_profile": "full" if outcome == "running" else "minimal",
    }
