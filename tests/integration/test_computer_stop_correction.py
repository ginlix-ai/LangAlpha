"""A stop correction settles only the stop it probed, against a real database.

A correction reads an abandoned 'stopping' row, probes the provider, and
settles. Meanwhile a peer may settle that stop, run the machine again on the
same sandbox and claim a new stop, so status and sandbox both read as before.
The settle fences on the row's ``updated_at`` from the correction's read,
which every claim rewrites: the newer stop is left alone, and nothing is
revoked on it.
"""

from unittest.mock import AsyncMock, patch

import pytest

from harness.config.agent import AgentConfig, SkillsConfig
from harness.config.core import (
    FilesystemConfig, LoggingConfig, MCPConfig, SandboxConfig, SecurityConfig,
)
from src.server.database.computer import (
    create_computer,
    get_computer,
    try_claim_computer_for_start,
    update_computer_status,
)
from src.server.services.computer_manager import ComputerManager

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest.fixture(autouse=True)
def _quiet():
    with (
        patch("src.server.database.computer._publish_shadowed", AsyncMock()),
        patch("src.server.database.computer._note_usage", AsyncMock()),
        patch(
            "src.server.services.computer_usage.transitions.note_mirrored_status",
            AsyncMock(),
        ),
    ):
        yield


def _manager():
    manager = ComputerManager(
        AgentConfig(
            security=SecurityConfig(), logging=LoggingConfig(), mcp=MCPConfig(),
            sandbox=SandboxConfig(provider="docker"), filesystem=FilesystemConfig(),
            skills=SkillsConfig(enabled=False),
        )
    )
    manager._revoke_computer_tokens = AsyncMock()
    manager._revoke_livefs = AsyncMock()
    return manager


async def _abandoned_stop(seed_user, test_db_pool, name):
    computer = await create_computer(seed_user["user_id"], kind="docker", name=name)
    computer_id = str(computer["computer_id"])
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='stopping', provider_ref='sandbox-a',"
            " updated_at = NOW() - INTERVAL '10 minutes' WHERE computer_id=%s",
            (computer_id,),
        )
    return computer_id, (await get_computer(computer_id))["updated_at"]


async def _peer_corrects_restarts_and_stops_again(computer_id):
    assert await update_computer_status(computer_id, "stopped", expected="stopping")
    assert await try_claim_computer_for_start(computer_id)
    assert await update_computer_status(computer_id, "running", expected="starting")
    assert await update_computer_status(computer_id, "stopping", expected="running")


@pytest.mark.parametrize("settle_as", ["stopped", "running"])
async def test_a_correction_leaves_a_newer_stop_on_the_same_sandbox(
    seed_user, test_db_pool, settle_as
):
    computer_id, observed = await _abandoned_stop(
        seed_user, test_db_pool, f"Newer stop {settle_as}"
    )
    await _peer_corrects_restarts_and_stops_again(computer_id)
    newer = await get_computer(computer_id)
    manager = _manager()

    settled = await manager._settle_machine_stop(
        computer_id, settle_as, observed=observed
    )

    assert settled is False
    row = await get_computer(computer_id)
    assert row["status"] == "stopping"
    assert row["provider_ref"] == "sandbox-a"
    assert row["updated_at"] == newer["updated_at"]
    manager._revoke_computer_tokens.assert_not_awaited()
    manager._revoke_livefs.assert_not_awaited()


@pytest.mark.parametrize("settle_as", ["stopped", "running"])
async def test_a_correction_settles_the_stop_it_observed(
    seed_user, test_db_pool, settle_as
):
    computer_id, observed = await _abandoned_stop(
        seed_user, test_db_pool, f"Observed stop {settle_as}"
    )
    manager = _manager()

    assert await manager._settle_machine_stop(
        computer_id, settle_as, observed=observed
    )

    assert (await get_computer(computer_id))["status"] == settle_as
    revoked = settle_as == "stopped"
    assert manager._revoke_computer_tokens.await_count == int(revoked)
    assert manager._revoke_livefs.await_count == int(revoked)


async def test_a_held_stop_turns_away_a_second_correction(seed_user, test_db_pool):
    """Two corrections of one abandoned stop: the first restamps the row
    before revoking, so the second, holding the same read, does nothing."""
    computer_id, observed = await _abandoned_stop(
        seed_user, test_db_pool, "Second correction"
    )
    first, second = _manager(), _manager()

    held = await first._hold_observed_stop(computer_id, observed)

    assert held is not None and held > observed
    assert await second._settle_machine_stop(
        computer_id, "stopped", observed=observed
    ) is False
    second._revoke_computer_tokens.assert_not_awaited()
    assert await first._settle_machine_stop(computer_id, "stopped", observed=held)
    assert (await get_computer(computer_id))["status"] == "stopped"
