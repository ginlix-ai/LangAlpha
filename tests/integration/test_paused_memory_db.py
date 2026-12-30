"""Letting go of a long-stopped computer's memory, against a real database.

A stop leaves the sandbox paused with its memory kept; the sweep turns that
into a real stop once per stop, and never under a start.
"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.core.sandbox.runtime import SandboxFailureKind
from src.server.database.computer import (
    create_computer,
    get_computer,
    try_claim_computer_for_start,
)
from src.server.database.paused_memory import list_computers_holding_memory
from src.server.services.paused_memory import release_paused_memory

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest.fixture(autouse=True)
def _quiet():
    with patch("src.server.database.computer._publish_shadowed", AsyncMock()):
        yield


async def _stopped(seed_user, pool, *, hours, kind="daytona_v2", name="Paused"):
    computer = await create_computer(seed_user["user_id"], kind=kind, name=name)
    computer_id = str(computer["computer_id"])
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET status='stopped', provider_ref=%s,"
            " stopped_at=NOW() - make_interval(hours => %s) WHERE computer_id=%s",
            (f"sbx-{name}", hours, computer_id),
        )
    return computer_id


def _provider(release=None, *, gone=False):
    runtime = SimpleNamespace(release_memory=AsyncMock(side_effect=release, return_value=True))
    return SimpleNamespace(
        get=AsyncMock(return_value=runtime, side_effect=LookupError("gone") if gone else None),
        classify_error=lambda _e: SandboxFailureKind.SANDBOX_GONE
        if gone else SandboxFailureKind.UNKNOWN,
    )


def _sweep(provider):
    return release_paused_memory(lambda _c: provider, lambda _c: 24)


async def test_memory_goes_once_per_stop_and_only_when_long_stopped(seed_user, test_db_pool):
    old = await _stopped(seed_user, test_db_pool, hours=30, name="Old")
    await _stopped(seed_user, test_db_pool, hours=2, name="Recent")
    await _stopped(seed_user, test_db_pool, hours=30, kind="daytona", name="Other")
    provider = _provider()
    assert await _sweep(provider) == 1
    provider.get.assert_awaited_once_with("sbx-Old")
    assert await _sweep(provider) == 0

    async with test_db_pool.connection() as conn:  # started and stopped again since
        await conn.execute(
            "UPDATE computers SET stopped_at=NOW() - interval '25 hours', config = jsonb_set("
            "config, '{memory_released_at}', to_jsonb(NOW() - interval '26 hours'))"
            " WHERE computer_id=%s", (old,),
        )
    assert await _sweep(provider) == 1


async def test_a_start_waits_for_a_release_under_way(seed_user, test_db_pool):
    computer_id = await _stopped(seed_user, test_db_pool, hours=30)
    releasing, finish = asyncio.Event(), asyncio.Event()

    async def release():
        releasing.set()
        await finish.wait()
        return True

    sweep = asyncio.create_task(_sweep(_provider(release)))
    await asyncio.wait_for(releasing.wait(), 5)
    start = asyncio.create_task(try_claim_computer_for_start(computer_id))
    await asyncio.sleep(0.2)
    assert not start.done()
    # Another worker's sweep passes over it rather than wait.
    assert await _sweep(_provider()) == 0
    finish.set()
    assert await sweep == 1
    assert (await start)["status"] == "starting"


async def test_a_computer_stopped_again_since_it_was_listed_keeps_its_memory(
    seed_user, test_db_pool
):
    computer_id = await _stopped(seed_user, test_db_pool, hours=30)
    provider = _provider()

    listed = await list_computers_holding_memory(["daytona_v2"])
    async with test_db_pool.connection() as conn:
        await conn.execute(
            "UPDATE computers SET stopped_at=NOW() WHERE computer_id=%s", (computer_id,)
        )
    with patch(
        "src.server.database.paused_memory.list_computers_holding_memory",
        AsyncMock(return_value=listed),
    ):
        assert await _sweep(provider) == 0
    provider.get.assert_not_awaited()


async def test_a_release_that_did_not_happen_is_tried_again(seed_user, test_db_pool):
    computer_id = await _stopped(seed_user, test_db_pool, hours=30)

    async def running():
        return False

    assert await _sweep(_provider(running)) == 0
    assert "memory_released_at" not in (await get_computer(computer_id))["config"]
    assert await _sweep(_provider()) == 1


async def test_a_sandbox_that_is_gone_holds_nothing(seed_user, test_db_pool):
    await _stopped(seed_user, test_db_pool, hours=30)
    assert await _sweep(_provider(gone=True)) == 1
    assert await _sweep(_provider()) == 0
