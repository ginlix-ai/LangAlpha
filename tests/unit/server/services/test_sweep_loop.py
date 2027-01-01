"""When the shared sweep loop runs a pass."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from src.server.database import computer_cli_tokens, computer_data_tokens
from src.server.services.abandoned_sandbox_sweep import AbandonedSandboxSweeper
from src.server.services.cli_token_sweep import CliTokenSweeper
from src.server.services.data_token_sweep import DataTokenSweeper
from src.server.services.ssh_tunnel_sweep import TunnelSweeper


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sweeper", "at_once"),
    [
        (CliTokenSweeper, True),
        (DataTokenSweeper, True),
        (AbandonedSandboxSweeper, True),
        (TunnelSweeper, False),
    ],
)
async def test_a_sweep_whose_rows_are_due_already_runs_as_the_loop_starts(monkeypatch, sweeper, at_once):
    swept = asyncio.Event()

    async def sweep_once(_self):
        swept.set()

    monkeypatch.setattr(sweeper, "sweep_once", sweep_once)
    monkeypatch.setattr(sweeper, "enabled", lambda _self: True)
    loop = sweeper()
    loop.start()
    await asyncio.sleep(0.01)
    ran = swept.is_set()
    await loop.stop()

    assert ran is at_once


@pytest.mark.asyncio
async def test_a_stop_as_the_wait_runs_out_starts_no_pass(monkeypatch):
    loop = TunnelSweeper()
    passes = []

    async def sweep_once():
        passes.append(1)

    async def stopped_as_it_times_out(waiter, timeout):
        waiter.close()
        loop._stop_event.set()
        raise TimeoutError

    monkeypatch.setattr(loop, "sweep_once", sweep_once)
    monkeypatch.setattr(asyncio, "wait_for", stopped_as_it_times_out)
    await loop._loop()

    assert passes == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sweeper", "table", "first_step", "claim"),
    [
        (CliTokenSweeper, computer_cli_tokens, "_prune_calls", "claim_due"),
        (DataTokenSweeper, computer_data_tokens, "_settle_revocations", "claim_due"),
        (DataTokenSweeper, computer_data_tokens, None, "claim_revocations"),
    ],
)
async def test_a_stop_before_a_pass_claims_leaves_the_rows_to_another_worker(
    monkeypatch, sweeper, table, first_step, claim
):
    """A claimed row waits out its retry, so one claimed and never handled
    goes without a token until then."""
    loop = sweeper()
    claimed = AsyncMock(return_value=[])
    monkeypatch.setattr(table, claim, claimed)
    if first_step:
        monkeypatch.setattr(loop, first_step, AsyncMock(side_effect=loop._stop_event.set))
        await loop.sweep_once()
    else:
        loop._stop_event.set()
        await loop._settle_revocations()

    claimed.assert_not_awaited()
