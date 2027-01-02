"""What is charged for work done on a thread between its turns: one row for the
model and web calls together, written however the work ends."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.server.services.persistence.between_turns import charged
from src.utils.tracking.tool_usage import get_tool_tracker


@pytest.fixture
def written(monkeypatch):
    persist = AsyncMock(return_value=True)
    monkeypatch.setattr("src.server.services.persistence.usage.persist_between_turns", persist)
    monkeypatch.setattr(
        "src.server.services.thread_agent.thread_route",
        AsyncMock(return_value=({"workspace_id": "ws-1"}, SimpleNamespace(owner_id="owner"))),
    )
    monkeypatch.setattr(
        "src.server.services.shared_workspaces.turn.TurnIdentity.of",
        AsyncMock(return_value=SimpleNamespace(recorded_as="payer")),
    )
    return persist


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ends", "status"), [(None, "completed"), (RuntimeError(), "error"), (asyncio.CancelledError(), "cancelled")]
)
async def test_what_was_used_is_charged_however_the_work_ends(written, ends, status):
    before = get_tool_tracker()
    try:
        async with charged("t-1", "u-1", verb="wakeup_check"):
            get_tool_tracker().record_usage("parallel_decide")
            if ends is not None:
                raise ends
    except (RuntimeError, asyncio.CancelledError) as e:
        assert e is ends
    assert get_tool_tracker() is before
    row = written.await_args.kwargs
    assert (row["user_id"], row["verb"], row["status"]) == ("payer", "wakeup_check", status)
    assert row["tool_usage"] == {"parallel_decide": 1}


@pytest.mark.asyncio
async def test_work_that_used_nothing_writes_no_row(written):
    async with charged("t-1", "u-1", verb="wakeup_check"):
        pass
    written.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("billing", "own_key"), [(["byok"], True), (["byok", "platform"], False), ([], False)]
)
async def test_a_row_that_cannot_be_priced_still_knows_whose_key_it_ran_on(written, monkeypatch, billing, own_key):
    monkeypatch.setattr(
        "src.utils.tracking.per_call_token_tracker.PerCallTokenTracker.get_per_call_records",
        lambda _self: [{"billing_type": b} for b in billing],
    )
    async with charged("t-1", "u-1", verb="wakeup_check"):
        get_tool_tracker().record_usage("parallel_decide")
    assert written.await_args.kwargs["is_byok"] is own_key
