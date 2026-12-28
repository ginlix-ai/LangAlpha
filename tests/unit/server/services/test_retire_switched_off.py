"""A switch-off saved for several workspaces stops the turns already running."""

from unittest.mock import AsyncMock

import pytest

from src.server.database import home_stand_in
from src.server.database.home_workspace import (
    get_home_stand_in_id,
    get_home_workspace_id,
)
from src.server.services import mcp_apply
from src.server.services.egress import grant_resync


@pytest.mark.asyncio
async def test_a_workspace_whose_grants_stay_live_is_applied_in_the_background(
    monkeypatch,
):
    async def sync(workspace_id, user_id):
        if workspace_id == "fails":
            raise RuntimeError("db")
        return workspace_id != "superseded"

    applied = []
    monkeypatch.setattr(grant_resync, "sync_workspace_grants_now", sync)
    monkeypatch.setattr(
        mcp_apply, "schedule_proactive_apply", lambda ws, user_id: applied.append(ws)
    )

    await grant_resync.retire_switched_off("u1", ["retired", "fails", "superseded"])

    assert sorted(applied) == ["fails", "superseded"]


@pytest.mark.asyncio
@pytest.mark.parametrize("placed", [True, False])
async def test_home_is_switched_off_on_its_stand_in_too(monkeypatch, placed):
    sync = AsyncMock(return_value=True)
    monkeypatch.setattr(grant_resync, "sync_workspace_grants_now", sync)
    monkeypatch.setattr(
        home_stand_in, "read_stand_in", AsyncMock(return_value=object() if placed else None)
    )
    home = get_home_workspace_id("u1")

    await grant_resync.retire_switched_off("u1", [home])

    synced = {c.args[0] for c in sync.await_args_list}
    assert synced == ({home, get_home_stand_in_id("u1")} if placed else {home})
