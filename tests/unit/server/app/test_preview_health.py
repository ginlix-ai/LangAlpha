"""A preview card's check: it never starts a computer, and keeps one up only
while someone is working in the app."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.app import workspace_sandbox as module


@pytest.mark.asyncio
@pytest.mark.parametrize("in_use", [True, False])
async def test_a_live_app_keeps_its_computer_up_only_while_someone_is_in_it(in_use):
    manager = SimpleNamespace(keep_sandbox_alive=AsyncMock(return_value=True))
    link = SimpleNamespace(url="http://app", auth_headers=None)
    sandbox = SimpleNamespace(
        sandbox_id="sb-1", runtime=object(), get_preview_link=AsyncMock(return_value=link)
    )
    with (
        patch.object(module, "reached_workspace_on_computer", AsyncMock(return_value=({}, None))),
        patch.object(module, "sandbox_if_running", AsyncMock(return_value=sandbox)),
        patch.object(module, "head_preview", AsyncMock(return_value=SimpleNamespace(status_code=200))),
        patch.object(module.WorkspaceManager, "get_instance", return_value=manager),
    ):
        answer = await module.check_preview_health(
            "ws-1", "user-1", module.PreviewHealthRequest(port=5173, in_use=in_use)
        )
    assert answer.reachable
    assert manager.keep_sandbox_alive.await_count == in_use
