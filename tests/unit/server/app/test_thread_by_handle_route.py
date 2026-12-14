"""GET /threads/by-handle/{handle}: the credential's reach holds through the
lookup. A computer's token reaches no shared workspace by a thread's id, so
by its handle it looks in the user's own workspaces alone."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from src.server.dependencies.principal import Principal, get_principal
from src.server.services import cli_tokens
from src.server.services import thread_handles as th
from tests.conftest import create_test_app

USER = "user-1"
THREAD = "0f8fad5b-d9cb-469f-a165-70867728950e"
SHARED_WS = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
ROW = {"thread_id": THREAD, "workspace_id": SHARED_WS, "title": "T", "handle": "nvda-4821", "own": False}


async def _get(principal: Principal, path: str):
    from src.server.app.threads import router

    app = create_test_app(router)
    app.dependency_overrides[get_principal] = lambda: principal
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        return await c.get(path)


def _reach():
    reach = type("Reach", (), {"workspace_ids": frozenset({SHARED_WS})})()
    return patch(
        "src.server.services.shared_workspaces.feed.reach_of", AsyncMock(return_value=reach)
    )


@pytest.mark.asyncio
async def test_a_session_finds_a_shared_thread_by_its_handle():
    with _reach() as reach, patch.object(th.db, "visible", AsyncMock(return_value=[ROW])) as visible:
        resp = await _get(Principal(USER, "session"), "/api/v1/threads/by-handle/NVDA-4821")
    assert resp.status_code == 200
    assert resp.json()["thread_id"] == THREAD
    reach.assert_awaited_once_with(USER)
    assert visible.await_args.kwargs["shared_workspace_ids"] == [SHARED_WS]


@pytest.mark.asyncio
@pytest.mark.parametrize("ref", ["nvda-4821", THREAD])
async def test_a_computers_token_looks_in_the_users_own_workspaces_alone(ref):
    computer = Principal(USER, "computer", scopes=cli_tokens.SCOPES, computer_id="computer-1")
    # The SQL answers the own-workspace lookup: a shared thread is not in it.
    with _reach() as reach, patch.object(th.db, "visible", AsyncMock(return_value=[])) as visible:
        resp = await _get(computer, f"/api/v1/threads/by-handle/{ref}")
    assert resp.status_code == 404
    reach.assert_not_called()
    assert visible.await_args.args == (USER,)
    assert visible.await_args.kwargs["shared_workspace_ids"] == []
