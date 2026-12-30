"""Noting an opened link and the list over HTTP: a link that does not open
notes nothing, and neither does a file the person has themselves."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from src.server.app import shared_with_me as routes
from src.server.app.share_access import DriveAt, LinkAccess, WorkspaceAt
from src.server.database.shared_with_me import SharedFile
from src.server.services.drive.service import DriveError
from src.server.services.shared_with_me import Listed
from tests.conftest import create_test_app

pytestmark = pytest.mark.asyncio

USER = "test-user-123"  # who create_test_app authenticates as
CODE = "k3Vq9ZtR2mXa"
URL = "/api/v1/shared-with-me"
AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _access(kind="file", *, owner=False, **reach) -> LinkAccess:
    return LinkAccess(SimpleNamespace(kind=kind, code=CODE), owner=owner, **reach)


@pytest.fixture
def world(monkeypatch):
    state = SimpleNamespace(resolve=AsyncMock(), opened=AsyncMock(), removed=AsyncMock())
    monkeypatch.setattr(routes, "resolve_link", state.resolve)
    monkeypatch.setattr(routes.rows, "opened", state.opened)
    monkeypatch.setattr(routes.rows, "removed", state.removed)
    return state


@pytest_asyncio.fixture
async def client():
    app = create_test_app(routes.router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


@pytest.mark.parametrize("access", [_access(), _access("drive_link", member=True)])
async def test_a_file_of_someone_elses_is_noted(world, client, access):
    world.resolve.return_value = access
    assert (await client.put(f"{URL}/{CODE}")).status_code == 204
    world.resolve.assert_awaited_once_with(CODE, user_id=USER)
    world.opened.assert_awaited_once_with(USER, CODE)


@pytest.mark.parametrize(
    "access",
    [
        _access(owner=True),
        _access("drive_link", member=True, place=DriveAt("team-semis", "a.md", "Semis")),
        _access(member=True, place=WorkspaceAt("ws-1", "a.md", "Earnings")),
        _access("app"),
        # A conversation's token is no file's.
        None,
    ],
)
async def test_what_the_list_never_holds_is_not_noted(world, client, access):
    world.resolve.return_value = access
    assert (await client.put(f"{URL}/{CODE}")).status_code == 204
    world.opened.assert_not_awaited()


async def test_a_link_that_does_not_open_is_not_noted(world, client):
    world.resolve.side_effect = HTTPException(status_code=404, detail="Shared thread not found")
    assert (await client.put(f"{URL}/{CODE}")).status_code == 404
    world.opened.assert_not_awaited()


async def test_a_file_comes_off_the_list_without_its_link_being_opened(world, client):
    assert (await client.delete(f"{URL}/{CODE}")).status_code == 204
    world.removed.assert_awaited_once_with(USER, CODE)
    world.resolve.assert_not_awaited()


async def test_the_list_says_who_each_file_is_open_to(world, client, monkeypatch):
    file = SharedFile(
        code=CODE, name="q3.md", owner_id="mei", workspace_id=None, audience="organization",
        audience_team_id="t-1", updated_at=AT, opened_at=None,
    )
    monkeypatch.setattr(
        routes.shared_with_me, "listed", AsyncMock(return_value=([Listed(file, "Semis", "Mei")], True))
    )
    # Neither whose it is nor the team by its id.
    assert (await client.get(URL)).json() == {
        "files": [
            {
                "code": CODE, "name": "q3.md", "audience": "team", "audience_name": "Semis",
                "shared_by": "Mei", "updated_at": "2026-01-01T00:00:00Z", "opened_at": None,
            }
        ],
        "truncated": True,
    }


async def test_a_list_that_cannot_be_read_now_says_to_retry(client, monkeypatch):
    monkeypatch.setattr(
        routes.shared_with_me, "listed", AsyncMock(side_effect=DriveError("unavailable", "try again"))
    )
    resp = await client.get(URL)
    assert resp.status_code == 503 and "retry-after" in resp.headers
