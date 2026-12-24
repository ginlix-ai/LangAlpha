"""The Drive routes the comments on its files use: the list markers' counts,
which are the Drive's, so with the Drive off they are not found, and the file a
comment's link names by id."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from src.server.app import drive as drive_routes
from src.server.database.artifacts.comments import CommentCounts
from src.server.services.drive import service as drive
from src.server.services.drive.service import DriveError
from src.server.utils.api import get_current_user_id
from tests.conftest import create_test_app

_AT = datetime(2026, 11, 27, tzinfo=timezone.utc)

_ENTRY = "00000000-0000-0000-0000-0000000000d0"


@pytest_asyncio.fixture
async def client():
    app = create_test_app(drive_routes.router)
    app.dependency_overrides[get_current_user_id] = lambda: "owner"
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://t") as c:
        yield c


@pytest.fixture
def space(monkeypatch):
    opened = AsyncMock(return_value=SimpleNamespace(space_id="s1", purpose="files", manager=True))
    monkeypatch.setattr(drive, "open", opened)
    return opened


@pytest.mark.asyncio
async def test_counts_are_each_live_file_s_open_and_unread(client, space, monkeypatch):
    counted = AsyncMock(return_value={_ENTRY: CommentCounts(open=2, unread=1, total=3)})
    monkeypatch.setattr(drive_routes.artifacts_db, "drive_comment_counts", counted)

    resp = await client.get("/api/v1/drive/personal/comment-counts")

    assert resp.status_code == 200
    assert resp.json() == {"entries": {_ENTRY: {"open": 2, "unread": 1}}}
    counted.assert_awaited_once_with(user_id="owner", space_id="s1")


@pytest.mark.asyncio
async def test_counts_are_not_found_with_the_drive_off(client, space, monkeypatch):
    space.side_effect = DriveError("not_found", "No such space")
    counted = AsyncMock()
    monkeypatch.setattr(drive_routes.artifacts_db, "drive_comment_counts", counted)

    resp = await client.get("/api/v1/drive/personal/comment-counts")

    assert resp.status_code == 404
    counted.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("found", "kind"),
    [
        (SimpleNamespace(deleted_at=_AT, trash_id="t1"), "in_trash"),
        # Ended by a rename over it: nothing can restore it, so it is gone.
        (SimpleNamespace(deleted_at=_AT, trash_id=None), "not_found"),
        (None, "not_found"),
    ],
)
async def test_an_entry_asked_for_by_id_says_when_it_is_in_the_trash(
    client, space, monkeypatch, found, kind
):
    """A comment's link finds its file by id: one in the trash says so, so the
    chat can tell the owner where it is rather than that it is gone."""
    read = AsyncMock(return_value=found)
    monkeypatch.setattr(drive.reads, "entry_by_id", read)

    resp = await client.get("/api/v1/drive/personal/entry", params={"id": _ENTRY})

    assert resp.status_code == 404
    assert resp.json()["detail"]["type"] == kind
    read.assert_awaited_once_with("s1", _ENTRY)


@pytest.mark.asyncio
async def test_an_entry_asked_for_by_path_never_asks_the_trash(client, space, monkeypatch):
    monkeypatch.setattr(drive.reads, "live_entry", AsyncMock(return_value=None))
    read = AsyncMock()
    monkeypatch.setattr(drive.reads, "entry_by_id", read)

    resp = await client.get("/api/v1/drive/personal/entry", params={"path": "a.md"})

    assert resp.json()["detail"]["type"] == "not_found"
    read.assert_not_awaited()
