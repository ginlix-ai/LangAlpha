"""An item's page and history: a version that has never been live (the
draft, or one discarded or passed over) is listed only to the item's
maintainers and the organization's admins, and so are the acts on it."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from src.server.services.org_catalog import views
from tests.unit.server.services.org_catalog._support import ITEM, item, viewer

_AT = "2026-12-01T00:00:00Z"


def _version(n: int, went_live: bool) -> dict:
    return {
        "version": n, "note": "n", "publisher_name": None, "published_at": _AT,
        "content_hash": f"sha256:{n}", "file_count": 1, "archive_bytes": 3,
        "went_live_at": _AT if went_live else None,
    }


@pytest.fixture
def stored(monkeypatch):
    """v1 went live, v2 was passed over by v3, which is live; v4 is the draft."""
    def setup(*, maintainer: bool):
        row = item(live_version=3, draft_version=4, last_version=4, audience_org=True,
                   maintainer=maintainer, description="d", reaches_me=True, shadows_own=False,
                   live_note=None, live_published_at=_AT, updated_at=_AT)
        monkeypatch.setattr(views.db, "get_item", AsyncMock(return_value=row))
        monkeypatch.setattr(views.db, "list_versions", AsyncMock(return_value=[
            _version(4, False), _version(3, True), _version(2, False), _version(1, True),
        ]))
        monkeypatch.setattr(views.db, "list_maintainers", AsyncMock(return_value=[]))
        monkeypatch.setattr(views.db, "list_open_requests", AsyncMock(return_value=[]))
        monkeypatch.setattr(views.db, "list_events", AsyncMock(return_value=[
            {"action": a, "actor_id": "u", "actor_name": None, "version": v, "detail": {}, "at": _AT}
            for a, v in [("draft_published", 4), ("version_published", 3),
                         ("published", 2), ("audience_changed", None), ("moved", 1)]
        ]))
    return setup


@pytest.mark.asyncio
@pytest.mark.parametrize(("maintainer", "listed"), [(False, [3, 1]), (True, [4, 3, 2, 1])],
                         ids=["member", "maintainer"])
async def test_a_version_never_live_is_listed_only_to_maintainers(stored, maintainer, listed):
    stored(maintainer=maintainer)
    page = await views.detail(viewer(user_id="u-1"), ITEM)
    assert [v.version for v in page.versions] == listed


@pytest.mark.asyncio
async def test_a_members_history_is_read_without_the_draft_acts(stored):
    """Left out in the query, before its cap, so a history whose newest
    acts are all a maintainer's still shows the member what they may see."""
    stored(maintainer=False)
    await views.events(viewer(user_id="u-1"), ITEM)
    assert views.db.list_events.await_args.args == (ITEM,)
    assert views.db.list_events.await_args.kwargs == {
        "hide": frozenset({"draft_published", "draft_discarded"})
    }


@pytest.mark.asyncio
async def test_a_maintainers_history_is_whole(stored):
    stored(maintainer=True)
    assert len((await views.events(viewer(user_id="u-1"), ITEM)).events) == 5
    assert views.db.list_events.await_args.kwargs == {"hide": None}
