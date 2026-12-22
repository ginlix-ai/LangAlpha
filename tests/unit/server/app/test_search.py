"""What the search routes take and refuse before anything is searched."""

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from src.server.app import search
from src.server.models.search import SearchCursors, SearchResponse
from tests.conftest import create_test_app

THREAD = str(uuid4())


@pytest.fixture
def asked(monkeypatch):
    """The calls the routes make of the search service."""
    calls: list[tuple] = []

    async def searched(*args, **kwargs):
        calls.append((args, kwargs))
        return SearchResponse(threads=[], turns=[], files=[], next_cursor=SearchCursors())

    async def previewed(*args, **kwargs):
        calls.append((args, kwargs))

    async def yes(*_):
        return True

    async def reached(_user_id):
        return ["shared"]

    monkeypatch.setattr(search.search_service, "search", searched)
    monkeypatch.setattr(search.search_service, "preview", previewed)
    monkeypatch.setattr(search, "throttle", yes)
    monkeypatch.setattr(search, "_reached", reached)
    return calls


async def _get(path: str = "", **params):
    app = create_test_app(search.router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        return await client.get(f"/api/v1/search{path}", params=params)


@pytest.mark.asyncio
async def test_dates_reach_the_search_as_moments(asked):
    got = await _get(q="wafer", since="2026-12-01T00:00:00+08:00", until="2026-12-02T00:00:00Z")
    assert got.status_code == 200 and got.json()["corrected"] is None
    [(_, given)] = asked
    assert given["since"] == datetime(2026, 11, 30, 16, tzinfo=UTC)
    assert given["until"] == datetime(2026, 12, 2, tzinfo=UTC)
    assert given["shared"] == ["shared"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "dates",
    [
        {"since": "2026-12-01T00:00:00"},
        {"until": "2026-12-01"},
        {"since": "2026-12-01T00:00:00Z", "until": "2026-12-01T00:00:00Z"},
        # One moment in two offsets.
        {"since": "2026-12-01T08:00:00+08:00", "until": "2026-12-01T00:00:00Z"},
        {"since": "2026-12-02T00:00:00Z", "until": "2026-12-01T00:00:00Z"},
    ],
)
async def test_dates_without_an_offset_or_out_of_order_are_refused(asked, dates):
    assert (await _get(q="wafer", **dates)).status_code == 422
    assert asked == []


@pytest.mark.asyncio
async def test_a_preview_names_one_hit(asked):
    post = str(uuid4())
    assert (await _get("/preview", thread_id=THREAD, task_id="a", post_id=post)).status_code == 422
    assert asked == []
    # The service finds nothing here; what it is asked is the test.
    assert (await _get("/preview", thread_id=THREAD, post_id=post, q="wafer")).status_code == 404
    assert (await _get("/preview", thread_id=THREAD, turn_index=2, task_id="a")).status_code == 404
    first, second = asked
    assert first[0][1:] == (THREAD, None)
    assert (first[1]["post_id"], first[1]["task_id"], first[1]["q"]) == (post, None, "wafer")
    assert second[0][1:] == (THREAD, 2) and second[1]["task_id"] == "a"
