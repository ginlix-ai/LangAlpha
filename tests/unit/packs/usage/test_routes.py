"""The range arrives as a query string, so "90" must read as the 90-day range."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi import FastAPI

from src.packs.usage import routes, store
from src.server.utils.api import get_current_user_id

pytestmark = pytest.mark.pack("usage")

EMPTY = {
    "timezone": "UTC",
    "totals": {"turns": 0, "cost": None, "own_key_cost": None, "first_at": None},
    "models": [],
    "daily": [],
    "workspaces": [],
    "services": [],
}


def _get(monkeypatch, query: str):
    seen = []

    async def summary(user_id, since):
        seen.append(since)
        return EMPTY

    monkeypatch.setattr(store, "summary", summary)
    app = FastAPI()
    app.include_router(routes.router)
    app.dependency_overrides[get_current_user_id] = lambda: "u1"

    async def call():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            return await client.get("/api/v1/usage" + query)

    return asyncio.run(call()), seen


@pytest.mark.parametrize("days", [7, 30, 90])
def test_a_range_in_the_query_string_is_its_days(monkeypatch, days):
    response, seen = _get(monkeypatch, f"?days={days}")
    assert response.status_code == 200
    assert response.json()["days"] == days
    expected = datetime.now(timezone.utc) - timedelta(days=days)
    assert abs((seen[0] - expected).total_seconds()) < 60


def test_zero_is_all_time(monkeypatch):
    response, seen = _get(monkeypatch, "?days=0")
    assert response.status_code == 200
    assert seen == [None]


@pytest.mark.parametrize("query", ["?days=5", "?days=abc"])
def test_another_range_is_refused(monkeypatch, query):
    response, seen = _get(monkeypatch, query)
    assert response.status_code == 422
    assert seen == []
