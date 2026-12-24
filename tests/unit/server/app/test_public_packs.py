"""``GET /api/v1/public/packs``: the packs this server runs, for a page that
renders signed out, asked with no credential."""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from src.packs import Pack

# Imported here, outside any test's deployment: importing the app's modules
# builds the server's app with the packs running at the time.
from src.server.app.public import router


async def public_packs() -> list[str]:
    # No dependency overridden: the route must answer with no credential.
    app = FastAPI()
    app.include_router(router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        resp = await c.get("/api/v1/public/packs")
    assert resp.status_code == 200
    assert resp.headers["cache-control"] == "no-store"
    assert set(resp.json()) == {"packs"}
    return resp.json()["packs"]


@pytest.mark.asyncio
async def test_with_no_pack_running_the_list_is_empty(deploy):
    deploy()
    assert await public_packs() == []


@pytest.mark.asyncio
async def test_the_running_packs_are_listed_in_order_and_no_other(deploy):
    deploy("two", "one", on_disk=(Pack(name="one"), Pack(name="two"), Pack(name="off")))
    assert await public_packs() == ["two", "one"]

