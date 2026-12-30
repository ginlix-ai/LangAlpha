"""Contract used by the agent, the personal library and the chart picker."""

import json
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from src.packs.finance import market_layouts as layouts
from src.server.dependencies.principal import Principal, get_principal
from src.server.utils import api

ROOT = Path(__file__).resolve().parents[4]
GUIDE = (
    ROOT / "plugins/langalpha_deliverables/skills/chart-layout/references/layouts.md"
)
EXAMPLE = json.loads(GUIDE.read_text().split("```json\n")[1].split("```")[0])


def test_agent_example_and_picker_presets_are_publishable():
    presets = ROOT / "web/src/packs/finance/marketLayouts"
    for item in [EXAMPLE, *(json.loads(p.read_text()) for p in presets.glob("*.json"))]:
        assert layouts.Layout.model_validate(item).model_dump(exclude_none=True) == item


def test_layout_inherits_timeframes_and_keeps_calendar_panels_daily():
    draft = {k: v for k, v in EXAMPLE.items() if k != "panels"}
    assert layouts.Layout.model_validate(draft).timeframe == "1day"
    intraday = {**draft, "timeframe": "15min"}
    assert layouts.Layout.model_validate(intraday).model_dump(exclude_none=True) == intraday
    hourly = {"symbol": "$symbol", "study": "price", "timeframe": "1hour"}
    mixed = {**EXAMPLE, "panes": [{"symbol": "$symbol", "study": "price"}, hourly]}
    assert layouts.Layout.model_validate(mixed).model_dump(exclude_none=True) == mixed
    with pytest.raises(ValidationError):
        layouts.Layout.model_validate({**mixed, "panes": [hourly], "panels": ["monthly-returns"]})
    for panel in ["big-moves", "drawdowns", "squeezes", "opening-range"]:
        layouts.Layout.model_validate({**intraday, "panels": [panel]})
    for override in [
        {"timeframe": "2min"},
        {"panes": [{**hourly, "timeframe": "2min"}]},
        {"panels": ["monthly-returns"]},
        {"panels": ["similar-periods"]},
        {"panels": ["opening-range", "squeezes"]},
        {"panels": ["opening-range"], "timeframe": "1hour"},
        {"panels": ["opening-range"], "timeframe": "30min", "openingMinutes": 15},
        {"openingMinutes": 30},
        {"timeframe": "5min", "panels": ["opening-range"], "openingMinutes": 7},
    ]:
        with pytest.raises(ValidationError):
            layouts.Layout.model_validate({**intraday, **override})


@pytest.mark.parametrize(
    "fields",
    [
        {"workspace_id": "w"},
        {"panels": ["<script>"]},
        {"panels": ["monthly-returns", "monthly-returns"]},
        {"sessions": 1},
        {"panes": [{"study": "price", "symbol": "$symbol", "ma": [20, 20]}]},
        {"panes": [{"study": "price", "symbol": "NVDA"}]},
        {"panes": [{"study": "rsi", "symbol": "$symbol"}]},
    ],
)
def test_invalid_layout_is_rejected(fields):
    with pytest.raises(ValidationError):
        layouts.Layout.model_validate({**EXAMPLE, **fields})


@pytest.mark.parametrize("kind", ["standard", "hollow", "heikin-ashi", "ohlc", "volume-profile"])
def test_candle_and_volume_settings(kind):
    pane = {
        "study": "price",
        "symbol": "$symbol",
        "candle": kind,
        "volumeOverlays": ["profile", "session", "bubbles"],
    }
    assert layouts.Pane.model_validate(pane).model_dump(exclude_none=True) == pane
    for fields in (
        {"candle": "renko"},
        {"volumeOverlays": ["profile", "profile"]},
        {"volumeOverlays": ["unknown"]},
        {"study": "drawdown"},
    ):
        with pytest.raises(ValidationError):
            layouts.Pane.model_validate({**pane, **fields})


@pytest.mark.asyncio
async def test_only_personal_computers_can_propose_and_a_proposal_is_not_a_save(
    monkeypatch,
):
    app = FastAPI()
    app.include_router(layouts.router)
    monkeypatch.setattr(api, "HOST_MODE", "platform")
    publish = AsyncMock(return_value={"id": str(uuid4())})
    monkeypatch.setattr(layouts.db, "propose", publish)
    scopes = ("agent:read", "agent:run")
    url = layouts.router.prefix
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
        for kind in ("pat", "oauth"):
            app.dependency_overrides[get_principal] = lambda: Principal(
                "u", kind, scopes=scopes
            )
            assert (await client.get(url)).status_code == 403
            assert (
                await client.post(url + "/previews", json={"layout": EXAMPLE})
            ).status_code == 403
        publish.assert_not_called()
        computer = Principal("u", "computer", scopes=scopes, computer_id=str(uuid4()))
        app.dependency_overrides[get_principal] = lambda: computer
        assert (
            await client.post(url + "/previews", json={"layout": EXAMPLE})
        ).status_code == 201
        publish.assert_awaited_once_with("u", EXAMPLE, None, None, None, None)
        assert (await client.post(url, json={"layout": EXAMPLE})).status_code == 401
        assert (await client.delete(f"{url}/{uuid4()}?revision=1")).status_code == 401
        app.dependency_overrides[api.get_current_user_id] = lambda: "u"
        assert (await client.delete(f"{url}/{uuid4()}?revision=0")).status_code == 422


@pytest.mark.asyncio
async def test_inspection_only_accepts_the_originating_users_browser_once(monkeypatch):
    from src.packs.finance import layout_inspection as inspection

    app = FastAPI()
    app.include_router(layouts.router)
    monkeypatch.setattr(api, "HOST_MODE", "platform")
    cache = AsyncMock()
    data = {}

    async def write(key, value, ttl):
        assert 0 < ttl <= 12
        data[key] = value
        return True

    async def swap(key, expected, reply):
        if data.get(key) != json.loads(expected):
            return False
        data[key] = json.loads(reply)
        return True

    cache.swap.side_effect = swap
    cache.set.side_effect = write
    cache.get.side_effect = data.get
    cache.delete.side_effect = data.pop
    monkeypatch.setattr(inspection, "get_cache_client", lambda: cache)
    url = layouts.router.prefix
    view = str(uuid4())
    image = {"png": "data:image/png;base64,iVBORw==", "report": "820×560"}
    computer = Principal(
        "u", "computer", scopes=("agent:read", "agent:run"), computer_id=str(uuid4())
    )
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as client:

        async def deliver(user, pack, name, *, view_id, request_id):
            assert (user, pack, name, view_id) == (
                "u",
                "finance",
                "layout_capture",
                view,
            )
            endpoint = f"{url}/capture/{request_id}"
            assert (await client.post(endpoint, json=image)).status_code == 401
            app.dependency_overrides[api.get_current_user_id] = lambda: "other"
            assert (await client.post(endpoint, json=image)).status_code == 404
            app.dependency_overrides[api.get_current_user_id] = lambda: "u"
            assert (await client.post(endpoint, json=image)).status_code == 204
            assert (await client.post(endpoint, json=image)).status_code == 404

        monkeypatch.setattr(inspection, "publish_pack_event", deliver)
        app.dependency_overrides[get_principal] = lambda: computer
        response = await client.post(f"{url}/inspect/{view}")
        assert response.json() == image
        assert not data
        cache.release_lock.assert_awaited_once()

        async def failed_capture(*args, request_id, **kwargs):
            result = await client.post(
                f"{url}/capture/{request_id}", json={"error": "oversize"}
            )
            assert result.status_code == 204

        monkeypatch.setattr(inspection, "publish_pack_event", failed_capture)
        response = await client.post(f"{url}/inspect/{view}")
        assert response.status_code == 502
        assert "too large" in response.json()["detail"]
        assert not data
        cache.acquire_lock.return_value = False
        assert (await client.post(f"{url}/inspect/{view}")).status_code == 429


def test_panel_program_and_actions_round_trip_as_data():
    obj = {
        **EXAMPLE,
        "panels": [
            "monthly-returns",
            {
                "id": "custom-events",
                "title": "Events",
                "render": "ctx.fillText(symbol, 8, 20)",
            },
        ],
        "onSelect": {
            "monthly-returns": {"before": "auto", "after": 20},
            "custom-events": {
                "before": 12,
                "after": 8,
                "opacity": {"selected": 1, "after": 0.4},
            },
        },
    }
    assert layouts.Layout.model_validate(obj).model_dump(exclude_none=True) == obj


@pytest.mark.parametrize(
    "extra",
    [
        {"panels": [{"id": "monthly-returns", "title": "spoof", "render": "x"}]},
        {"panels": [{"id": "custom-abc", "title": "abc", "render": "a" * 32001}]},
        {"onSelect": {"similar-periods": {"before": 10, "after": 2}}},
        {"onSelect": {"monthly-returns": {"before": 0, "after": 253}}},
        {"onSelect": {"monthly-returns": {"before": "fit", "after": 0}}},
        {"onSelect": {"monthly-returns": {"before": 0, "after": "auto"}}},
        {
            "onSelect": {
                "monthly-returns": {"before": 0, "after": 1, "opacity": {"selected": 0}}
            }
        },
    ],
)
def test_rejects_invalid_panel_programs_and_actions(extra):
    with pytest.raises(ValidationError):
        layouts.Layout.model_validate({**EXAMPLE, **extra})


def test_price_drawing_is_bounded_and_stored_as_data():
    pane = {"study": "price", "symbol": "$symbol", "draw": "throw Error('test')"}
    assert layouts.Pane.model_validate(pane).model_dump(exclude_none=True) == pane
    for override in ({"study": "drawdown"}, {"draw": ""}, {"draw": "x" * 16001}):
        with pytest.raises(ValidationError):
            layouts.Pane.model_validate({**pane, **override})


def test_pane_contract_matches_the_renderer():
    path = ROOT / "web/src/packs/finance/marketLayouts/__tests__/pane-contract.json"
    cases = json.loads(path.read_text())
    for pane in cases["valid"]:
        assert layouts.Pane.model_validate(pane).model_dump(exclude_none=True) == pane
    for pane in cases["invalid"]:
        with pytest.raises(ValidationError):
            layouts.Pane.model_validate(pane)
