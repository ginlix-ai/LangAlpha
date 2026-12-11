"""Market-data REST: parameters are validated before they key a cache entry or
reach a provider, and a failed upstream read answers without its error text."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from tests.conftest import create_test_app

pytestmark = pytest.mark.asyncio

_UPSTREAM_ERROR = "Server error '502 Bad Gateway' for url 'http://data.internal:8080/api/v1/x'"


@pytest_asyncio.fixture
async def client():
    from src.server.app.market_data import router

    app = create_test_app(router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def _intraday_service(**result):
    service = MagicMock()
    fields = dict(
        symbol="AAPL", interval="1min", data=[], cached=False, cache_key="k",
        ttl_remaining=None, background_refresh_triggered=False, watermark=None,
        complete=False, market_phase=None, truncated=False, header=None, error=None,
    )
    fields.update(result)
    service.get_stock_intraday = AsyncMock(return_value=SimpleNamespace(**fields))
    service.get_index_intraday = service.get_stock_intraday
    service.get_batch_stocks = AsyncMock(
        return_value=({}, {"AAPL": _UPSTREAM_ERROR}, {"total_requests": 1})
    )
    return service


async def test_upstream_error_text_stays_in_the_log(client):
    service = _intraday_service(error=_UPSTREAM_ERROR)
    with patch(
        "src.server.app.market_data.IntradayCacheService.get_instance", return_value=service
    ):
        series = await client.get("/api/v1/market-data/intraday/stocks/AAPL")
        batch = await client.post(
            "/api/v1/market-data/intraday/stocks", json={"symbols": ["AAPL"], "interval": "1min"}
        )

    assert series.status_code == 500
    assert "data.internal" not in series.text
    assert batch.status_code == 200
    assert batch.json()["errors"] == {"AAPL": "Failed to fetch intraday data"}


@pytest.mark.parametrize(
    "path, target",
    [
        ("/api/v1/market-data/market-status", "src.data_client.get_market_data_provider"),
        ("/api/v1/market-data/snapshots/stocks?symbols=AAPL",
         "src.server.app.market_data.QuoteCacheService.get_instance"),
        ("/api/v1/market-data/snapshots/stocks/AAPL",
         "src.server.app.market_data.QuoteCacheService.get_instance"),
        ("/api/v1/market-data/daily/stocks/AAPL",
         "src.server.app.market_data.DailyCacheService.get_instance"),
    ],
)
async def test_raised_upstream_errors_answer_generically(client, path, target):
    cache = AsyncMock()
    cache.get = AsyncMock(return_value=None)
    with (
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch(target, side_effect=RuntimeError(_UPSTREAM_ERROR)),
    ):
        resp = await client.get(path)

    assert resp.status_code == 500
    assert "data.internal" not in resp.text
    assert resp.json()["detail"].startswith("Failed to fetch")
