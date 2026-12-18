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


@pytest.mark.parametrize(
    "path",
    [
        "/api/v1/market-data/intraday/stocks/AAPL?from=yesterday",
        "/api/v1/market-data/intraday/stocks/AAPL?to=2025-1-1",
        "/api/v1/market-data/intraday/stocks/AAPL?from=2025-02-30",
        "/api/v1/market-data/intraday/stocks/AAPL?from=0001-01-01",
        "/api/v1/market-data/intraday/stocks/AAPL?from=2025-03-01&to=2025-02-01",
        "/api/v1/market-data/intraday/indexes/GSPC?from=x",
        "/api/v1/market-data/daily/stocks/AAPL?to=2025-01-01T00:00:00",
        "/api/v1/market-data/daily/indexes/GSPC?from=%E0%A5%A8025-01-01",
        "/api/v1/market-data/intraday/stocks/" + "A" * 40,
    ],
)
async def test_free_form_windows_are_refused_before_the_cache(client, path):
    service = _intraday_service()
    with (
        patch(
            "src.server.app.market_data.IntradayCacheService.get_instance",
            return_value=service,
        ),
        patch("src.server.app.market_data.DailyCacheService.get_instance") as daily,
    ):
        resp = await client.get(path)

    assert resp.status_code == 422
    service.get_stock_intraday.assert_not_awaited()
    daily.assert_not_called()


async def test_a_valid_window_reaches_the_cache_unchanged(client):
    service = _intraday_service()
    with patch(
        "src.server.app.market_data.IntradayCacheService.get_instance", return_value=service
    ):
        resp = await client.get(
            "/api/v1/market-data/intraday/stocks/AAPL?interval=5min&from=2025-01-02&to=2025-01-03"
        )

    assert resp.status_code == 200
    kwargs = service.get_stock_intraday.await_args.kwargs
    assert (kwargs["from_date"], kwargs["to_date"]) == ("2025-01-02", "2025-01-03")


@pytest.mark.parametrize("period", ["daily", "intraday"])
async def test_history_marks_missing_volume_without_changing_numeric_zero(client, period):
    bar = dict(time=1735830000000, open=1, high=2, low=1, close=2)
    service = _intraday_service(data=[
        bar, dict(bar, time=1735916400000, volume=None), dict(bar, time=1736002800000, volume=0),
    ])
    service.get_stock_daily = service.get_stock_intraday
    target = "DailyCacheService" if period == "daily" else "IntradayCacheService"
    with patch(f"src.server.app.market_data.{target}.get_instance", return_value=service):
        response = await client.get(f"/api/v1/market-data/{period}/stocks/AAPL")
    assert response.status_code == 200
    rows = response.json()["data"]
    assert [row["volume"] for row in rows] == [0, 0, 0]
    assert [row.get("volume_missing") for row in rows] == [True, True, None]


async def test_batch_window_is_validated(client):
    service = _intraday_service()
    with patch(
        "src.server.app.market_data.IntradayCacheService.get_instance", return_value=service
    ):
        resp = await client.post(
            "/api/v1/market-data/intraday/stocks",
            json={"symbols": ["AAPL"], "interval": "1min", "from": "soon"},
        )

    assert resp.status_code == 422
    service.get_batch_stocks.assert_not_awaited()


async def test_search_query_is_bounded(client):
    with patch("src.server.services.symbol_search.search_symbols", AsyncMock()) as search:
        resp = await client.get("/api/v1/market-data/search/stocks?query=" + "a" * 101)
        too_many = await client.get(
            "/api/v1/market-data/search/stocks?query=a&"
            + "&".join(f"exchange=E{i}" for i in range(21))
        )

    assert resp.status_code == 422
    assert too_many.status_code == 422
    search.assert_not_awaited()


def _guard_lines(caplog, guard: str) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith(f"[guard:{guard}]")
    ]


@pytest.mark.parametrize(
    ("path", "route"),
    [
        ("/api/v1/market-data/intraday/stocks/" + "A" * 40,
         "/api/v1/market-data/intraday/stocks/{symbol}"),
        ("/api/v1/market-data/daily/indexes/" + "A" * 40,
         "/api/v1/market-data/daily/indexes/{symbol}"),
    ],
)
async def test_a_symbol_past_the_length_cap_is_logged_with_its_route(
    client, caplog, monkeypatch, path, route
):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    resp = await client.get(path)

    assert resp.status_code == 422
    (line,) = _guard_lines(caplog, "market_data.symbol_length")
    assert route in line and "A" * 40 not in line


async def test_too_many_exchange_filters_are_logged(client, caplog, monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    with patch("src.server.services.symbol_search.search_symbols", AsyncMock()):
        resp = await client.get(
            "/api/v1/market-data/search/stocks?query=a&"
            + "&".join(f"exchange=E{i}" for i in range(21))
        )

    assert resp.status_code == 422
    (line,) = _guard_lines(caplog, "market_data.search_exchange_cap")
    assert "/api/v1/market-data/search/stocks" in line


async def test_snapshot_symbol_list_is_bounded(client):
    resp = await client.get("/api/v1/market-data/snapshots/stocks?symbols=" + "A," * 5000)
    assert resp.status_code == 422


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
