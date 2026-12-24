"""/market-status market scoping: validated param, per-market cache key, passthrough."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from tests.conftest import create_test_app

pytestmark = pytest.mark.asyncio

_RAW = {
    "market": "open",
    "afterHours": False,
    "earlyHours": False,
    "serverTime": "2026-09-08T10:00:00-04:00",
    "exchanges": {"nasdaq": "open"},
}


@pytest_asyncio.fixture
async def client():
    from src.server.app.market_data import router

    app = create_test_app(router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def _stubs():
    cache = AsyncMock()
    cache.get = AsyncMock(return_value=None)
    cache.set = AsyncMock()
    provider = AsyncMock()
    provider.get_market_status = AsyncMock(return_value=_RAW)
    provider.source_names_for_market = MagicMock(return_value=["fmp"])
    return cache, provider


def _patches(cache, provider):
    return (
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch("src.data_client.get_market_data_provider", AsyncMock(return_value=provider)),
    )


async def test_defaults_to_us_and_scopes_the_cache_key(client):
    cache, provider = _stubs()
    p1, p2 = _patches(cache, provider)
    with p1, p2:
        resp = await client.get("/api/v1/market-data/market-status")

    assert resp.status_code == 200
    provider.get_market_status.assert_awaited_once()
    assert provider.get_market_status.await_args.kwargs["market"] == "us"
    assert cache.get.await_args.args[0] == "market:status:us"
    assert cache.set.await_args.args[0] == "market:status:us"


async def test_market_param_reaches_the_provider_on_its_own_key(client):
    cache, provider = _stubs()
    p1, p2 = _patches(cache, provider)
    with p1, p2:
        resp = await client.get("/api/v1/market-data/market-status?market=cn")

    assert resp.status_code == 200
    assert provider.get_market_status.await_args.kwargs["market"] == "cn"
    assert cache.get.await_args.args[0] == "market:status:cn"
    provider.source_names_for_market.assert_called_once_with("cn")


async def test_unsupported_market_is_400(client):
    cache, provider = _stubs()
    p1, p2 = _patches(cache, provider)
    with p1, p2:
        resp = await client.get("/api/v1/market-data/market-status?market=jp")

    assert resp.status_code == 400
    provider.get_market_status.assert_not_called()


async def test_alias_route_carries_the_market_through(client):
    cache, provider = _stubs()
    p1, p2 = _patches(cache, provider)
    with p1, p2:
        resp = await client.get("/api/v1/market-data/status?market=hk")

    assert resp.status_code == 200
    assert provider.get_market_status.await_args.kwargs["market"] == "hk"


def _at_us(*now):
    """Patch the route's US clock to New York *now*."""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from src.packs.finance import market_hours

    at = datetime(*now, tzinfo=ZoneInfo("America/New_York"))
    return patch(
        "src.server.app.market_data.us_market_status",
        lambda: market_hours.us_market_status(at),
    )


@pytest.mark.parametrize("upstream", [{}, {"overnight": False}, {"overnight": True}],
                         ids=["omitted", "false", "true"])
async def test_the_us_overnight_flag_is_the_calendars_whatever_the_upstream_says(client, upstream):
    cache, provider = _stubs()
    provider.get_market_status = AsyncMock(return_value={**_RAW, "market": "extended-hours", **upstream})
    p1, p2 = _patches(cache, provider)
    with p1, p2, _at_us(2026, 12, 7, 22, 0):
        assert (await client.get("/api/v1/market-data/market-status")).json()["overnight"] is True
    with p1, p2, _at_us(2026, 12, 8, 10, 0):
        assert (await client.get("/api/v1/market-data/market-status")).json()["overnight"] is False


async def test_a_cached_status_turns_overnight_with_the_clock(client):
    cache, provider = _stubs()
    cache.get = AsyncMock(return_value={**_RAW, "market": "closed", "overnight": False, "providers": ["fmp"]})
    p1, p2 = _patches(cache, provider)
    with p1, p2, _at_us(2026, 12, 7, 21, 0, 10):
        assert (await client.get("/api/v1/market-data/market-status")).json()["overnight"] is True
    provider.get_market_status.assert_not_called()


async def test_another_market_keeps_its_own_answer(client):
    cache, provider = _stubs()
    p1, p2 = _patches(cache, provider)
    with p1, p2, _at_us(2026, 12, 7, 22, 0):
        assert (await client.get("/api/v1/market-data/market-status?market=hk")).json()["overnight"] is None


@pytest.mark.parametrize("now, market, overnight", [
    ((2026, 12, 7, 22, 0), "extended-hours", True),
    ((2026, 12, 8, 2, 0), "extended-hours", True),
    ((2026, 12, 7, 20, 30), "closed", False),
    ((2026, 12, 11, 22, 0), "closed", False),
    ((2026, 12, 13, 22, 0), "extended-hours", True),
    ((2026, 12, 8, 5, 0), "extended-hours", False),
])
async def test_the_local_sources_derive_the_overnight_session(now, market, overnight):
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from src.data_client.fmp.data_source import FMPDataSource
    from src.data_client.yfinance.data_source import YFinanceDataSource
    from src.packs.finance import market_hours

    at = datetime(*now, tzinfo=ZoneInfo("America/New_York"))
    status = market_hours.us_market_status(at)
    assert (status["market"], status["overnight"]) == (market, overnight)
    assert status["earlyHours"] is (now == (2026, 12, 8, 5, 0))
    # Both local sources answer with the one rule.
    real = market_hours.us_market_status
    with patch.object(market_hours, "us_market_status", lambda: real(at)):
        for source in (FMPDataSource.__new__(FMPDataSource), YFinanceDataSource.__new__(YFinanceDataSource)):
            assert await source.get_market_status() == status
