"""What ``/analyst-data`` keeps in the cache every user shares."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from src.data_client.fmp.fmp_client import FMPRequestError
from tests.conftest import create_test_app

pytestmark = pytest.mark.asyncio

URL = "/api/v1/market-data/stocks/AAPL/analyst-data"
TARGETS = [{"targetHigh": 300, "targetLow": 200, "targetConsensus": 250, "targetMedian": 255}]


class _Cache(dict):
    """The Redis client's ``get``/``set``, keeping each key's TTL."""

    def __init__(self):
        super().__init__()
        self.ttls: list[int] = []

    async def get(self, key):
        return super().get(key)

    async def set(self, key, value, ttl=None):
        self[key] = value
        self.ttls.append(ttl)


async def _grades(_symbol, limit):
    return [{"date": f"2026-01-{i % 28 + 1:02d}", "gradingCompany": f"Firm {i}"} for i in range(limit)]


@pytest_asyncio.fixture
async def route():
    """The route over a fake cache, provider and FMP client."""
    from src.server.app.market_data import router

    cache = _Cache()
    targets = AsyncMock(return_value=TARGETS)
    fmp = SimpleNamespace(get_stock_grades=AsyncMock(side_effect=_grades), close=AsyncMock())
    provider = SimpleNamespace(financial=SimpleNamespace(get_analyst_price_targets=targets))
    with (
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch("src.data_client.get_financial_data_provider", AsyncMock(return_value=provider)),
        patch("src.data_client.fmp.fmp_client.FMPClient", MagicMock(return_value=fmp)) as fmp_client,
    ):
        transport = ASGITransport(app=create_test_app(router))
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield SimpleNamespace(
                client=client, cache=cache, targets=targets, grades=fmp.get_stock_grades, fmp_client=fmp_client
            )


@pytest.mark.parametrize("failed", ["targets", "grades"])
@pytest.mark.parametrize(
    ("status", "ttl"),
    [(503, 60), (429, 60), (None, 60), (402, 900)],
    ids=["outage", "rate-limit", "no-answer", "refused-for-good"],
)
async def test_a_fetch_that_may_answer_later_is_kept_only_briefly(route, failed, status, ttl):
    getattr(route, failed).side_effect = FMPRequestError("FMP API request failed", status_code=status)

    answer = await route.client.get(URL)

    assert answer.status_code == 200
    assert route.cache.ttls == [ttl]


async def test_a_deployment_with_no_fmp_key_keeps_its_answer(route):
    """No key means no grades at all, which is this deployment's full answer."""
    route.fmp_client.side_effect = ValueError("FMP API key required.")

    answer = (await route.client.get(URL)).json()

    assert (answer["priceTargets"]["targetHigh"], answer["grades"]) == (300, [])
    assert route.cache.ttls == [900]
