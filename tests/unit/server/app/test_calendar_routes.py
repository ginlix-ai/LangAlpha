"""Calendar REST: a range is validated and capped before it keys a cache entry
or reaches the provider, and a failed upstream read answers without its error
text."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from tests.conftest import create_test_app

pytestmark = pytest.mark.asyncio

_UPSTREAM_ERROR = (
    "Client error '401 Unauthorized' for url "
    "'https://financialmodelingprep.com/stable/earnings-calendar?apikey=sk-secret'"
)


@pytest_asyncio.fixture
async def client():
    from src.server.app.calendar import router

    app = create_test_app(router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def _fmp(**calls):
    fmp = MagicMock()
    fmp.get_economic_calendar = AsyncMock(**calls)
    fmp.get_earnings_calendar_by_date = AsyncMock(**calls)
    fmp.close = AsyncMock()
    return fmp


@pytest.fixture
def no_cache():
    cache = MagicMock()
    cache.get = AsyncMock(return_value=None)
    cache.set = AsyncMock()
    with patch("src.server.app.calendar._earnings_cache", cache):
        yield cache


@pytest.mark.parametrize("kind", ["economic", "earnings"])
@pytest.mark.parametrize(
    "query",
    [
        "from=2025-01-01&to=2025-04-03",
        "from=0001-01-01&to=9999-12-31",
        "from=9999-12-31",
        "from=2025-03-01&to=2025-02-01",
        "from=yesterday",
    ],
)
async def test_a_range_past_the_cap_or_malformed_is_refused_before_the_provider(
    client, no_cache, kind, query
):
    fmp = _fmp(return_value=[])
    with patch("src.server.app.calendar.FMPClient", return_value=fmp):
        resp = await client.get(f"/api/v1/calendar/{kind}?{query}")

    assert resp.status_code == 422
    fmp.get_economic_calendar.assert_not_awaited()
    fmp.get_earnings_calendar_by_date.assert_not_awaited()
    no_cache.get.assert_not_awaited()


@pytest.mark.parametrize("kind", ["economic", "earnings"])
async def test_a_range_past_the_cap_is_logged_with_its_route(client, no_cache, kind, caplog, monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    with patch("src.server.app.calendar.FMPClient", return_value=_fmp(return_value=[])):
        resp = await client.get(f"/api/v1/calendar/{kind}?from=2025-01-01&to=2025-04-03")

    assert resp.status_code == 422
    (line,) = [
        r.getMessage() for r in caplog.records
        if r.getMessage().startswith("[guard:calendar.range_cap]")
    ]
    assert f"/api/v1/calendar/{kind}" in line and "93-day" in line


@pytest.mark.parametrize("kind", ["economic", "earnings"])
async def test_a_range_at_the_cap_reaches_the_provider(client, no_cache, kind):
    fmp = _fmp(return_value=[])
    with patch("src.server.app.calendar.FMPClient", return_value=fmp):
        resp = await client.get(f"/api/v1/calendar/{kind}?from=2025-01-01&to=2025-04-02")

    assert resp.status_code == 200
    call = (
        fmp.get_economic_calendar if kind == "economic" else fmp.get_earnings_calendar_by_date
    )
    call.assert_awaited_once_with(from_date="2025-01-01", to_date="2025-04-02")


@pytest.mark.parametrize("kind", ["economic", "earnings"])
async def test_a_failed_upstream_read_answers_without_its_error_text(
    client, no_cache, kind
):
    fmp = _fmp(side_effect=RuntimeError(_UPSTREAM_ERROR))
    with patch("src.server.app.calendar.FMPClient", return_value=fmp):
        resp = await client.get(f"/api/v1/calendar/{kind}?from=2025-01-01&to=2025-01-08")

    assert resp.status_code == 500
    assert resp.json()["detail"] == f"Failed to fetch the {kind} calendar"
    assert "apikey" not in resp.text and "financialmodelingprep" not in resp.text
