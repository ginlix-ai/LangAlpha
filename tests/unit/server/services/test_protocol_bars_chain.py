"""A deployment chain with the protocol bars source ahead for one market: the
series it serves is labelled and credited by what it states, from the cache
header through the bars routes and the prices tool."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from market_protocol import PriceTreatment, Tier, to_canonical
from src.data_client.langalpha_data.bars_source import LangAlphaDataBarsSource
from src.data_client.market_data_provider import MarketDataProvider, ProviderEntry
from tests.unit.data_client.test_langalpha_data_bars_source import _ms, _Routes, bars_wire
from tests.unit.server.services.test_series_cache_core import _FakeCache

_NAME = "langalpha-data-bars"
_KEY = "ohlcv:0700.XHKG:ohlcv-1d"
_PIN = "pin:0700.XHKG:ohlcv-1d"


class _Fallback:
    """Another source covering every market, stating nothing."""

    def __init__(self, close: float = 389.0) -> None:
        self.close = close

    async def get_daily(self, symbol, **_):
        return [
            {"time": _ms(2026, 3, 2), "open": 380.0, "high": 386.0, "low": 378.0, "close": 384.0, "volume": 1.0},
            {"time": _ms(2026, 3, 3), "open": 384.0, "high": 390.0, "low": 382.0, "close": self.close, "volume": 1.0},
        ]

    async def get_snapshots(self, symbols, **_):
        return []


def _chain(routes, fallback=None) -> MarketDataProvider:
    return MarketDataProvider([
        ProviderEntry(_NAME, LangAlphaDataBarsSource(routes, markets=("hk",)), {"hk"}, snapshot_markets=set()),
        ProviderEntry("fmp", fallback or _Fallback(), {"all"}),
    ])


@pytest.fixture
def _daily(monkeypatch):
    from src.server.services.cache import daily_cache_service as dcs

    dcs.DailyCacheService._instance = None
    svc = dcs.DailyCacheService.get_instance()
    cache = _FakeCache()
    monkeypatch.setattr(dcs, "get_cache_client", lambda: cache)
    chain = {}

    async def _provider():
        return chain["provider"]

    monkeypatch.setattr(dcs, "get_market_data_provider", _provider)
    yield svc, cache, chain
    dcs.DailyCacheService._instance = None


async def _fill(svc):
    from src.data_client.instrument_clock import clock_for

    return await svc._fetch_and_store(
        _KEY, "0700.HK", "1day", None, None, False, None,
        phase="closed", clock=clock_for("0700.HK", False), base_ttl=600,
    )


@pytest.mark.asyncio
async def test_the_cache_header_and_the_bars_route_carry_what_the_series_states(_daily):
    from src.server.app.bars import _series_header

    svc, cache, chain = _daily
    chain["provider"] = _chain(_Routes(body=bars_wire()))

    _, _, env = await _fill(svc)

    header = env["header"]
    assert (header["publisher"], header["stated_publisher"]) == (_NAME, "acme")
    assert (header["price_treatment"], header["tier"]) == ("split_adjusted", "delayed_15m")
    assert cache.store[_PIN] == {
        "publisher": _NAME, "price_treatment": "split_adjusted", "feed_scope": "composite",
    }

    class _Result:
        truncated, watermark = False, header["watermark"]

    served = _series_header(to_canonical("0700.HK"), "ohlcv-1d", header, _Result())
    assert (served.publisher, served.price_treatment, served.tier) == (
        "acme", PriceTreatment.SPLIT_ADJUSTED, Tier.DELAYED_15M,
    )


@pytest.mark.asyncio
async def test_a_422_is_labelled_as_the_source_that_answered(_daily):
    svc, _, chain = _daily
    chain["provider"] = _chain(_Routes(status=422, body={}))

    _, _, env = await _fill(svc)

    header = env["header"]
    assert header["publisher"] == "fmp" and "stated_publisher" not in header
    assert "stated" not in header


@pytest.mark.asyncio
async def test_an_end_of_day_series_settles_once_it_holds_the_session(_daily, monkeypatch):
    from src.server.services.cache import _series_cache_core as core

    svc, _, chain = _daily
    chain["provider"] = _chain(_Routes(body=bars_wire(tier=Tier.EOD)))

    class _Clock:
        def __init__(self, latest):
            self.latest = latest

        def phase_reading(self, phase):
            return phase

        def expected_latest_daily_date(self, now=None):
            return self.latest

        def trading_date_of(self, ms):
            from src.data_client.instrument_clock import clock_for

            return clock_for("0700.HK", False).trading_date_of(ms)

        def current_trading_date(self, now=None):
            return self.latest

        def seconds_until_next_open(self, now=None):
            return 3600

    for latest, complete in (("2026-03-03", True), ("2026-03-04", False)):
        monkeypatch.setattr(core, "series_clock", lambda *a, _c=_Clock(latest), **k: _c)
        _, _, env = await _fill(svc)
        assert (env["header"]["tier"], env["complete"]) == ("eod", complete)


@pytest.mark.asyncio
async def test_a_pin_on_another_publisher_hands_over_with_one_revision_bump(_daily):
    # The fmp series pinned before the deployment put this source first is
    # split-adjusted too, but another publisher's series: the new head takes
    # the pin, and the revision moves once, as for moved history.
    svc, cache, chain = _daily
    chain["provider"] = MarketDataProvider([ProviderEntry("fmp", _Fallback(), {"all"})])
    _, _, env = await _fill(svc)
    assert (cache.store[_PIN], env["header"]["revision"]) == ({"publisher": "fmp"}, 0)

    chain["provider"] = _chain(_Routes(body=bars_wire()))
    _, _, env = await _fill(svc)
    assert cache.store[_PIN]["publisher"] == _NAME
    assert (env["header"]["stated_publisher"], env["header"]["revision"]) == ("acme", 1)

    # Moved final history on the handover is one rebuild too.
    cache.store.clear()
    chain["provider"] = MarketDataProvider([ProviderEntry("fmp", _Fallback(close=300.0), {"all"})])
    await _fill(svc)
    chain["provider"] = _chain(_Routes(body=bars_wire()))
    # Settled through 03-03, so that bar is final history the handover moves.
    cache.store[_KEY]["header"]["watermark"] = _ms(2026, 3, 4)
    _, _, env = await _fill(svc)
    assert env["header"]["revision"] == 1


@pytest.mark.asyncio
async def test_the_prices_tool_credits_and_labels_what_the_series_states():
    from src.tools.market_data.prices import fetch_daily_prices

    chain = _chain(_Routes(body=bars_wire()))
    with patch("src.tools.market_data.prices.get_market_data_provider", return_value=chain):
        content, artifact = await fetch_daily_prices("0700.HK", "2026-03-02", "2026-03-03")

    assert "**Prices:** adjusted for splits only, from acme" in content
    assert artifact["source"] == "acme"


@pytest.mark.asyncio
async def test_a_header_an_older_build_rewrote_refetches_the_series_whole(_daily):
    # An older build rewriting the header drops the stated publisher; the next
    # refresh then reads the entry's answer as a re-route, not a delta to splice.
    svc, cache, chain = _daily
    routes = _Routes(body=bars_wire())
    chain["provider"] = _chain(routes)
    await _fill(svc)
    stored = cache.store[_KEY]
    for field in ("stated_publisher", "stated"):
        stored["header"].pop(field, None)
    stored["complete"] = False
    routes.calls.clear()

    await svc._delta_refresh(_KEY, "0700.HK", "1day")

    header = cache.store[_KEY]["header"]
    assert len(routes.calls) == 2
    assert header["stated_publisher"] == "acme" and header["revision"] == 1
