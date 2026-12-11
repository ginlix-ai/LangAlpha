"""The protocol bars source a deployment can place in its chain for some markets.

The fake transport answers with wire ``market_protocol`` builds itself, behind
the real route contracts, so a drift between what the route serves and what
this source reads fails here.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest

from market_protocol import FeedScope, PriceTreatment, Tier, build_series, to_canonical
from src.data_client.base import IntervalNotSupported, credited_to, stated_of
from src.data_client.instrument_clock import clock_for
from src.data_client.langalpha_data.bars_source import LangAlphaDataBarsSource
from src.data_client.langalpha_data.v2_routes import LangAlphaDataV2Routes
from src.data_client.market_data_provider import MarketDataProvider, ProviderEntry
from src.data_client.normalize import StatedLineage

_HK = timezone(timedelta(hours=8))
_NAME = "langalpha-data-bars"


def _ms(*args: int) -> int:
    return int(datetime(*args, tzinfo=_HK).timestamp() * 1000)


class _Routes(LangAlphaDataV2Routes):
    """The real route contracts over a scripted transport."""

    def __init__(self, status: int = 200, body: Any = None) -> None:
        self.status = status
        self.body = body
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def _v2_get(self, path, params=None, *, user_id=None) -> httpx.Response:
        self.calls.append((path, dict(params or {})))
        request = httpx.Request("GET", f"http://langalpha-data.test{path}")
        return httpx.Response(self.status, json=self.body, request=request)


def bars_wire(
    symbol: str = "0700.HK", *, publisher: str = "acme",
    treatment: PriceTreatment = PriceTreatment.SPLIT_ADJUSTED, tier: Tier = Tier.DELAYED_15M,
    schema: str = "ohlcv-1d",
) -> dict[str, Any]:
    rows = [
        {"time": _ms(2026, 3, 2), "open": 380.0, "high": 386.0, "low": 378.0,
         "close": 384.0, "volume": 1200.0},
        {"time": _ms(2026, 3, 3), "open": 384.0, "high": 390.0, "low": 382.0,
         "close": 389.0, "volume": 900.0},
    ]
    return build_series(
        rows, ref=to_canonical(symbol), schema=schema, publisher=publisher,
        price_treatment=treatment, tier=tier,
    ).to_wire()


def _source(routes: _Routes, markets=("hk",)) -> LangAlphaDataBarsSource:
    return LangAlphaDataBarsSource(routes, markets=markets)


@pytest.mark.asyncio
async def test_daily_bars_ask_split_adjusted_and_carry_what_the_series_states():
    routes = _Routes(body=bars_wire())

    result = await _source(routes).get_daily("0700.HK", "2026-03-02", "2026-03-03")

    assert [b["close"] for b in result.bars] == [384.0, 389.0]
    assert result.lineage == StatedLineage(
        PriceTreatment.SPLIT_ADJUSTED, Tier.DELAYED_15M, FeedScope.COMPOSITE, "acme",
    )
    path, params = routes.calls[0]
    assert path == "/api/v2/data/bars/0700.XHKG"
    assert params == {
        "schema": "ohlcv-1d", "start": _ms(2026, 3, 2),
        "end": _ms(2026, 3, 3) + 86_400_000 - 1, "price_treatment": "split_adjusted",
    }


@pytest.mark.asyncio
async def test_a_series_with_holes_inside_its_window_is_incomplete():
    # The route names missing sessions inside the range it returned while
    # nothing cut either end: the series is short of its window all the same,
    # so it is refilled whole, never settled as complete.
    wire = bars_wire()
    wire["header"]["coverage"] = {
        **(wire["header"].get("coverage") or {}), "truncated": False,
        "gaps": [{"start": _ms(2026, 3, 2, 12), "end": _ms(2026, 3, 2, 13)}],
    }

    result = await _source(_Routes(body=wire)).get_daily("0700.HK", "2026-03-02", "2026-03-03")

    assert (result.truncated, result.incomplete) == (False, True)
    whole = await _source(_Routes(body=bars_wire())).get_daily("0700.HK", "2026-03-02", "2026-03-03")
    assert (whole.truncated, whole.incomplete) == (False, False)


@pytest.mark.asyncio
async def test_a_capped_series_is_truncated_not_incomplete():
    # The route's truncated flag is a size cap cutting an end: the series is
    # short of its window, but no session inside it is missing.
    wire = bars_wire()
    wire["header"]["coverage"] = {**(wire["header"].get("coverage") or {}), "truncated": True}

    result = await _source(_Routes(body=wire)).get_daily("0700.HK", "2026-03-02", "2026-03-03")

    assert (result.truncated, result.incomplete) == (True, False)


@pytest.mark.asyncio
async def test_an_index_is_asked_no_treatment():
    routes = _Routes(body=bars_wire("^HSI", treatment=PriceTreatment.RAW))

    result = await _source(routes).get_daily("^HSI", "2026-03-02", "2026-03-03", is_index=True)

    assert result.lineage.treatment is PriceTreatment.RAW
    assert "price_treatment" not in routes.calls[0][1]


@pytest.mark.asyncio
async def test_intraday_asks_the_routes_schema_and_refuses_one_it_has_not():
    routes = _Routes(body=bars_wire(schema="ohlcv-5m"))
    await _source(routes).get_intraday("0700.HK", "5min", "2026-03-02", "2026-03-02")
    assert routes.calls[0][1]["schema"] == "ohlcv-5m"

    with pytest.raises(IntervalNotSupported):
        await _source(routes).get_intraday("0700.HK", "2m", "2026-03-02", "2026-03-02")


@pytest.mark.asyncio
async def test_us_intraday_asks_the_trade_dates_not_the_civil_days():
    # A US trade date opens with the overnight session on the evening before,
    # and that evening's bars are filed under the next date, so civil midnight
    # would drop the date's own overnight bars and take the next date's.
    ny = timezone(timedelta(hours=-5))
    routes = _Routes(body=bars_wire("AAPL", schema="ohlcv-5m"))

    await _source(routes, markets=("us",)).get_intraday("AAPL", "5min", "2026-12-08", "2026-12-08")

    params = routes.calls[0][1]
    clock = clock_for("AAPL")
    assert params["start"] == clock.trading_day_start_ms("2026-12-08")
    assert params["start"] < int(datetime(2026, 12, 8, tzinfo=ny).timestamp() * 1000)
    assert params["end"] == clock.trading_day_start_ms("2026-12-09") - 1
    assert params["end"] < int(datetime(2026, 12, 9, tzinfo=ny).timestamp() * 1000) - 1
    assert clock.trading_date_of(params["start"]) == clock.trading_date_of(params["end"]) == "2026-12-08"


@pytest.mark.asyncio
async def test_the_last_representable_day_is_still_asked():
    # 9999-12-31 has no next trade date to end before; an OverflowError would
    # send the chain to another vendor.
    routes = _Routes(body=bars_wire("AAPL", schema="ohlcv-5m"))

    await _source(routes, markets=("us",)).get_intraday("AAPL", "5min", "2026-12-08", "9999-12-31")

    assert routes.calls[0][1]["end"] > routes.calls[0][1]["start"]


@pytest.mark.asyncio
async def test_a_market_it_is_not_configured_for_is_never_asked():
    routes = _Routes(body=bars_wire("AAPL"))

    assert (await _source(routes).get_daily("AAPL", "2026-03-02", "2026-03-03")).bars == []
    assert (await _source(routes).get_intraday("AAPL", "5min", "2026-03-02")).bars == []
    assert routes.calls == []


@pytest.mark.asyncio
async def test_404_is_no_data_and_every_other_failure_raises():
    assert (await _source(_Routes(status=404)).get_daily("0700.HK")).bars == []
    for status in (422, 429, 503):
        with pytest.raises(httpx.HTTPStatusError):
            await _source(_Routes(status=status, body={})).get_daily("0700.HK")


@pytest.mark.asyncio
async def test_a_series_of_another_treatment_than_asked_is_refused():
    # A service that ignores the ask answers at its own treatment; mixing it in
    # would put an unadjusted series where charts expect split-adjusted.
    routes = _Routes(body=bars_wire(treatment=PriceTreatment.RAW))
    with pytest.raises(ValueError, match="raw"):
        await _source(routes).get_daily("0700.HK")


@pytest.mark.parametrize("unnamed", [None, "absent"])
@pytest.mark.asyncio
async def test_a_series_naming_no_publisher_is_refused(unnamed):
    # Stored under the chain name, it would take live ticks and its publisher's
    # rules would be the transport's; the chain falls through instead.
    wire = bars_wire(schema="ohlcv-5m")
    if unnamed is None:
        wire["header"]["publisher"] = None
    else:
        del wire["header"]["publisher"]
    with pytest.raises(ValueError, match="names no publisher"):
        await _source(_Routes(body=wire)).get_intraday("0700.HK", "5min", "2026-03-02", "2026-03-02")

    class Fallback:
        async def get_intraday(self, symbol, **_):
            return [{"time": _ms(2026, 3, 2, 9, 30), "open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0}]

    chain = MarketDataProvider([
        ProviderEntry(_NAME, _source(_Routes(body=wire)), {"hk"}),
        ProviderEntry("fmp", Fallback(), {"all"}),
    ])
    fetched = await chain.get_intraday_with_source("0700.HK", interval="5min")
    assert (fetched[1], stated_of(fetched)) == ("fmp", None)

    # A series with no bars is no data, whatever its header says.
    wire["records"] = []
    assert (await _source(_Routes(body=wire)).get_intraday("0700.HK", "5min", "2026-03-02")).bars == []


@pytest.mark.asyncio
async def test_it_serves_no_quotes():
    assert await _source(_Routes()).get_snapshots(["0700.HK"]) == []


@pytest.mark.asyncio
async def test_ahead_of_another_source_it_serves_and_a_422_falls_through():
    class Fallback:
        async def get_daily(self, symbol, **_):
            return [{"time": _ms(2026, 3, 3), "open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0}]

    def chain(routes):
        return MarketDataProvider([
            ProviderEntry(_NAME, _source(routes), {"hk"}),
            ProviderEntry("fmp", Fallback(), {"all"}),
        ])

    fetched = await chain(_Routes(body=bars_wire())).get_daily_with_source("0700.HK")
    assert (fetched[1], credited_to(fetched)) == (_NAME, "acme")
    assert stated_of(fetched).tier is Tier.DELAYED_15M

    fetched = await chain(_Routes(status=422, body={})).get_daily_with_source("0700.HK")
    assert (fetched[1], credited_to(fetched), stated_of(fetched)) == ("fmp", "fmp", None)

    # A market it is not configured for never reaches it.
    routes = _Routes(body=bars_wire())
    fetched = await chain(routes).get_daily_with_source("AAPL")
    assert fetched[1] == "fmp" and routes.calls == []


@pytest.fixture
def _registry(monkeypatch):
    """The registry with every source buildable and a stand-in data client."""
    from src.data_client import langalpha_data, registry

    for name, (_, build) in list(registry._SOURCE_REGISTRY.items()):
        monkeypatch.setitem(registry._SOURCE_REGISTRY, name, (lambda: True, build))
    monkeypatch.setitem(
        registry._MARKET_SCOPED_SOURCE_REGISTRY, _NAME,
        (lambda: True, registry._MARKET_SCOPED_SOURCE_REGISTRY[_NAME][1]),
    )

    async def _client():
        return _Routes()

    monkeypatch.setattr(langalpha_data, "get_langalpha_data_client", _client)
    monkeypatch.setattr(registry, "_load_routing_table", lambda: None)
    monkeypatch.setattr(registry, "_market_data_provider", None)
    monkeypatch.setattr("src.data_client.fmp.data_source.FMPDataSource", lambda: object())
    yield registry
    registry._market_data_provider = None


@pytest.mark.asyncio
async def test_the_shipped_chain_is_unchanged(_registry):
    chain = await _registry.get_market_data_provider()

    def kinds(e):
        return tuple(
            None if m is None else sorted(m)
            for m in (e.markets, e.intraday_markets, e.daily_markets, e.snapshot_markets)
        )

    assert [(e.name, *kinds(e)) for e in chain.entries] == [
        ("langalpha-data", ["us"], None, None, None),
        ("tushare", ["cn"], [], None, ["cn"]),
        ("yfinance", [], ["non-us"], None, None),
        ("fmp", ["all"], None, None, None),
        ("yfinance", ["all"], None, None, None),
    ]
    assert not any(isinstance(e.source, LangAlphaDataBarsSource) and e.name != "tushare"
                   for e in chain.entries)


@pytest.mark.asyncio
async def test_an_entry_naming_no_markets_is_built_for_the_markets_it_is_routed(_registry, monkeypatch):
    # The chain routes an entry without ``markets`` every market; the source
    # it builds must answer them, not refuse every one.
    monkeypatch.setattr("src.config.settings.get_market_data_providers", lambda: [
        {"name": _NAME, "snapshot_markets": []},
        {"name": "fmp", "markets": ["all"]},
    ])

    chain = await _registry.get_market_data_provider()

    entry = chain.entries[0]
    assert chain.source_names_for("0700.HK", "daily") == [_NAME, "fmp"]
    assert entry.source.markets == {"all"}


@pytest.mark.asyncio
async def test_a_deployment_places_it_ahead_for_its_markets(_registry, monkeypatch):
    monkeypatch.setattr("src.config.settings.get_market_data_providers", lambda: [
        {"name": _NAME, "markets": ["hk"], "intraday_markets": None,
         "daily_markets": ["hk", "jp"], "snapshot_markets": []},
        {"name": "fmp", "markets": ["all"]},
    ])

    chain = await _registry.get_market_data_provider()

    entry = chain.entries[0]
    assert entry.name == _NAME and entry.snapshot_markets == set()
    assert isinstance(entry.source, LangAlphaDataBarsSource)
    assert entry.source.markets == {"hk", "jp"}
    assert chain.source_names_for("0700.HK", "daily") == [_NAME, "fmp"]
    assert chain.source_names_for("AAPL", "daily") == ["fmp"]


@pytest.mark.asyncio
async def test_the_source_answers_every_market_a_routing_cell_may_promote_it_to(_registry, monkeypatch):
    # A cell may promote an entry to any market its config names under any
    # capability (``ProviderEntry.scope``), snapshots included; the source
    # must not then refuse that market's bars.
    monkeypatch.setattr("src.config.settings.get_market_data_providers", lambda: [
        {"name": _NAME, "markets": ["us"], "snapshot_markets": ["hk"]},
        {"name": "fmp", "markets": ["all"]},
    ])

    chain = await _registry.get_market_data_provider()

    entry = chain.entries[0]
    assert entry.source.markets == entry.scope == {"us", "hk"}


@pytest.mark.asyncio
@pytest.mark.parametrize(("cap", "gaps"), [(False, False), (True, False), (False, True), (True, True)])
async def test_a_cap_or_missing_sessions_reach_the_chain_as_short_of_the_window(cap, gaps):
    # The series cache refreshes such a series sooner, refills it whole and
    # never settles it complete, whichever of the two it is.
    from src.data_client.market_data_provider import MarketDataProvider, ProviderEntry

    wire = bars_wire()
    wire["header"]["coverage"] = {
        **(wire["header"].get("coverage") or {}), "truncated": cap,
        "gaps": [{"start": _ms(2026, 3, 2, 12), "end": _ms(2026, 3, 2, 13)}] if gaps else [],
    }
    chain = MarketDataProvider([ProviderEntry("langalpha-data-bars", _source(_Routes(body=wire)), {"all"})])

    _, _, short = await chain.get_daily_with_source("0700.HK", "2026-03-02", "2026-03-03")

    assert short is (cap or gaps)
