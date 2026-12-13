"""The yfinance quote's previous close, volume and precision — no network."""

from __future__ import annotations

from datetime import datetime
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest

from market_protocol import to_canonical
from src.data_client.yfinance import data_source
from src.packs.finance.quote_session import pre_market_move
from src.data_client.yfinance.data_source import (
    YFinanceDataSource, _fetch_single_snapshot, _normalize_bar, _pre_market_snapshot, _quoted,
)


def _snapshot(
    sym: str, tz: str, closes: dict[str, float], meta: dict, volume: int = 1000, info: dict | Exception | None = None
) -> dict:
    """Snapshot of *sym* over a daily series of *closes* (date -> close)."""
    zone = ZoneInfo(tz)
    days = pd.DataFrame(
        [{"Open": c, "High": c, "Low": c, "Close": c, "Volume": volume} for c in closes.values()],
        index=[pd.Timestamp(d, tz=zone) for d in closes],
    )
    ticker = MagicMock()
    ticker.history.return_value = days
    ticker.history_metadata = {"exchangeTimezoneName": tz, **meta}
    if isinstance(info, Exception):
        type(ticker).info = property(lambda _: (_ for _ in ()).throw(info))
    else:
        ticker.info = info or {}
    with patch("src.data_client.yfinance.yahoo.yf.Ticker", return_value=ticker):
        snap = _fetch_single_snapshot(sym, to_canonical(sym))
    assert snap is not None
    return snap


def _at(stamp: str, tz: str) -> pd.Timestamp:
    return pd.Timestamp(stamp, tz=tz)


_NY = "America/New_York"
_NOW = _at("2026-12-11 08:01", _NY)
_CLOSE = int(_at("2026-12-10 16:00", _NY).timestamp())
_EARLY = int(_at("2026-12-11 07:46", _NY).timestamp())
_QUOTE = {
    "symbol": "NVDA", "regularMarketPrice": 125.57, "regularMarketTime": _CLOSE,
    "preMarketPrice": 125.71, "preMarketTime": _EARLY,
}
_CHART = {
    "symbol": "NVDA", "price": 125.57, "previous_close": 132.82, "as_of": _CLOSE * 1000,
    "regular_only": True, "volume": 7000,
}


def test_pre_market_trade_is_measured_from_the_regular_close():
    snap = _pre_market_snapshot(_CHART, _QUOTE, _NOW)
    assert snap["price"] == snap["regular_close"] == 125.57
    assert snap["previous_close"] == 132.82
    assert snap["change"] == snap["regular_trading_change"] == -7.25
    assert snap["market_status"] == "early_trading"
    assert snap["regular_only"] is False
    assert snap["last_trade_price"] == 125.71
    assert snap["as_of"] == snap["last_trade_at"] == _EARLY * 1000
    assert snap["early_trading_change"] == pytest.approx(0.14)
    assert snap["early_trading_change_percent"] == pytest.approx(0.14 / 125.57 * 100)
    assert snap["volume"] == 7000


def test_a_stale_chart_cannot_supply_the_close_or_daily_bar():
    chart = dict(_CHART, price=132.82, previous_close=128, as_of=(_CLOSE - 86400) * 1000, high=140)
    quote = dict(_QUOTE, regularMarketPreviousClose=132.82, regularMarketVolume=1500)
    snap = _pre_market_snapshot(chart, quote, _NOW)
    assert (snap["price"], snap["previous_close"], snap["change"]) == (125.57, 132.82, -7.25)
    assert snap["early_trading_change"] == pytest.approx(0.14)
    assert snap["volume"] == 1500 and snap["high"] is None


def test_flat_opening_print_does_not_manufacture_an_older_close():
    quote = dict(_QUOTE, preMarketPrice=125.57, preMarketTime=int(_at("2026-12-11 04:00", _NY).timestamp()))
    snap = _pre_market_snapshot(dict(_CHART, previous_close=None), quote, _NOW)
    assert snap["previous_close"] is snap["regular_trading_change"] is None
    assert snap["regular_close"] == 125.57
    assert snap["early_trading_change"] == snap["early_trading_change_percent"] == 0
    assert pre_market_move(dict(snap, source="yfinance"), _NOW).close == 125.57
    # A rolled feed may use the trade itself for regular_close.
    assert pre_market_move(dict(snap, source="langalpha-data"), _NOW) is None


@pytest.mark.parametrize("invalid", [
    {"regularMarketTime": _CLOSE - 86400}, {"regularMarketTime": None}, {"regularMarketPrice": None},
    {"preMarketTime": _EARLY - 86400}, {"preMarketTime": int(_at("2026-12-11 03:59", _NY).timestamp())},
    {"preMarketTime": _NOW.timestamp() + 60}, {"preMarketTime": None},
    {"preMarketPrice": float("nan")}, {"preMarketPrice": 0}, {"preMarketPrice": True},
])
def test_bad_or_stale_pair_keeps_the_regular_quote(invalid):
    assert _pre_market_snapshot(_CHART, {**_QUOTE, **invalid}, _NOW) == _CHART


def test_an_opening_bell_during_the_fetch_discards_the_early_trade():
    assert _pre_market_snapshot(_CHART, _QUOTE, _at("2026-12-11 09:30", _NY)) == _CHART


@pytest.fixture
def chart(monkeypatch):
    def fetch(symbol, ref):
        return dict(_CHART, symbol=symbol)

    monkeypatch.setattr(data_source, "_fetch_single_snapshot", fetch)

    class Pinned(datetime):
        @classmethod
        def now(cls, tz=None):
            return _NOW.astimezone(tz)

    monkeypatch.setattr(data_source, "datetime", Pinned)


@pytest.mark.asyncio
async def test_one_quote_request_matches_stocks_by_symbol_and_skips_indices_and_foreign_listings(chart):
    rows = [dict(_QUOTE, symbol="COMP", preMarketPrice=126), _QUOTE]
    with patch("yfinance.data.YfData.get_raw_json", return_value={"quoteResponse": {"result": rows}}) as read:
        source = YFinanceDataSource()
        snaps = await source.get_snapshots(["NVDA", "MSFT", "COMP", "VOD.L", "NVDA"])
        index, = await source.get_snapshots(["COMP"], asset_type="indices")
    read.assert_called_once()
    assert read.call_args.kwargs["params"]["symbols"] == "NVDA,MSFT,COMP"
    assert [s.get("last_trade_price") for s in snaps] == [125.71, None, 126, None, 125.71]
    assert index["regular_only"] is True


@pytest.mark.asyncio
async def test_failed_quote_batch_still_returns_the_chart(chart):
    with patch("yfinance.data.YfData.get_raw_json", side_effect=RuntimeError("unavailable")):
        assert await YFinanceDataSource().get_snapshots(["NVDA"]) == [_CHART]


@pytest.mark.asyncio
@pytest.mark.parametrize("stamp", ["2026-12-11 09:30", "2026-12-25 07:46"])
async def test_outside_pre_market_never_requests_quotes(chart, monkeypatch, stamp):
    monkeypatch.setattr(data_source.datetime, "now", lambda tz: _at(stamp, _NY))
    with patch("yfinance.data.YfData.get_raw_json") as read:
        assert await YFinanceDataSource().get_snapshots(["NVDA"]) == [_CHART]
    read.assert_not_called()


def test_previous_close_is_the_prior_sessions_bar_not_a_stale_chart_close():
    """399001.SZ: the chart's previous close was two sessions back."""
    snap = _snapshot(
        "399001.SZ", "Asia/Shanghai",
        {"2026-11-02": 11010.68, "2026-11-03": 10876.99, "2026-11-04": 11335.69},
        {
            "regularMarketPrice": 11335.69, "chartPreviousClose": 11010.7, "instrumentType": "INDEX",
            "regularMarketTime": _at("2026-11-04 15:00", "Asia/Shanghai"),
        },
    )
    assert snap["previous_close"] == 10876.99
    assert snap["volume"] == 0
    assert snap["change_percent"] == pytest.approx(4.2171, abs=1e-4)


def test_a_missing_prior_bar_falls_back_to_the_chart_close():
    """000300.SS: Yahoo's daily series held only today's bar."""
    snap = _snapshot(
        "000300.SS", "Asia/Shanghai", {"2026-11-04": 4101.335},
        {
            "regularMarketPrice": 4101.335, "chartPreviousClose": 4008.8748, "instrumentType": "INDEX",
            "regularMarketTime": _at("2026-11-04 15:00", "Asia/Shanghai"),
        },
    )
    assert snap["previous_close"] == 4008.8748


def test_a_futures_evening_measures_from_todays_settlement():
    """After the 17:00 CT reopen the session is tomorrow's, so the base is
    today's settlement, not yesterday's."""
    snap = _snapshot(
        "CL=F", "America/New_York", {"2026-11-02": 96.46, "2026-11-03": 96.09, "2026-11-04": 96.5},
        {"regularMarketPrice": 96.5, "chartPreviousClose": 104.12, "regularMarketTime": _at("2026-11-03 18:30", "America/New_York")},
    )
    assert snap["previous_close"] == 96.09


_ES_EVENING = {
    "regularMarketPrice": 7579.75, "chartPreviousClose": 7720.5,
    "regularMarketTime": _at("2026-11-09 23:45", "America/New_York"),
}
_ES_SERIES = {"2026-11-05": 7383.0, "2026-11-06": 7402.0, "2026-11-09": 7579.75}


def test_a_futures_evening_reads_the_settlement_when_yahoo_has_not_rolled_the_day():
    """Yahoo folds the evening print into the last daily bar, whose Close is then
    the live price: the settlement comes from the quote's own field."""
    snap = _snapshot("ES=F", "America/New_York", _ES_SERIES, _ES_EVENING, info={"regularMarketPreviousClose": 7574.25})
    assert (snap["price"], snap["previous_close"], snap["change"]) == (7579.75, 7574.25, 5.5)


def test_a_futures_evening_without_the_settlement_has_no_change_rather_than_a_wrong_one():
    snap = _snapshot("ES=F", "America/New_York", _ES_SERIES, _ES_EVENING, info=RuntimeError("crumb"))
    assert (snap["price"], snap["previous_close"], snap["change"]) == (7579.75, None, None)


def test_a_settled_prior_bar_is_kept_off_the_futures_venue():
    """A stock whose session bar Yahoo has not created yet keeps the prior bar's close."""
    snap = _snapshot(
        "AAPL", "America/New_York", {"2026-11-03": 101.0},
        {"regularMarketPrice": 103.0, "chartPreviousClose": 99.0, "regularMarketTime": _at("2026-11-04 10:00", "America/New_York")},
        info=RuntimeError("crumb"),
    )
    assert (snap["previous_close"], snap["change"]) == (101.0, 2.0)


def test_an_empty_daily_series_still_quotes_from_the_chart_close():
    snap = _snapshot(
        "AAPL", "America/New_York", {},
        {"regularMarketPrice": 50.0, "chartPreviousClose": 49.0, "regularMarketTime": _at("2026-11-04 10:00", "America/New_York")},
    )
    assert (snap["price"], snap["previous_close"]) == (50.0, 49.0)


def test_a_venue_without_a_calendar_reads_its_own_dates():
    """^JKSE has no calendar here; the New York one would put its 15:30 WIB
    close on the previous New York session."""
    snap = _snapshot(
        "^JKSE", "Asia/Jakarta", {"2026-10-30": 5700.0, "2026-11-02": 5859.08, "2026-11-03": 5648.79, "2026-11-04": 5683.8},
        {"regularMarketPrice": 5683.8, "chartPreviousClose": 5859.08, "regularMarketTime": _at("2026-11-04 15:30", "Asia/Jakarta")},
    )
    assert (snap["previous_close"], snap["open"]) == (5648.79, 5683.8)


def test_a_market_that_never_closes_takes_the_chart_day_boundary():
    """A sub-cent coin's daily bars are flat and rounded; its quote keeps every digit."""
    snap = _snapshot(
        "SHIB-USD", "UTC", {"2026-11-03": 5e-06, "2026-11-04": 4.65e-06},
        {"regularMarketPrice": 4.65e-06, "chartPreviousClose": 4.631e-06, "regularMarketTime": _at("2026-11-04 07:00", "UTC")},
    )
    assert (snap["price"], snap["previous_close"]) == (4.65e-06, 4.631e-06)
    assert snap["change_percent"] == pytest.approx(0.41028, abs=1e-5)


@pytest.mark.parametrize(("sym", "volume"), [("000300.SS", 0), ("399001.SZ", 0), ("510300.SS", 3047391701)])
def test_an_a_share_index_carries_no_volume(sym, volume):
    snap = _snapshot(
        sym, "Asia/Shanghai", {"2026-11-03": 4.092, "2026-11-04": 4.175},
        {"regularMarketPrice": 4.175, "regularMarketTime": _at("2026-11-04 15:00", "Asia/Shanghai")},
        volume=3047391701,
    )
    assert snap["volume"] == volume


def test_quoted_restores_the_float32_quote_and_passes_exact_values():
    assert _quoted(float(np.float32(4.62e-06))) == 4.62e-06
    assert _quoted(float(np.float32(4059.5269))) == 4059.5269
    assert _quoted(0.1) == 0.1


def test_a_sub_cent_bar_keeps_its_digits():
    widened = float(np.float32(4.631e-06))
    row = {"Open": widened, "High": widened, "Low": widened, "Close": widened, "Volume": 7}
    bar = _normalize_bar(datetime(2026, 11, 4, tzinfo=ZoneInfo("UTC")), row)
    assert bar["close"] == 4.631e-06
