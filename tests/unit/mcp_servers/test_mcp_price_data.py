"""Tests for price_data_mcp_server: envelope conformance, ordering, errors.

Exercises the standard agent-facing envelope (AGENT_CONTRACT.md): canonical
`symbol`/`interval`, `currency`/`timezone`, ascending `data`, machine-code
errors, and GBX→major-unit price conversion. Upstream fetches are mocked.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch
from zoneinfo import ZoneInfo

import pytest

from src.data_client.base import FetchResult

from .conftest import assert_error, assert_ok_envelope, frozen_clock

_MOD = "plugins.langalpha_market_data.price_data_mcp_server"

# ---------------------------------------------------------------------------
# Canned data
# ---------------------------------------------------------------------------

# Raw FMP rows (exchange-local date strings; the server sorts + formats).
_RAW_ROWS = [
    {"date": "2025-01-02", "open": 100, "high": 105, "low": 99, "close": 103, "volume": 1000},
    {"date": "2025-01-03", "open": 103, "high": 108, "low": 102, "close": 107, "volume": 1200},
]

# LangAlpha Data returns already-normalized display rows, DESCENDING (newest first).
_LANGALPHA_DATA_ROWS_DESC = [
    {"date": "2025-01-03", "open": 103, "high": 108, "low": 102, "close": 107, "volume": 1200},
    {"date": "2025-01-02", "open": 100, "high": 105, "low": 99, "close": 103, "volume": 1000},
]

_SHORT_INTEREST_ROW = {
    "ticker": "AAPL", "settlement_date": "2025-03-14", "short_interest": 133_000_000,
    "avg_daily_volume": 59_000_000, "days_to_cover": 2.25,
}
_SHORT_VOLUME_ROW = {
    "ticker": "AAPL", "date": "2025-03-25", "short_volume": 181_219,
    "total_volume": 574_084, "short_volume_ratio": 31.57,
}


def _fmp_client(**overrides) -> AsyncMock:
    client = AsyncMock()
    client.get_stock_price = AsyncMock(return_value=overrides.get("stock_price", _RAW_ROWS))
    client.get_intraday_chart = AsyncMock(return_value=overrides.get("intraday", _RAW_ROWS))
    client.get_commodity_price = AsyncMock(return_value=overrides.get("commodity", _RAW_ROWS))
    client.get_crypto_price = AsyncMock(return_value=overrides.get("crypto", _RAW_ROWS))
    client.get_forex_price = AsyncMock(return_value=overrides.get("forex", _RAW_ROWS))
    client.get_commodity_intraday_chart = AsyncMock(return_value=overrides.get("commodity_intra", _RAW_ROWS))
    client.get_crypto_intraday_chart = AsyncMock(return_value=overrides.get("crypto_intra", _RAW_ROWS))
    client.get_forex_intraday_chart = AsyncMock(return_value=overrides.get("forex_intra", _RAW_ROWS))
    return client


def _force_fmp_path(mod):
    """Make the LangAlpha Data (US) client report 'no data' so the FMP path runs."""
    return patch.object(mod._langalpha_data, "fetch_stock_data", new=AsyncMock(return_value=None))


# ---------------------------------------------------------------------------
# get_stock_data
# ---------------------------------------------------------------------------

class TestGetStockData:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("rows", [_RAW_ROWS, []])
    async def test_stock_cooldown_keeps_fmp_fallback(self, rows):
        import httpx
        from plugins.langalpha_market_data import price_data_mcp_server as mod

        client = _fmp_client(stock_price=rows)
        response = httpx.Response(
            429, request=httpx.Request("GET", "https://example.org"), headers={"Retry-After": "60"},
        )
        with (
            patch.object(mod._langalpha_data, "ensure", AsyncMock(return_value=True)),
            patch.object(mod._langalpha_data, "request", AsyncMock(return_value=response)),
            patch(f"{_MOD}.get_fmp_client", return_value=client),
        ):
            result = await mod.get_stock_data("AAPL", start_date="2025-01-02", end_date="2025-01-03")

        client.get_stock_price.assert_awaited_once()
        if rows:
            assert (result["source"], result["count"]) == ("fmp", len(rows))
            assert "retry_after_seconds" not in result
        else:
            assert (result["error"], result["retry_after_seconds"]) == ("rate_limited", 60)

    @pytest.mark.asyncio
    async def test_daily_fmp_envelope(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("AAPL", interval="1day")

        assert_ok_envelope(
            result, symbol="AAPL", interval="1day", currency="USD",
            timezone="America/New_York", count=2, source="fmp",
        )
        assert "rows" not in result
        # Ascending, oldest-first.
        assert result["data"][0]["date"] == "2025-01-02"
        assert result["data"][1]["date"] == "2025-01-03"
        client.get_stock_price.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_an_unknown_venue_gets_no_currency_and_a_us_class_share_keeps_usd(self):
        # A venue the protocol does not know resolves to the US default home,
        # whose USD is not the listing's currency.
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            unknown = await mod.get_stock_data("ZZZZ4.SA", interval="1day")
            class_share = await mod.get_stock_data("BRK.B", interval="1day")

        assert_ok_envelope(unknown, symbol="ZZZZ4.SA", count=2)
        assert "currency" not in unknown
        assert class_share["currency"] == "USD"

    @pytest.mark.asyncio
    async def test_langalpha_data_source_flipped_to_ascending(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch.object(mod._langalpha_data, "fetch_stock_data",
                          new=AsyncMock(return_value=FetchResult(list(_LANGALPHA_DATA_ROWS_DESC)))), \
             patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data(
                "AAPL", interval="1day", start_date="2025-01-01", end_date="2025-01-05",
            )

        assert_ok_envelope(result, source="langalpha-data")
        assert result["data"][0]["date"] == "2025-01-02"
        assert result["data"][-1]["date"] == "2025-01-03"
        client.get_stock_price.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_bars_from_the_tier_asks_fmp(self):
        """Massive answers a range older than its history with no bars."""
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch.object(mod._langalpha_data, "fetch_stock_data", new=AsyncMock(return_value=FetchResult([]))), \
             patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data(
                "AAPL", interval="1day", start_date="1995-01-03", end_date="1995-01-31",
            )

        assert_ok_envelope(result, source="fmp", count=2)
        client.get_stock_price.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_an_empty_tier_answer_stands_when_fmp_fails(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        client.get_stock_price = AsyncMock(side_effect=RuntimeError("429"))
        with patch.object(mod._langalpha_data, "fetch_stock_data", new=AsyncMock(return_value=FetchResult([]))), \
             patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data(
                "AAPL", interval="1day", start_date="2026-10-17", end_date="2026-10-18",
            )

        assert_ok_envelope(result, source="langalpha-data", count=0)

    @pytest.mark.asyncio
    async def test_an_index_spelling_asks_each_vendor_for_its_index_and_a_bare_ticker_for_the_listing(self):
        """The legacy spelling of an index is bare (GSPC), which both vendors
        read as a stock ticker, so the index went unanswered as one. An index
        the protocol does not know is not taken for a US one."""
        import httpx

        import plugins.langalpha_market_data.price_data_mcp_server as mod
        from src.data_client.langalpha_data.mcp_client import LangAlphaDataMCPClient

        paths: list[str] = []

        def tier(request: httpx.Request) -> httpx.Response:
            paths.append(request.url.path)
            return httpx.Response(503)  # no tier answer, so FMP is asked too

        langalpha_data = LangAlphaDataMCPClient()
        langalpha_data._http = httpx.AsyncClient(
            base_url="http://langalpha-data.test", transport=httpx.MockTransport(tier)
        )
        client = _fmp_client()
        try:
            with patch.object(mod, "_langalpha_data", langalpha_data), \
                 patch(f"{_MOD}.get_fmp_client", return_value=client):
                index = await mod.get_stock_data("^GSPC", "1day", "2026-09-01", "2026-09-30")
                listing = await mod.get_stock_data("COMP", "1day", "2026-09-01", "2026-09-30")
                await mod.get_stock_data("^KS11", "1day", "2026-09-01", "2026-09-30")
        finally:
            await langalpha_data.close()

        assert paths == [
            "/api/v1/data/aggregates/index/I:SPX",
            "/api/v1/data/aggregates/stock/COMP",
        ]
        assert [c.args[0] for c in client.get_stock_price.await_args_list] == [
            "^GSPC", "COMP", "^KS11",
        ]
        assert (index["symbol"], listing["symbol"]) == ("^GSPC", "COMP")
        assert index["units"]["close"] == "index"
        assert listing["units"]["close"] == "currency"

    @pytest.mark.asyncio
    async def test_intraday_fmp(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data(
                "AAPL", interval="5min", start_date="2025-01-01", end_date="2025-01-07",
            )

        assert_ok_envelope(result, interval="5min")
        client.get_intraday_chart.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_interval_alias_normalized(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("AAPL", interval="daily")

        assert_ok_envelope(result, interval="1day")

    @pytest.mark.asyncio
    async def test_gbx_converted_to_pounds(self):
        """VOD.L quotes arrive in pence (GBX) → returned in pounds with GBP."""
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        raw = [{"date": "2025-01-02", "open": 10000, "high": 10500,
                "low": 9900, "close": 10300, "volume": 5000}]
        client = _fmp_client(stock_price=raw)
        with patch.object(mod._langalpha_data, "fetch_stock_data", new=AsyncMock(return_value=None)), \
             patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("VOD.L", interval="1day")

        assert_ok_envelope(
            result, symbol="VOD.L", currency="GBP", timezone="Europe/London",
        )
        row = result["data"][0]
        assert row["open"] == 100.0   # 10000 pence → 100 pounds
        assert row["close"] == 103.0
        assert row["volume"] == 5000  # share count, unscaled
        # FMP is queried with the canonical legacy spelling (positional or kwarg).
        call = client.get_stock_price.await_args
        passed_symbol = call.kwargs.get("symbol", call.args[0] if call.args else None)
        assert passed_symbol == "VOD.L"

    @pytest.mark.asyncio
    async def test_unsupported_interval(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        result = await mod.get_stock_data("AAPL", interval="2min")
        assert_error(result, "unsupported_interval")
        assert "1day" in result["supported"]
        assert result["interval"] == "2min"

    @pytest.mark.asyncio
    async def test_one_second_falls_through_to_unsupported(self):
        """The dead 1s branch is gone; 1s is now a plain unsupported interval."""
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        result = await mod.get_stock_data(
            "AAPL", interval="1s", start_date="2025-01-01", end_date="2025-01-02",
        )
        assert_error(result, "unsupported_interval")

    @pytest.mark.asyncio
    async def test_weekly_unsupported_for_stock(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        result = await mod.get_stock_data("AAPL", interval="1week")
        assert_error(result, "unsupported_interval")

    @pytest.mark.asyncio
    async def test_intraday_missing_dates(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        result = await mod.get_stock_data("AAPL", interval="5min")
        assert_error(result, "invalid_argument")

    @pytest.mark.asyncio
    async def test_fmp_init_error(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        with _force_fmp_path(mod), \
             patch(f"{_MOD}.get_fmp_client", side_effect=RuntimeError("no key")):
            result = await mod.get_stock_data("AAPL")

        assert_error(result, "client_unavailable")

    @pytest.mark.asyncio
    async def test_api_error(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        client.get_stock_price = AsyncMock(side_effect=Exception("timeout"))
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("AAPL")

        assert_error(result, "upstream_error")

    @pytest.mark.asyncio
    async def test_langalpha_data_404_maps_to_not_found(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        err = {"error": "LangAlpha Data error (404): symbol not found"}
        with patch.object(mod._langalpha_data, "fetch_stock_data", new=AsyncMock(return_value=err)):
            result = await mod.get_stock_data(
                "AAPL", interval="1day", start_date="2025-01-01", end_date="2025-01-02",
            )

        assert_error(result, "not_found")

    @pytest.mark.asyncio
    async def test_refused_credential_falls_back_to_fmp(self):
        """Routed on the status, so a detail that reads like another failure
        does not decide it."""
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        err = {"error": "LangAlpha Data error (401): verifier not configured (500)", "status": 401}
        client = _fmp_client()
        with patch.object(mod._langalpha_data, "fetch_stock_data", new=AsyncMock(return_value=err)), \
             patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data(
                "AAPL", interval="1day", start_date="2025-01-01", end_date="2025-01-05",
            )

        assert_ok_envelope(result, source="fmp", count=2)

    @pytest.mark.parametrize("fmp_rows", [None, [], {"Error Message": "Limit Reach"}])
    @pytest.mark.asyncio
    async def test_refused_credential_is_the_error_when_fmp_cannot_answer(self, fmp_rows):
        """Otherwise the agent reads a missing FMP key, or no trading, as the cause."""
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        err = {"error": "LangAlpha Data error (403): not entitled", "status": 403}
        fmp_patch = (
            patch(f"{_MOD}.get_fmp_client", side_effect=RuntimeError("no key"))
            if fmp_rows is None
            else patch(f"{_MOD}.get_fmp_client", return_value=_fmp_client(stock_price=fmp_rows))
        )
        with patch.object(mod._langalpha_data, "fetch_stock_data", new=AsyncMock(return_value=err)), \
             fmp_patch:
            result = await mod.get_stock_data(
                "AAPL", interval="1day", start_date="2025-01-01", end_date="2025-01-05",
            )

        assert_error(result, "auth_failed")

    @pytest.mark.asyncio
    async def test_empty_rows(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client(stock_price=[])
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("AAPL")

        assert_ok_envelope(result, count=0)

    @pytest.mark.asyncio
    async def test_ohlcv_normalization(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        raw = [{"date": "2025-01-01", "open": "10", "high": None, "low": 9, "close": 10, "volume": 100}]
        client = _fmp_client(stock_price=raw)
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("AAPL")

        row = result["data"][0]
        assert row["open"] == 10.0   # string → float
        assert row["high"] is None   # None preserved
        assert row["date"] == "2025-01-01"


# ---------------------------------------------------------------------------
# get_asset_data
# ---------------------------------------------------------------------------

class TestGetAssetData:
    @pytest.mark.asyncio
    async def test_commodity_daily(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        # A commodity's day settles at 17:00 New York, 17:15 on a delayed series.
        with patch(f"{_MOD}.get_fmp_client", return_value=client), \
                frozen_clock(datetime(2025, 1, 3, 16, 30, tzinfo=_NY)):
            result = await mod.get_asset_data("GCUSD", asset_class="commodity")
        with patch(f"{_MOD}.get_fmp_client", return_value=client), \
                frozen_clock(datetime(2025, 1, 3, 17, 16, tzinfo=_NY)):
            settled = await mod.get_asset_data("GCUSD", asset_class="commodity")

        assert_ok_envelope(result, source="fmp", currency="USD", count=2)
        assert result["asset_type"] == "commodity"
        assert result["price_treatment"] == "raw"
        assert result["in_progress"] == "2025-01-03"
        assert "in_progress" not in settled
        assert result["data"][0]["date"] == "2025-01-02"  # ascending
        assert client.get_commodity_price.await_count == 2

    @pytest.mark.asyncio
    async def test_a_commodity_day_settles_on_its_own_hours(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        # Coffee ends at 13:30, three and a half hours before gold does.
        with patch(f"{_MOD}.get_fmp_client", return_value=_fmp_client()), \
                frozen_clock(datetime(2025, 1, 3, 15, 0, tzinfo=_NY)):
            coffee = await mod.get_asset_data("KCUSX", asset_class="commodity")
            gold = await mod.get_asset_data("GCUSD", asset_class="commodity")

        assert_ok_envelope(coffee, source="fmp", count=2)
        assert "in_progress" not in coffee
        assert gold["in_progress"] == "2025-01-03"

    @pytest.mark.asyncio
    async def test_crypto_intraday_canonical_symbol(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data(
                "BTCUSD", asset_class="crypto", interval="5min",
                start_date="2025-01-01", end_date="2025-01-07",
            )

        assert_ok_envelope(
            result, symbol="BTC-USD", interval="5min", currency="USD", timezone="UTC",
        )
        client.get_crypto_intraday_chart.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_forex_daily(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data("EURUSD", asset_class="forex")

        assert_ok_envelope(result, symbol="EUR-USD")
        client.get_forex_price.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("symbol", "asset_type", "method", "fmp_symbol"),
        [
            ("BTC-USD", "crypto", "get_crypto_price", "BTCUSD"),
            ("EURUSD=X", "forex", "get_forex_price", "EURUSD"),
            ("EUR-USD", "forex", "get_forex_price", "EURUSD"),
        ],
    )
    async def test_the_spelling_it_answers_with_reaches_fmp_as_fmps(
        self, symbol, asset_type, method, fmp_symbol,
    ):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            await mod.get_asset_data(symbol, asset_class=asset_type)

        assert getattr(client, method).await_args.args[0] == fmp_symbol

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("symbol", "asset"), [("BTC-USD", "crypto"), ("EURUSD=X", "forex")])
    async def test_explicit_pair_uses_the_same_bars_and_volume_units(self, symbol, asset):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            direct = await mod.get_stock_data(symbol)
            explicit = await mod.get_asset_data(symbol, asset_class=asset)
        assert direct["data"] == explicit["data"] and direct["count"] > 0
        assert direct["asset_class"] == asset
        assert direct["units"]["volume"] == explicit["units"]["volume"] == "provider"
        client.get_stock_price.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_stock_routes_through_stock_path(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data("AAPL", asset_class="stock", interval="1day")

        assert_ok_envelope(result, source="fmp")
        assert result["asset_type"] == "stock"
        assert result["data"][0]["date"] == "2025-01-02"

    @pytest.mark.asyncio
    async def test_invalid_asset_type(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        result = await mod.get_asset_data("X", asset_class="bond")
        assert_error(result, "invalid_argument")
        assert "supported" in result

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("symbol", "asset_class", "method", "fetched"),
        [
            # Each bare ticker is a listed company or fund, which FMP sent back.
            ("WTI", "commodity", "get_commodity_price", "CLUSD"),
            ("CL", "commodity", "get_commodity_price", "CLUSD"),
            ("CL=F", "commodity", "get_commodity_price", "CLUSD"),
            ("Brent", "commodity", "get_commodity_price", "BZUSD"),
            ("BZ", "commodity", "get_commodity_price", "BZUSD"),
            ("natural gas", "commodity", "get_commodity_price", "NGUSD"),
            ("gold", "commodity", "get_commodity_price", "GCUSD"),
            ("SI", "commodity", "get_commodity_price", "SIUSD"),
            ("copper futures", "commodity", "get_commodity_price", "HGUSD"),
            ("ZCUSX", "commodity", "get_commodity_price", "ZCUSX"),
            ("BTC", "crypto", "get_crypto_price", "BTCUSD"),
            ("PAXGUSD", "crypto", "get_crypto_price", "PAXGUSD"),
            ("MNTUSD", "crypto", "get_crypto_price", "MNTUSD"),
            ("GUSD", "crypto", "get_crypto_price", "GUSD"),
            ("EURHRK", "forex", "get_forex_price", "EURHRK"),
            ("JPY=X", "forex", "get_forex_price", "USDJPY"),
        ],
    )
    async def test_a_symbol_is_read_in_the_class_asked_for(self, symbol, asset_class, method, fetched):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data(symbol, asset_class=asset_class)

        assert result["asset_class"] == asset_class
        assert getattr(client, method).await_args.args[0] == fetched

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("symbol", "asset_class", "use"),
        [
            ("AAPL", "commodity", "CLUSD"),
            ("oil", "commodity", "BZUSD"),
            ("^GSPC", "commodity", "CLUSD"),
            ("XAUUSD", "commodity", 'asset_class="forex"'),
            ("AAPL", "crypto", "BTCUSD"),
            ("CUSD", "crypto", "BTCUSD"),
            ("VOD.L", "crypto", "BTCUSD"),
            ("CLUSD", "crypto", 'asset_class="commodity"'),
            ("EURUSD", "crypto", 'asset_class="forex"'),
            ("AMD", "forex", "EURUSD"),
            ("^GSPC", "forex", "EURUSD"),
            ("GCUSD", "forex", 'asset_class="commodity"'),
            ("BTCUSD", "forex", 'asset_class="crypto"'),
            ("MNTUSD", "forex", 'asset_class="crypto"'),
            ("GCUSD", "stock", 'asset_class="commodity"'),
            ("PAXGUSD", "stock", 'asset_class="crypto"'),
            ("EURUSD", "stock", 'asset_class="forex"'),
            # FMP is sent the bare code or pair these name, or the coin spelled as it is.
            ("GCUSD.US", "stock", 'asset_class="commodity"'),
            ("WTI.GLBX", "stock", 'asset_class="commodity"'),
            ("EURUSD.XNAS", "stock", 'asset_class="forex"'),
            ("BTCUSD.XNYS", "stock", 'asset_class="crypto"'),
            ("BTC.CRYPTO", "stock", "BTCUSD"),
            ("YF-DAIUSD", "stock", "BTCUSD"),
            (" ", "stock", "not a stock"),
            ("GCUSD=X", "crypto", 'asset_class="commodity"'),
            ("GC-USD.CRYPTO", "crypto", 'asset_class="commodity"'),
            ("MNT-USD.FX", "forex", 'asset_class="crypto"'),
        ],
    )
    async def test_a_symbol_of_another_class_is_refused_with_what_to_use(self, symbol, asset_class, use):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data(symbol, asset_class=asset_class)

        assert_error(result, "invalid_argument")
        assert use in result["detail"]
        assert client.mock_calls == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("symbol", "close"), [("ZCUSX", 4.4575), ("GCUSD", 445.75)])
    async def test_a_commodity_quoted_in_cents_is_answered_in_dollars(self, symbol, close):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        client.get_commodity_price.return_value = [
            {"date": "2025-01-02", "open": 445.75, "high": 445.75, "low": 445.75, "close": 445.75, "volume": 7}
        ]
        client.get_stock_price.return_value = client.get_commodity_price.return_value
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data(symbol, asset_class="commodity")
            as_stock = await mod.get_stock_data(symbol)

        for answer in (result, as_stock):
            assert answer["currency"] == "USD"
            assert (answer["data"][0]["close"], answer["data"][0]["volume"]) == (close, 7)

    @pytest.mark.asyncio
    async def test_a_fund_whose_ticker_ends_in_usx_is_not_in_cents(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        client.get_stock_price.return_value = [{"date": "2025-01-02", "close": 49.24}]
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("DFUSX")

        assert result["data"][0]["close"] == 49.24

    @pytest.mark.asyncio
    async def test_a_coin_named_like_a_currency_is_crypto_when_asked_for_as_a_stock(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("MNTUSD")

        assert result["asset_class"] == "crypto"

    @pytest.mark.asyncio
    async def test_a_guessed_commodity_code_is_not_sent_on_as_a_coin(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        result = await mod.get_asset_data("ZWUSD", asset_class="commodity")

        assert "crypto" not in result["detail"]
        assert "KEUSX" in result["supported"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("symbol", ["CL", "WTI", "GOLD-EUR.PA"])
    async def test_a_stock_keeps_a_ticker_that_also_names_a_commodity(self, symbol):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data(symbol, asset_class="stock")

        assert result["asset_class"] == "stock"
        assert client.get_stock_price.await_args.args[0] == symbol

    @pytest.mark.asyncio
    async def test_unsupported_intraday_for_commodity(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data("GCUSD", asset_class="commodity", interval="30min")

        assert_error(result, "unsupported_interval")

    @pytest.mark.asyncio
    async def test_intraday_missing_dates(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        result = await mod.get_asset_data("BTCUSD", asset_class="crypto", interval="5min")
        assert_error(result, "invalid_argument")


# ---------------------------------------------------------------------------
# Date bounds on the FMP path (mcp_servers/_dates.py)
# ---------------------------------------------------------------------------

_INTRADAY_DAY = [
    {"date": f"2026-10-16 {hhmm}:00", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1}
    for hhmm in ("09:30", "09:55", "10:00", "10:30", "11:00", "11:05", "15:55")
]


class TestDateBounds:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "start, end, detail",
        [
            ("not-a-date", None, "start_date must be YYYY-MM-DD, not 'not-a-date'"),
            ("2026-09-30", "2026-09-01", "start_date is after end_date"),
        ],
    )
    async def test_daily_refused_before_fmp(self, start, end, detail):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("AAPL", start_date=start, end_date=end)

        assert_error(result, "invalid_argument", symbol="AAPL")
        assert result["detail"] == detail
        assert result["interval"] == "1day"
        client.get_stock_price.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("interval", ["1day", "5min"])
    async def test_refusals_quote_the_callers_parameter(self, interval):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            stock = await mod.get_stock_data(
                "AAPL", interval=interval, start_date="2026-10-01", end_date="11/03/2026"
            )
            asset = await mod.get_asset_data(
                "AAPL", asset_class="stock", interval=interval,
                start_date="2026-10-01", end_date="11/03/2026",
            )

        assert_error(stock, "invalid_argument")
        assert_error(asset, "invalid_argument")
        assert stock["detail"].startswith("end_date must be YYYY-MM-DD")
        assert asset["detail"].startswith("end_date must be YYYY-MM-DD")

    @pytest.mark.asyncio
    async def test_undated_daily_read_asks_the_us_tier_for_fmps_window(self):
        # An undated read reaches the source a dated one does, over the span
        # FMP's own undated answer covers.
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        utc_today = datetime.now(timezone.utc).date()
        today = datetime.now(timezone(timedelta(hours=14))).date()
        fetch = AsyncMock(return_value=FetchResult(
            [{"date": "2026-10-16", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1}]
        ))
        with patch.object(mod._langalpha_data, "fetch_stock_data", new=fetch):
            result = await mod.get_stock_data("AAPL")

        assert_ok_envelope(result, source="langalpha-data", count=1)
        fetch.assert_awaited_once_with(
            "AAPL", "1day", (utc_today - timedelta(days=500)).isoformat(), today.isoformat()
        )

    @pytest.mark.asyncio
    async def test_intraday_time_of_day_honoured(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client(intraday=_INTRADAY_DAY)
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data(
                "AAPL", interval="5min",
                start_date="2026-10-16 10:00", end_date="2026-10-16 11:00",
            )

        assert_ok_envelope(result, source="fmp", count=3)
        assert [r["date"] for r in result["data"]] == [
            "2026-10-16T10:00:00", "2026-10-16T10:30:00", "2026-10-16T11:00:00",
        ]
        # FMP drops a bound with a time in it, so it is asked for the day.
        client.get_intraday_chart.assert_awaited_once_with(
            "AAPL", "5min", from_date="2026-10-16", to_date="2026-10-16",
        )

    @pytest.mark.asyncio
    async def test_intraday_reversed_refused(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data(
                "AAPL", interval="5min",
                start_date="2026-10-16 11:00", end_date="2026-10-16 10:00",
            )

        assert_error(result, "invalid_argument")
        assert result["detail"] == "start_date is after end_date"
        client.get_intraday_chart.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_daily_lone_end_runs_the_window_back_from_it(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data("AAPL", end_date="2020-01-31")

        assert_ok_envelope(result, source="fmp")
        client.get_stock_price.assert_awaited_once_with(
            "AAPL", from_date="2018-09-18", to_date="2020-01-31",
        )

    @pytest.mark.asyncio
    async def test_pair_intraday_read_and_labelled_in_utc(self):
        # FMP labels the pair in New York time: its 10:00 bar opens at 14:00 UTC,
        # the zone the envelope states.
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client(crypto_intra=_INTRADAY_DAY)
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data(
                "BTCUSD", asset_class="crypto", interval="5min",
                start_date="2026-10-16 14:00", end_date="2026-10-16 15:00",
            )

        assert_ok_envelope(result, count=3, timezone="UTC")
        assert [r["date"] for r in result["data"]] == [
            "2026-10-16T14:00:00", "2026-10-16T14:30:00", "2026-10-16T15:00:00",
        ]
        client.get_crypto_intraday_chart.assert_awaited_once_with(
            "BTCUSD", "5min", from_date="2026-10-16", to_date="2026-10-16",
        )

    @pytest.mark.asyncio
    async def test_commodity_intraday_time_of_day_honoured(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client(commodity_intra=_INTRADAY_DAY)
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data(
                "GCUSD", asset_class="commodity", interval="5min",
                start_date="2026-10-16 10:00", end_date="2026-10-16 11:00",
            )

        assert_ok_envelope(result, count=3, timezone="America/New_York")
        assert [r["date"] for r in result["data"]] == [
            "2026-10-16T10:00:00", "2026-10-16T10:30:00", "2026-10-16T11:00:00",
        ]
        client.get_commodity_intraday_chart.assert_awaited_once_with(
            "GCUSD", "5min", from_date="2026-10-16", to_date="2026-10-16",
        )

    @pytest.mark.asyncio
    async def test_commodity_reversed_refused(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_asset_data(
                "GCUSD", asset_class="commodity",
                start_date="2026-10-16", end_date="2026-10-01",
            )

        assert_error(result, "invalid_argument")
        assert result["detail"] == "start_date is after end_date"
        client.get_commodity_price.assert_not_awaited()


# ---------------------------------------------------------------------------
# get_short_data
# ---------------------------------------------------------------------------

class TestGetShortData:
    @pytest.mark.asyncio
    async def test_a_listing_outside_the_us_is_refused(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        fetch = AsyncMock()
        with patch.object(mod._langalpha_data, "ensure", new=AsyncMock(return_value=True)), \
             patch.object(mod._langalpha_data, "fetch_short_data", new=fetch):
            result = await mod.get_short_data("0700.HK")

        assert_error(result, "invalid_argument", symbol="0700.HK")
        fetch.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_langalpha_data_client(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        with patch.object(mod._langalpha_data, "ensure", new=AsyncMock(return_value=False)):
            result = await mod.get_short_data("AAPL")

        assert_error(result, "client_unavailable")

    @pytest.mark.asyncio
    async def test_both_sections(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        canned = {
            "symbol": "AAPL", "source": "langalpha-data",
            "short_interest": [_SHORT_INTEREST_ROW],
            "short_volume": [_SHORT_VOLUME_ROW],
        }
        with patch.object(mod._langalpha_data, "ensure", new=AsyncMock(return_value=True)), \
             patch.object(mod._langalpha_data, "fetch_short_data", new=AsyncMock(return_value=canned)):
            result = await mod.get_short_data("AAPL")

        assert_ok_envelope(
            result, symbol="AAPL", source="langalpha-data",
            timezone="America/New_York", count=2,
        )
        assert result["data_type"] == "both"
        assert "currency" not in result  # short data carries no price fields
        assert result["data"]["short_interest"][0]["short_interest"] == 133_000_000
        assert result["data"]["short_volume"][0]["short_volume_fraction"] == 0.3157

    @pytest.mark.asyncio
    async def test_short_data_reads_a_bare_alias_as_the_stock(self):
        # COMP is Compass Inc. here, never the Nasdaq Composite: short data is a stock's.
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        fetch = AsyncMock(return_value={"symbol": "COMP", "source": "langalpha-data", "short_interest": []})
        with patch.object(mod._langalpha_data, "ensure", new=AsyncMock(return_value=True)), \
             patch.object(mod._langalpha_data, "fetch_short_data", new=fetch):
            result = await mod.get_short_data("COMP", data_type="short_interest")

        assert fetch.await_args.args[0] == "COMP"
        assert result["symbol"] == "COMP"

    @pytest.mark.asyncio
    async def test_short_interest_only_forwarded(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        canned = {"symbol": "AAPL", "source": "langalpha-data", "short_interest": [_SHORT_INTEREST_ROW]}
        fetch = AsyncMock(return_value=canned)
        with patch.object(mod._langalpha_data, "ensure", new=AsyncMock(return_value=True)), \
             patch.object(mod._langalpha_data, "fetch_short_data", new=fetch):
            result = await mod.get_short_data("AAPL", data_type="short_interest")

        assert "short_interest" in result["data"]
        assert "short_volume" not in result["data"]
        assert fetch.await_args.kwargs["data_type"] == "short_interest"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("wait", [None, 60.2])
    async def test_partial_error_is_annotated_not_fatal(self, wait):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        canned = {
            "symbol": "AAPL", "source": "langalpha-data",
            "short_interest": [_SHORT_INTEREST_ROW],
            "short_volume_error": "boom",
        }
        if wait is not None:
            canned.update(rate_limited=True, retry_after=wait)
        with patch.object(mod._langalpha_data, "ensure", new=AsyncMock(return_value=True)), \
             patch.object(mod._langalpha_data, "fetch_short_data", new=AsyncMock(return_value=canned)):
            result = await mod.get_short_data("AAPL")

        assert_ok_envelope(result)  # still a success envelope
        assert "short_interest" in result["data"]
        assert result["errors"]["short_volume"] == "boom"
        assert result.get("retry_after_seconds") == (61 if wait is not None else None)

    @pytest.mark.asyncio
    async def test_all_sections_failed(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        canned = {
            "symbol": "AAPL", "source": "langalpha-data",
            "short_interest_error": "x", "short_volume_error": "y",
        }
        with patch.object(mod._langalpha_data, "ensure", new=AsyncMock(return_value=True)), \
             patch.object(mod._langalpha_data, "fetch_short_data", new=AsyncMock(return_value=canned)):
            result = await mod.get_short_data("AAPL")

        assert_error(result, "upstream_error")


# ---------------------------------------------------------------------------
# normalize_bars — the descending helper the server flips to ascending
# ---------------------------------------------------------------------------

class TestNormalization:
    def test_normalize_ohlcv_descending(self):
        from data_client.normalize import normalize_bars

        rows = [
            {"date": "2025-01-01", "open": 1, "high": 2, "low": 0.5, "close": 1.5, "volume": 100},
            {"date": "2025-01-03", "open": 2, "high": 3, "low": 1, "close": 2.5, "volume": 200},
        ]
        result = normalize_bars(rows, "AAPL")
        assert result[0]["date"] == "2025-01-03"
        assert result[1]["date"] == "2025-01-01"

    def test_a_zero_field_stays_zero(self):
        from data_client.normalize import normalize_bars

        long = {"date": "2025-01-02", "open": 0, "high": 1, "low": 0, "close": 1, "volume": 0}
        short = {"t": 1735833600000, "o": 0, "h": 1, "l": 0, "c": 1, "v": 0}
        for bar in normalize_bars([long, short], "^VIX"):
            assert (bar["open"], bar["low"], bar["volume"]) == (0.0, 0.0, 0.0)

    def test_as_float_handles_edge_cases(self):
        from data_client.normalize import _as_float

        assert _as_float(None) is None
        assert _as_float("10.5") == 10.5
        assert _as_float("not_a_number") is None
        assert _as_float(42) == 42.0


class TestTruncatedTier:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("truncated", [True, False])
    async def test_the_tier_s_page_cap_reaches_the_envelope(self, truncated):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        fetched = FetchResult(list(_LANGALPHA_DATA_ROWS_DESC), truncated)
        with patch.object(mod._langalpha_data, "fetch_stock_data", new=AsyncMock(return_value=fetched)):
            result = await mod.get_stock_data(
                "AAPL", interval="1day", start_date="2025-01-01", end_date="2025-01-05",
            )

        assert_ok_envelope(result, source="langalpha-data")
        assert result.get("truncated", False) is truncated


class TestTruncatedFmpTier:
    @pytest.mark.asyncio
    async def test_an_fmp_answer_a_cap_cut_says_so_after_the_window_filter(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod
        from src.data_client.fmp.fmp_client import Walk

        cut = Walk([{"date": "2025-01-02 10:00:00", "open": 1, "high": 1, "low": 1, "close": 1,
                     "volume": 1}])
        cut.truncated = True
        client = _fmp_client(intraday=cut)
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            result = await mod.get_stock_data(
                "VOD.L", interval="5min", start_date="2024-12-01", end_date="2025-01-03",
            )

        assert_ok_envelope(result, source="fmp")
        assert result["truncated"] is True


# ---------------------------------------------------------------------------
# Series labels: price treatment and the bar still forming
# ---------------------------------------------------------------------------

_NY = ZoneInfo("America/New_York")


class TestSeriesLabels:
    @pytest.mark.asyncio
    async def test_last_bar_of_a_running_session_is_in_progress(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client), \
                frozen_clock(datetime(2025, 1, 3, 11, 0, tzinfo=_NY)):
            result = await mod.get_stock_data("AAPL", interval="1day")

        assert result["price_treatment"] == "split_adjusted"
        assert result["in_progress"] == "2025-01-03"

    @pytest.mark.asyncio
    async def test_settled_series_names_only_its_treatment(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client), \
                frozen_clock(datetime(2025, 1, 3, 20, 1, tzinfo=_NY)):
            result = await mod.get_stock_data("AAPL", interval="1day")

        assert result["price_treatment"] == "split_adjusted"
        assert "in_progress" not in result

    @pytest.mark.asyncio
    async def test_cn_intraday_from_fmp_is_unadjusted(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        rows = [{"date": "2025-01-02 10:30:00", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1}]
        client = _fmp_client(intraday=rows)
        with patch(f"{_MOD}.get_fmp_client", return_value=client), \
                patch.object(mod._names, "display_names", new=AsyncMock(return_value=(None, None))):
            result = await mod.get_stock_data(
                "600519.SH", interval="1hour", start_date="2025-01-02", end_date="2025-01-02"
            )

        assert_ok_envelope(result, source="fmp", count=1)
        assert result["price_treatment"] == "raw"
        assert "volume" in result["volume_note"]

    @pytest.mark.asyncio
    async def test_only_cn_intraday_from_fmp_carries_a_volume_note(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        client = _fmp_client()
        with _force_fmp_path(mod), patch(f"{_MOD}.get_fmp_client", return_value=client):
            us_daily = await mod.get_stock_data("AAPL", interval="1day")

        assert "volume_note" not in us_daily

    @pytest.mark.asyncio
    async def test_asset_bars_carry_the_labels(self):
        import plugins.langalpha_market_data.price_data_mcp_server as mod

        rows = [{"date": "2025-01-03", "open": 1, "high": 1, "low": 1, "close": 1, "volume": 1}]
        client = _fmp_client(crypto=rows)
        with patch(f"{_MOD}.get_fmp_client", return_value=client), \
                frozen_clock(datetime(2025, 1, 3, 23, 0, tzinfo=ZoneInfo("UTC"))):
            result = await mod.get_asset_data("BTCUSD", asset_class="crypto")

        assert result["in_progress"] == "2025-01-03"
        assert "price_treatment" in result
