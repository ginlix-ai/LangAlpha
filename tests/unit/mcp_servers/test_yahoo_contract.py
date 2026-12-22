"""Yahoo-specific scales and legacy arguments across generated Python and MCP."""

from unittest.mock import Mock, patch

import pandas as pd
import pytest
from mcp.client import Client
from yfinance.exceptions import YFRateLimitError

from plugins.yfinance import yf_analysis_mcp_server as analysis
from plugins.yfinance import yf_fundamentals_mcp_server as fundamentals
from plugins.yfinance import yf_market_mcp_server as market
from plugins.yfinance import yf_price_mcp_server as price
from .conftest import sandbox_tools


@patch.object(fundamentals.yf, "Ticker")
def test_statement_aliases_are_translated_before_validation(ticker):
    stock = ticker.return_value
    stock.info = {"financialCurrency": "USD"}
    stock.income_stmt = pd.DataFrame(
        {
            pd.Timestamp("2025-12-31"): [900, 3.5, 100],
            pd.Timestamp("2024-12-31"): [720, 2, 90],
        },
        index=["Total Revenue", "Basic EPS", "Basic Average Shares"],
    )
    stock.quarterly_income_stmt = pd.DataFrame(
        {pd.Timestamp("2026-03-31"): [50]}, index=["Total Revenue"]
    )
    tools = sandbox_tools(fundamentals.mcp)
    annual = tools.get_income_statement(ticker="AAPL", quarterly=False)
    assert annual == tools.get_income_statement("AAPL", period="annual")
    assert annual["period"] == "annual"
    assert [row["revenue"] for row in annual["data"]] == [720, 900]
    assert annual["units"] == {
        "revenue": "currency",
        "eps": "currency_per_share",
        "basic_average_shares": "shares",
    }
    assert tools.get_income_statement("AAPL", True)["data"][0]["revenue"] == 50
    with pytest.raises(TypeError):
        tools.get_income_statement("AAPL", period="annual", quarterly=True)
    ticker.reset_mock()
    multi = tools.compare_financials(
        tickers=["BRK.B", "BRK-B"], quarterly=False, limit=1
    )
    ticker.assert_called_once_with("BRK-B")
    assert multi["count"] == 1 and multi["truncated"] is True
    assert multi["available_periods_by_symbol"] == {"BRK-B": 2}
    assert multi["currencies"] == {"BRK-B": "USD"}
    assert multi["data"]["BRK-B"] == annual["data"][-1:]
    assert multi["units"] == annual["units"]


@pytest.mark.parametrize(
    "read",
    [
        fundamentals.compare_valuations,
        fundamentals.get_multiple_stocks_earnings,
        price.get_multiple_stocks_dividends,
        price.get_multiple_stocks_history,
    ],
)
def test_batches_fetch_once_per_canonical_key_even_on_failure(read):
    with patch.object(price.yf, "Ticker", side_effect=RuntimeError) as ticker:
        reply = read(["BRK.B", "MSFT", "BRK-B", "MSFT"])
    assert ticker.call_count == 2
    assert [error["symbol"] for error in reply["errors"]] == ["BRK-B", "MSFT"]
    assert reply["count"] == 0


@pytest.mark.asyncio
async def test_legacy_period_and_duplicate_keywords_over_mcp():
    with patch.object(fundamentals.yf, "Ticker") as ticker:
        ticker.return_value.info = {"financialCurrency": "USD"}
        ticker.return_value.income_stmt = pd.DataFrame(
            {pd.Timestamp("2025-12-31"): [900]}, index=["Total Revenue"]
        )
        async with Client(fundamentals.mcp) as client:
            args = {"ticker": "AAPL", "quarterly": False}
            annual = await client.call_tool("get_income_statement", args)
            assert not annual.is_error
            assert annual.structured_content["period"] == "annual"
            assert annual.structured_content["data"][0]["revenue"] == 900
            duplicate = await client.call_tool(
                "get_income_statement", {**args, "period": "quarter"}
            )
            assert duplicate.is_error
            ticker.assert_called_once_with("AAPL")


@patch.object(market.yf, "Sector")
def test_sector_slug_alias(sector):
    sector.return_value.top_companies = pd.DataFrame()
    sector.return_value.industries = pd.DataFrame()
    sector.return_value.overview = {}
    sector.return_value.top_etfs = {"XLK": "Technology"}
    tools = sandbox_tools(market.mcp)
    result = tools.get_sector_info(sector_key="technology")
    assert result == tools.get_sector_info(sector="technology")
    assert result["data"]["top_etfs"] == {"XLK": "Technology"}


@patch.object(analysis.yf, "Ticker")
def test_eps_units_match_despite_different_input_scales(ticker):
    stock = ticker.return_value
    index = pd.DatetimeIndex(["2026-03-31"], name="Earnings Date")
    stock.earnings_dates = pd.DataFrame({"Surprise(%)": [0.67]}, index=index)
    stock.earnings_history = pd.DataFrame(
        {"surprisePercent": [0.0067]}, index=index.rename("Quarter")
    )
    for fn in [
        fundamentals.get_earnings_dates,
        fundamentals.get_earnings_data,
        analysis.get_earnings_history,
    ]:
        result = fn("AAPL")
        assert result["data"][0]["surprise_fraction"] == 0.0067
        assert result["units"]["surprise_fraction"] == "fraction"


@patch.object(analysis.yf, "Ticker")
def test_scale_prices_only_when_yahoo_declares_the_unit(ticker):
    stock = ticker.return_value
    stock.analyst_price_targets = {"current": 125.6, "mean": 130.0}
    stock.info = {
        "currency": "GBp",
        "currentPrice": 125.6,
        "dividendYield": 0.33,
        "trailingAnnualDividendYield": 0.0032,
        "payoutRatio": 0.118,
        "regularMarketChangePercent": -0.42,
        "fiftyDayAverageChangePercent": 1.2,
    }
    targets = analysis.get_analyst_price_targets("VOD.L")
    valuation = fundamentals.compare_valuations(["VOD.L"])
    company = fundamentals.get_company_info("VOD.L")
    assert valuation["data"]["VOD.L"]["currency"] == targets["currency"] == "GBP"
    assert (
        valuation["data"]["VOD.L"]["current_price"]
        == targets["data"]["current"]
        == 1.256
    )
    assert targets["data"]["mean"] == 1.3
    assert company["data"]["change_fraction"] == -0.0042
    assert company["data"]["fifty_day_average_change_fraction"] == 1.2
    assert company["data"]["trailing_annual_dividend_yield"] == 0.0032
    for row in [valuation["data"]["VOD.L"], company["data"]]:
        assert row["dividend_yield"] == 0.0033 and row["payout_ratio"] == 0.118
    stock.info = {}
    missing = analysis.get_analyst_price_targets("VOD.L")
    assert (
        missing["data"]["current"] == 125.6
        and missing["units"]["current"] == "provider"
    )


@patch.object(price.yf, "Ticker")
def test_history_dates_and_mixed_units(ticker):
    stock = ticker.return_value
    stock.history_metadata = {"currency": "USD"}
    stock.history.return_value = pd.DataFrame(
        {"Open": [45], "High": [53], "Low": [44], "Close": [50], "Volume": [10]},
        index=pd.DatetimeIndex(["2026-01-02"]),
    )
    tools = sandbox_tools(price.mcp)
    reply = tools.get_stock_history(ticker="AAPL", start="2026-01-01", end="2026-01-03")
    assert reply["end_date"] == "2026-01-03" and "period" not in reply
    stock.history.assert_called_once_with(
        interval="1d", start="2026-01-01", end="2026-01-03"
    )
    mixed = tools.get_multiple_stocks_history(["AAPL", "^GSPC", "BTC-USD"])
    assert mixed["units"]["data.close"] == "per_row"
    assert mixed["data"]["SPX"]["units"]["close"] == "index"
    assert mixed["data"]["BTC-USD"]["units"]["volume"] == "provider"


@patch.object(market.yf, "screen")
def test_screen_pages_and_cooldowns(screen):
    screen.return_value = {
        "quotes": [{"symbol": "VOD.L", "currency": "GBp", "regularMarketPrice": 125.6}],
        "total": 5,
    }
    read = sandbox_tools(market.mcp).get_predefined_screen
    page = read("day_gainers", limit=1, offset=2)
    assert page["next_offset"] == 3
    assert "truncated" not in page
    assert page["data"]["quotes"][0]["regular_market_price"] == 1.256
    assert read("day_gainers", limit=1, offset=4)["next_offset"] is None
    assert read("day_gainers", offset=-1)["error"] == "invalid_argument"
    screen.side_effect = YFRateLimitError()
    assert read("day_gainers")["error"] == "rate_limited"


@pytest.mark.asyncio
@patch.object(market.yf, "Industry")
@patch.object(market.yf, "Sector")
async def test_overview_failures_and_optional_parent_validate_through_mcp(
    sector, industry
):
    async with Client(market.mcp) as client:
        sector.return_value.overview = industry.return_value.overview = None
        args = {"industry": "semiconductors"}
        for name, kwargs in [
            ("get_sector_info", {"sector": "technology"}),
            ("get_industry_info", args),
        ]:
            reply = await client.call_tool(name, kwargs)
            assert not reply.is_error
            assert reply.structured_content["error"] == "upstream_error"

        item = industry.return_value
        item.overview = {"market_cap": 100}
        item.top_performing_companies = item.top_growth_companies = pd.DataFrame()
        item.sector_key = item.sector_name = None
        reply = await client.call_tool("get_industry_info", args)
        data = reply.structured_content["data"]
        assert data["overview"]["market_cap"] == 100
        assert data["sector"] is None and data["sector_name"] is None


@pytest.mark.parametrize("bad", ["20260101", "2026-W01-4", "2026-02-30"])
def test_noncanonical_dates_are_refused_before_yahoo(bad):
    with (
        patch.object(price.yf, "Ticker") as ticker,
        patch.object(market.yf, "Calendars") as calendars,
    ):
        for fn, arg in [
            (price.get_stock_history, "AAPL"),
            (price.get_multiple_stocks_history, ["AAPL"]),
        ]:
            assert (
                fn(arg, start_date=bad, end_date="2026-06-01")["error"]
                == "invalid_argument"
            )
            assert (
                fn(arg, start_date="2025-12-01", end_date=bad)["error"]
                == "invalid_argument"
            )
        assert (
            market.get_earnings_calendar(bad, "2026-06-01")["error"]
            == "invalid_argument"
        )
        ticker.assert_not_called()
        calendars.assert_not_called()


@pytest.mark.parametrize("predefined", [True, False])
def test_screen_paging_without_a_reliable_total(predefined):
    with patch.object(market.yf, "screen") as screen:
        if predefined:
            read, arg = market.get_predefined_screen, "day_gainers"
        else:
            read, arg = (
                market.screen_stocks,
                [{"operator": "gt", "operands": ["percentchange", 3]}],
            )
        screen.return_value = {"quotes": [{"symbol": "AAPL"}, {"symbol": "MSFT"}]}
        first = read(arg, limit=2)
        assert first["next_offset"] == 2 and "end_unverified" not in first
        screen.return_value = {"quotes": [{"symbol": "NVDA"}], "total": "unknown"}
        last = read(arg, limit=2, offset=first["next_offset"])
        assert last["next_offset"] is None and last["end_unverified"] is True
        assert "total" not in last["data"]
        screen.return_value = {"quotes": [], "total": 4}
        empty = read(arg, limit=2, offset=2)
        assert empty["next_offset"] is None and empty["end_unverified"] is True
        screen.return_value = {"quotes": [{"symbol": "NVDA"}], "total": 3}
        known = read(arg, limit=2, offset=2)
        assert known["next_offset"] is None and "end_unverified" not in known


@patch.object(price.yf, "Ticker")
def test_unverified_scale_survives_single_and_mixed_quote_and_dividend_reads(ticker):
    days = pd.DatetimeIndex(["2026-01-02"])

    def stock(symbol):
        return Mock(
            history_metadata={"currency": "USD"} if symbol == "AAPL" else {},
            info={},
            dividends=pd.Series([1.5], index=days),
            splits=pd.Series(dtype=float),
            history=Mock(
                return_value=pd.DataFrame(
                    {
                        "Open": [45],
                        "High": [53],
                        "Low": [44],
                        "Close": [50],
                        "Volume": [10],
                        "Dividends": [1.5],
                    },
                    index=days,
                )
            ),
        )

    ticker.side_effect = stock
    for symbol in ["VOD.L", "PETR4.SA"]:
        single = price.get_stock_history(symbol)
        assert single.get("currency") == ("GBP" if symbol == "VOD.L" else None)
        assert single["data"][0]["close"] == 50
        assert all(
            single["units"][k] == "provider"
            for k in ("open", "high", "low", "close", "dividends")
        )
        assert (
            price.get_dividends_and_splits(symbol)["units"]["dividends.amount"]
            == "provider"
        )
    for fn, key, path, unit in [
        (price.get_multiple_stocks_history, "close", "data.close", "currency"),
        (
            price.get_multiple_stocks_dividends,
            "dividends.amount",
            "dividends.amount",
            "currency_per_share",
        ),
    ]:
        reply = fn(["AAPL", "VOD.L"])
        assert reply["units"][path] == "per_row"
        assert reply["data"]["VOD.L"]["units"][key] == "provider"
        assert reply["data"]["AAPL"]["units"][key] == unit
    assert price.get_stock_history("^GSPC")["units"]["close"] == "index"
