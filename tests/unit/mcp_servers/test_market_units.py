"""Pin the scales at both public boundaries, including the legacy card data."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from mcp.client import Client

from plugins.langalpha_market_data import macro_mcp_server as macro
from plugins.langalpha_market_data import options_mcp_server as options
from src.data_client.market_units import bar_output, market_output
from src.tools.market_data import tool as native

from .test_market_data_tool_export import current_export


def test_one_contract_across_all_market_tools():
    tools = (
        native.get_daily_prices,
        native.get_company_overview,
        native.get_quote,
        native.get_market_overview,
        native.screen_stocks,
        native.get_options_chain,
        native.get_market_movers,
    )
    for tool in tools:
        assert (
            "output_version"
            not in tool.tool_call_schema.model_json_schema()["properties"]
        )
    for spec in current_export().values():
        for entry in spec["tools"]:
            schema = entry["inputSchema"]
            assert "output_version" not in schema["properties"]
            assert all("output_version" not in ex for ex in schema.get("examples", []))
            assert "output_version" not in entry["outputSchema"]["properties"]
            assert "units" in entry["outputSchema"]["properties"]
            assert "data, units," in entry["description"]


@pytest.mark.asyncio
async def test_options_match_native_and_mcp_and_preserve_display_units():
    ticker = "O:AAPL270115C00225000"
    contract = dict(
        ticker=ticker,
        strike_price=225,
        contract_type="call",
        expiration_date="2027-01-15",
    )
    snap = dict(
        ticker=ticker,
        implied_volatility=0.25,
        open_interest=13,
        greeks={"delta": 0.4},
        session=dict(close=1, change_percent=4, volume=30),
    )
    intel = AsyncMock()
    intel.get_options_chain.return_value = {"results": [contract]}
    intel.get_options_snapshot.return_value = [snap]
    with patch(
        "src.tools.market_data.quotes.get_financial_data_provider",
        return_value=SimpleNamespace(intel=intel),
    ):
        message = await native.get_options_chain.ainvoke(
            dict(
                type="tool_call",
                id="test",
                name="get_options_chain",
                args=dict(symbol="AAPL"),
            )
        )
    card = message.artifact
    assert "4.00%" in message.content and "25.0%" in message.content
    assert "results" not in card
    data = options._langalpha_data
    with (
        patch.object(data, "ensure", return_value=True),
        patch.object(data, "fetch_options_snapshot", return_value={"data": [snap]}),
    ):
        async with Client(options.mcp) as client:
            response = await client.call_tool(
                "get_options_snapshot", dict(symbols=[ticker])
            )
    wire = response.structured_content
    for result in (wire, card):
        row = result["data"][0]
        assert row["session"]["change_fraction"] == 0.04
        assert row["implied_volatility"] == 0.25
        assert row["open_interest"] == 13 and row["session"]["volume"] == 30
        assert result["currency"] == "USD"
        assert (
            result["units"]["session.change_fraction"]
            == result["units"]["implied_volatility"]
            == "fraction"
        )
        assert (
            result["units"]["session.volume"]
            == result["units"]["open_interest"]
            == "contracts"
        )
        assert result["units"]["greeks.delta"] == "ratio"
    assert snap["session"]["change_percent"] == 4


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "indicator,raw,unit,expected",
    [
        ("GDP", 32_412.675, "currency", 32_412_675_000_000),
        ("retailSales", 123.45, "currency", 123_450_000),
        ("nonFarmPayrolls", 134.5, "persons", 134500),
        ("unemploymentRate", 4.5, "fraction", 0.045),
        ("CPI", 309.1, "index", 309.1),
    ],
)
async def test_series_units_and_scale_on_the_wire(indicator, raw, unit, expected):
    fmp = AsyncMock()
    fmp.get_economic_indicators.return_value = [{"date": "2026-06-01", "value": raw}]
    with patch.object(macro, "get_fmp_client", return_value=fmp):
        async with Client(macro.mcp) as client:
            req = dict(indicator=indicator)
            result = (
                await client.call_tool("get_economic_indicator", req)
            ).structured_content
    assert result["data"][0]["value"] == expected and result["units"]["value"] == unit
    assert result["series"]["unit"].startswith(unit)
    if unit == "currency":
        assert result["currency"] == "USD"
    assert fmp.get_economic_indicators.return_value[0]["value"] == raw


def test_mixed_calendar_scales_only_observed_values_and_preserves_nulls():
    rows = [
        {"unit": "%", "actual": 0.4, "change": -0.05, "changePercentage": -11.1},
        {"unit": "T", "actual": 23.53, "estimate": None},
        {"unit": "K", "actual": -1.5},
        {"unit": "Points", "actual": 123},
        {"unit": None, "actual": 5},
    ]
    out = market_output("get_economic_calendar", {"data": rows})
    assert out["units"]["actual"] == "per_row"
    assert out["data"][0] == {
        "unit": "fraction",
        "actual": 0.004,
        "change": -0.0005,
        "change_fraction": -0.111,
    }
    assert out["data"][1] == {
        "unit": "number",
        "actual": 23_530_000_000_000,
        "estimate": None,
    }
    assert out["data"][2:] == [
        {"unit": "number", "actual": -1500},
        {"unit": "points", "actual": 123},
        {"unit": "unknown", "actual": 5},
    ]


def test_native_and_mcp_share_scale_for_float_short_sales_and_margins():
    artifact = {
        "float": {"free_float": 998, "free_float_percent": 99.8},
        "shortVolume": {"short_volume_ratio": 43.3},
        "quarterlyFinancials": [{"netMargin": 0.29, "netIncome": 123}],
        "quote": {"changePct": -0.5},
        "revenueByProduct": {"CloudServices": 234},
    }
    card = native._output("get_company_overview", artifact)
    fields = card["data"]
    floated = market_output(
        "get_shares_float", {"data": [{"freeFloat": 99.8, "floatShares": 998}]}
    )
    assert (
        fields["float"]
        == floated["data"][0]
        == {"float_shares": 998, "free_float_fraction": 0.998}
    )
    assert fields["short_volume"]["short_volume_fraction"] == 0.433
    assert fields["quarterly_financials"] == [{"net_margin": 0.29, "net_income": 123}]
    assert fields["quote"]["change_fraction"] == -0.005
    assert fields["revenue_by_product"] == {"CloudServices": 234}
    assert card["quote"] == artifact["quote"] == {"changePct": -0.5}


def test_financial_and_ownership_rates_are_field_specific():
    row = {
        "dividendYield": 0.003,
        "dividendYieldPercentage": 0.3,
        "priceToEarningsRatio": 24.5,
        "returnOnEquity": 1.3,
    }
    out = market_output("get_financial_ratios", {"data": {"ratios": [row]}})
    ratio = out["data"]["ratios"][0]
    assert ratio["dividend_yield"] == 0.003
    assert "dividend_yield_percentage" not in ratio
    fallback = market_output(
        "get_financial_ratios", {"data": [{"dividendYieldPercentage": 0.3}]}
    )
    assert fallback["data"] == [{"dividend_yield": 0.003}]
    assert ratio["return_on_equity"] == 1.3
    assert out["units"]["ratios.price_to_earnings_ratio"] == "multiple"
    for tool, key, raw, name, fraction in [
        ("get_institutional_holders", "pctheld", 0.057, "pct_held", 0.057),
        ("get_growth_metrics", "growthRevenue", 1.3, "revenue_growth", 1.3),
        ("get_dividends_and_splits", "yield", 0.34, "dividend_yield", 0.0034),
        (
            "get_market_risk_premium",
            "countryRiskPremium",
            0.55,
            "country_risk_premium",
            0.0055,
        ),
        ("get_treasury_rates", "year10", 4.5, "year_10_rate", 0.045),
    ]:
        data = {"data": [{key: raw}]}
        result = market_output(tool, data)
        assert result["units"][name] == "fraction"
        assert result["data"][0][name] == fraction
        assert market_output(tool, result) is result
        assert data["data"][0][key] == raw


@pytest.mark.parametrize(
    ("tool", "asset"),
    [
        ("get_stock_data", "stock"),
        ("get_stock_data", "index"),
        ("get_asset_data", "crypto"),
        ("get_options_prices", "option"),
    ],
)
def test_display_bars_reuse_owned_rows_and_match_normalization(tool, asset):
    row = dict(date="2026-01-05 09:30:00", open=10, high=12, low=8, close=11, volume=22)
    env = dict(data=[row], interval="1min", asset_class=asset, in_progress=row["date"])
    expected = market_output(tool, env)
    actual = bar_output(tool, env)
    assert actual == expected
    assert actual["data"][0] is row
    assert actual["in_progress"] == row["date"] == "2026-01-05T09:30:00"


def test_bars_indices_timestamps_and_unknown_fields():
    bars = {
        "data": [
            {"date": "2026-01-05 09:30:00", "close": 3.5, "volume": 20, "vendorFlag": 3}
        ],
        "timezone": "America/New_York",
        "in_progress": "2026-01-05 09:30:00",
    }
    out = market_output("get_stock_data", bars)
    assert out["units"] == {
        "close": "currency",
        "volume": "shares",
        "vendor_flag": "unknown",
    }
    assert out["data"][0]["date"] == out["in_progress"] == "2026-01-05T09:30:00"
    assert out["timezone"] == bars["timezone"]
    quote = native._output(
        "get_quote",
        {"quotes": [{"asset_class": "index", "price": 1123, "as_of": 1234}]},
    )
    assert quote["units"]["price"] == "index"
    assert quote["data"][0]["as_of"] == "1970-01-01T00:00:01.234+00:00"
    assert market_output("get_stock_data", {"data": []})["units"] == {}
    error = {"error": "unavailable", "detail": "try again"}
    assert market_output("get_stock_data", error) is error


def test_reporting_currency_cannot_be_inferred_from_the_listing_or_one_period():
    records = [{"reportedCurrency": "EUR", "revenue": 250, "eps": 2.5}]
    result = market_output(
        "get_financial_statements", {"data": {"income_statement": records}}
    )
    assert result["currency"] == "EUR"
    assert result["units"]["income_statement.revenue"] == "currency"
    assert result["units"]["income_statement.eps"] == "currency_per_share"
    records.append({"reportedCurrency": "USD", "revenue": 235})
    assert "currency" not in market_output(
        "get_financial_statements", {"data": records}
    )


def test_daily_prices_and_screen_do_not_rescale_london_prices_twice():
    daily = native._output(
        "get_daily_prices",
        {
            "ohlcv": [{"close": 2.40, "volume": 1234}],
            "price_currency": "GBP",
            "stats": {"period_change_pct": -0.1, "volatility": 2.25},
        },
    )
    stock = market_output(
        "get_stock_data", {"currency": "GBP", "data": [{"close": 2.40, "volume": 1234}]}
    )
    screen = native._output(
        "screen_stocks",
        {
            "results": [
                {"currency": "GBP", "quoteUnit": "GBp", "price": 2.40, "change": -0.1}
            ]
        },
    )
    assert (
        daily["currency"] == stock["currency"] == screen["data"][0]["currency"] == "GBP"
    )
    assert daily["data"]["ohlcv"] == stock["data"]
    assert daily["data"]["stats"] == {
        "period_change_fraction": -0.001,
        "volatility": 0.0225,
    }
    assert screen["data"][0]["price"] == 2.40
    assert screen["data"][0]["change_fraction"] == -0.001
    assert daily["units"]["ohlcv.volume"] == stock["units"]["volume"] == "shares"


def test_index_levels_and_performance_are_not_cash_or_share_counts():
    card = native._output(
        "get_company_overview",
        {
            "assetClass": "index",
            "quote": {"dayHigh": 6001, "yearLow": 4500, "price": 6000, "volume": 100},
        },
    )
    assert card["units"] == {
        "quote.day_high": "index",
        "quote.year_low": "index",
        "quote.price": "index",
        "quote.volume": "unknown",
    }
    profile = native._output(
        "get_company_overview", {"performance": {"1D": 1.5, "ytd": -20}}
    )
    assert profile["data"]["performance"] == {"return_1d": 0.015, "return_ytd": -0.2}
    option = market_output(
        "get_options_snapshot",
        {
            "data": [
                {
                    "session": {"close": 3},
                    "underlying_asset": {"ticker": "I:SPX", "price": 6000},
                }
            ]
        },
    )
    assert option["units"] == {
        "session.close": "currency",
        "underlying_asset.price": "index",
    }


def test_growth_converges_across_provider_sections():
    data = {
        "financialGrowth": [{"epsdilutedGrowth": 0.25, "ebitgrowth": -0.1}],
        "incomeStatementGrowth": [{"growthEPSDiluted": 0.25, "growthEBIT": -0.1}],
    }
    result = market_output("get_growth_metrics", {"data": data})
    for rows in result["data"].values():
        assert rows == [{"eps_diluted_growth": 0.25, "ebit_growth": -0.1}]
    assert set(result["units"].values()) == {"fraction"}


@pytest.mark.parametrize("reverse", [False, True])
def test_duplicate_provider_fields_do_not_lose_the_rest_of_a_report(reverse):
    rows = [
        {"epsEstimate": n, "epsEstimated": 1, "symbol": "ZZZZ"} for n in [1, None, 2]
    ]
    if reverse:
        rows = [dict(reversed(row.items())) for row in rows]
    out = market_output("get_earnings_calendar", {"data": rows})
    assert [r["eps_estimated"] for r in out["data"]] == [1, 1, None]
    assert out["data"][-1]["symbol"] == "ZZZZ"
    assert out["unit_warnings"] == [
        "Conflicting provider values at eps_estimated. Returned null."
    ]
    quote = native._output(
        "get_quote", {"quotes": [{"changePercent": 3, "change_percent": -1}]}
    )
    assert quote["data"][0]["change_fraction"] is None
    assert quote["unit_warnings"] and quote["quotes"][0]["change_percent"] == -1


def test_only_declared_scales_convert_and_bad_values_are_visible():
    foreign = market_output("get_analyst_ratings", {"data": [{"changePercent": 1.2}]})
    assert foreign["data"] == [{"change_percent": 1.2}]
    assert foreign["units"] == {"change_percent": "unknown"}
    out = native._output(
        "get_quote",
        {
            "quotes": [
                {"change_percent": "1.2%", "as_of": 10**24},
                {"change_percent": "n/a", "as_of": 1000},
            ]
        },
    )
    assert out["data"] == [
        {"change_fraction": 0.012, "as_of": None},
        {"change_fraction": None, "as_of": "1970-01-01T00:00:01.000+00:00"},
    ]
    assert len(out["unit_warnings"]) == 2


def test_store_bulk_rows_once_and_keep_distinct_intraday_chart():
    rows = [{"date": "2026-01-02", "close": 110}]
    original = {"ohlcv": rows, "chart_ohlcv": rows, "stats": {"period_change_pct": 10}}
    result = native._output("get_daily_prices", original)
    assert not {"ohlcv", "chart_ohlcv", "stats"} & result.keys()
    assert result["data"] == {"ohlcv": rows, "stats": {"period_change_fraction": 0.1}}
    intraday = [{"date": "2026-01-02 09:30:00", "close": 109}]
    original["chart_ohlcv"] = intraday
    assert native._output("get_daily_prices", original)["chart_ohlcv"] == intraday
    for tool in ("screen_stocks", "get_market_movers", "get_options_chain"):
        output = native._output(tool, {"results": [{"price": 110}]})
        assert output["data"] == [{"price": 110}] and "results" not in output


def test_market_overview_matches_daily_stats_and_preserves_symbol_labels():
    bars = [{"close": 4500, "volume": 321}]
    stats = {"volatility": 2.25, "avg_volume": 123, "period_change_pct": -1.25}
    daily = native._output(
        "get_daily_prices", {"asset_class": "index", "ohlcv": bars, "stats": stats}
    )
    entry = {
        "ohlcv": bars,
        "chart_ohlcv": bars,
        "stats": stats,
        "freshness": {"expected_latest": 10000, "actual_latest": 5000, "lag_s": 5},
    }
    result = native._output(
        "get_market_overview", {"indices": {"indices": {"^GSPC": entry}}}
    )
    index = result["data"]["indices"][0]
    assert index["symbol"] == "^GSPC"
    assert "indices" not in result
    assert all("^GSPC" not in path for path in result["units"])
    assert index["stats"] == daily["data"]["stats"]
    assert index["stats"]["volatility"] == 0.0225
    assert "chart_ohlcv" not in index and index["ohlcv"] == bars
    assert index["freshness"]["actual_latest"] == "1970-01-01T00:00:05.000+00:00"
    assert result["units"]["indices.freshness.lag_s"] == "seconds"
    assert (
        daily["units"]["stats.avg_volume"]
        == daily["units"]["ohlcv.volume"]
        == "unknown"
    )


@pytest.mark.parametrize("asset", ["crypto", "fx"])
def test_native_pair_volumes_have_provider_units(asset):
    result = native._output(
        "get_daily_prices",
        {
            "asset_class": asset,
            "ohlcv": [{"volume": 100}],
            "stats": {"avg_volume": 200},
        },
    )
    assert result["units"] == {
        "ohlcv.volume": "provider",
        "stats.avg_volume": "provider",
    }


def test_overview_keeps_partial_failures_and_sector_dates():
    failed = native._output(
        "get_market_overview",
        {
            "indices": {"indices": {}},
            "sectors": {"error": "Unavailable", "sectors": []},
        },
    )
    assert failed["sector_error"] == "Unavailable"
    assert failed["data"] == {"indices": [], "sectors": []}
    result = native._output(
        "get_market_overview",
        {
            "sectors": {
                "date": "2026-06-05",
                "in_progress": True,
                "sectors": [{"sector": "Technology", "changePercentage": 1.5}],
            },
        },
    )
    assert result["data"]["sectors"] == [
        {"sector": "Technology", "change_fraction": 0.015}
    ]
    assert result["sector_date"] == "2026-06-05" and result["sectors_in_progress"]


def test_session_price_changes_match_across_native_tools():
    for asset, unit in (("equity", "currency"), ("index", "index")):
        for name, key in (("get_quote", "regular_trading_change"), ("get_company_overview", "regularChange")):
            result = market_output(name, {"asset_class": asset, "data": {key: -1.25}})
            assert result["data"] == {"regular_trading_change": -1.25}
            assert result["units"] == {"regular_trading_change": unit}
