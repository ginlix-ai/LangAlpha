"""Cross-server invariants for the four exported market-data servers."""

import asyncio
import inspect
from copy import deepcopy
from unittest.mock import AsyncMock, patch

import jsonschema
import pytest
from mcp.client import Client

from harness.core.tool_generator import MCPToolInfo, ToolFunctionGenerator
from plugins.langalpha_market_data import fundamentals_mcp_server as fundamentals
from plugins.langalpha_market_data import macro_mcp_server as macro
from plugins.langalpha_market_data import options_mcp_server as options
from plugins.langalpha_market_data import price_data_mcp_server as price
from src.data_client.base import FetchResult

from .test_market_data_tool_export import current_export


def test_exported_family_and_generated_calls():
    gen = ToolFunctionGenerator()
    for server, spec in current_export().items():
        tools = [
            MCPToolInfo(
                t["name"],
                t["description"],
                t["inputSchema"],
                server,
                read_only_hint=t["annotations"]["readOnlyHint"],
            )
            for t in spec["tools"]
        ]
        module = {}
        exec(gen.generate_tool_module(server, tools), module)
        module["_call_mcp_tool"] = lambda server, name, args: args
        for tool, entry in zip(tools, spec["tools"], strict=True):
            schema = tool.input_schema
            params = schema["properties"]
            assert schema["additionalProperties"] is False
            assert not params.keys() & {
                "ticker",
                "tickers",
                "options_ticker",
                "options_tickers",
                "underlying_ticker",
                "underlying",
                "asset_type",
                "strike_price_gte",
                "strike_price_lte",
                "from_date",
                "to_date",
                "start",
                "end",
                "timeframe",
                "name",
                "max_results",
                "count",
            }, tool.name
            assert ("start_date" in params) == ("end_date" in params)
            if "period" in params:
                assert params["period"]["enum"] == ["annual", "quarter"]
            if "interval" in params:
                assert params["interval"]["default"] == "1day"
                assert "interval" in entry["outputSchema"]["properties"]
            assert entry["outputSchema"]["anyOf"] == [
                {"required": ["count", "data", "source", "units"]},
                {"required": ["error", "detail"]},
            ]

            fn = module[tool.name]
            assert list(inspect.signature(fn).parameters) == list(params)
            example = {k: params[k]["examples"][0] for k in schema.get("required", [])}
            jsonschema.validate(example, schema)
            assert "example" not in repr(example)
            expected = fn(**example)
            jsonschema.validate(expected, schema)
            # Both examples must run, even for a three-argument options read.
            docs = [gen.generate_tool_documentation(tool)]
            if schema.get("required"):
                docs.append(fn.__doc__)
            for doc in docs:
                call = doc.split("result = ")[-1].splitlines()[0]
                assert eval(call, module) == expected
            for old, new in schema.get("x-argument-aliases", {}).items():
                value = example.get(new, params[new].get("default"))
                current = {**example, new: value}
                prior = {k: v for k, v in example.items() if k != new}
                prior[old] = value
                assert fn(**prior) == fn(**current)
                with pytest.raises(TypeError):
                    fn(**current, **{old: value})
        if server == "options":
            snapshot = module["get_options_snapshot"]
            assert (
                snapshot(options_tickers="A, B")
                == snapshot("A,B")
                == {"symbols": ["A", "B"]}
            )


@pytest.mark.asyncio
async def test_date_arguments_cannot_disappear_at_the_wire():
    bounds = {"start_date": "2026-06-01", "end_date": "2026-06-05"}
    old = {"from_date": "2026-06-01", "to_date": "2026-06-05"}
    with patch.object(
        price,
        "_fetch_stock_series",
        return_value=({"data": [], "source": "mock"}, None),
    ) as read:
        async with Client(price.mcp) as client:
            for kw in [bounds, old]:
                result = await client.call_tool(
                    "get_stock_data", {"symbol": "AAPL", **kw}
                )
                assert not result.is_error
                read.assert_awaited_with("AAPL", "1day", *bounds.values())
            for kw in [{"from_data": "2026-06-01"}, {**bounds, **old}]:
                result = await client.call_tool(
                    "get_stock_data", {"symbol": "AAPL", **kw}
                )
                assert result.is_error
            assert read.await_count == 2


@pytest.mark.asyncio
async def test_options_symbols_chain_prices_and_snapshot():
    contract = "O:AAPL260618C00220000"
    data = options._langalpha_data
    with (
        patch.object(data, "ensure", return_value=True),
        patch.object(
            data,
            "fetch_options_chain",
            return_value={"results": [{"ticker": contract}]},
        ),
        patch.object(
            data,
            "fetch_options_snapshot",
            return_value={"data": [{"ticker": contract}]},
        ) as snapshot,
        patch.object(
            data,
            "fetch_options_prices",
            return_value=FetchResult([{"date": "2026-06-02"}, {"date": "2026-06-01"}]),
        ),
    ):
        async with Client(options.mcp) as client:
            for key in ("symbol", "underlying_ticker"):
                result = await client.call_tool("get_options_chain", {key: "AAPL"})
                row = result.structured_content["data"][0]
                assert row["symbol"] == row["ticker"] == contract
            for key in ("symbol", "options_ticker"):
                result = await client.call_tool(
                    "get_options_prices",
                    {
                        key: contract,
                        "start_date": "2026-06-01",
                        "end_date": "2026-06-02",
                        "interval": "1d",
                    },
                )
                assert result.structured_content["interval"] == "1day"
                assert result.structured_content["data"][0]["date"] == "2026-06-01"
            for args in [{"symbols": [contract]}, {"options_tickers": f" {contract}, "}]:
                result = await client.call_tool("get_options_snapshot", args)
                assert result.structured_content["data"][0]["symbol"] == contract
                snapshot.assert_awaited_with([contract])


@pytest.mark.asyncio
async def test_short_sections_each_use_their_own_date():
    dates = ["2026-01-02", "2026-01-01", "2026-01-03"]
    fields = {"short_interest": "settlement_date", "short_volume": "date"}
    rows = {k: [{field: d} for d in dates] for k, field in fields.items()}
    with (
        patch.object(price._langalpha_data, "ensure", return_value=True),
        patch.object(price._langalpha_data, "fetch_short_data", return_value=rows),
    ):
        async with Client(price.mcp) as client:
            result = (
                await client.call_tool("get_short_data", {"symbol": "AAPL"})
            ).structured_content
    assert result["count"] == 6
    for key, field in fields.items():
        assert [r[field] for r in result["data"][key]] == sorted(dates)
        assert [r[field] for r in rows[key]] == dates


@pytest.mark.asyncio
async def test_indicator_aliases_and_local_validation():
    fmp = AsyncMock()
    fmp.get_economic_indicators.return_value = [
        {"date": "2026-02-01"},
        {"date": "2026-01-01"},
    ]
    fmp.get_technical_indicator.return_value = [
        {"date": "2026-01-02", "open": 150, "ema": 120}
    ]
    with patch.object(macro, "get_fmp_client", return_value=fmp):
        async with Client(macro.mcp) as client:
            for key in ("name", "indicator"):
                result = (
                    await client.call_tool("get_economic_indicator", {key: "CPI"})
                ).structured_content
                assert result["data"][-1]["date"] == "2026-02-01"
            assert (await macro.get_economic_indicator("CPI", limit=0))[
                "error"
            ] == "invalid_argument"
            assert fmp.get_economic_indicators.await_count == 2
            for given, expected in [
                ("gdp", "GDP"),
                ("UNEMPLOYMENT_RATE", "unemploymentRate"),
                ("durableGoods", "durableGoods"),
            ]:
                result = await macro.get_economic_indicator(given)
                assert result["indicator"] == expected
                fmp.get_economic_indicators.assert_awaited_with(expected, limit=50)

    with patch.object(fundamentals, "get_fmp_client", return_value=fmp):
        async with Client(fundamentals.mcp) as client:
            for kw in [
                {"timeframe": "1d", "period": 20},
                {"interval": "daily", "lookback": 20},
            ]:
                result = (
                    await client.call_tool(
                        "get_technical_indicator",
                        {
                            "symbol": "VOD.L",
                            "indicator": "ema",
                            **kw,
                        },
                    )
                ).structured_content
                assert result["interval"] == "1day" and result["lookback"] == 20
                assert result["currency"] == "GBP"
                assert result["data"][0] == {
                    "date": "2026-01-02",
                    "open": 1.5,
                    "ema": 1.2,
                }
            bad = await fundamentals.get_technical_indicator("AAPL", "macd")
            assert bad["error"] == "invalid_argument" and "rsi" in bad["supported"]
            assert fmp.get_technical_indicator.await_count == 2
            for interval in ("1h", "1HOUR"):
                result = await fundamentals.get_technical_indicator(
                    "AAPL", "EMA", interval=interval
                )
                assert result["interval"] == "1hour"
                assert result["indicator"] == "ema"


@pytest.mark.asyncio
async def test_refuse_invalid_limits_and_dates_before_connecting():
    with patch.object(price._langalpha_data, "ensure") as connect:
        for args in (
            {"limit": 0},
            {"limit": 50_001},
            {"start_date": "2026-01-02", "end_date": "2026-01-01"},
        ):
            result = await price.get_short_data("AAPL", **args)
            assert result["error"] == "invalid_argument"
        connect.assert_not_awaited()
    with patch.object(options._langalpha_data, "ensure") as connect:
        for limit in (0, 1001):
            assert (await options.get_options_chain("AAPL", limit=limit))[
                "error"
            ] == "invalid_argument"
        connect.assert_not_awaited()


def test_user_configured_tools_cannot_enable_compatibility_code():
    tool = MCPToolInfo(
        "get_prices",
        "Load prices.",
        {
            "type": "object",
            "properties": {"symbols": {"type": "array", "items": {"type": "string"}}},
            "required": ["symbols"],
            "x-argument-aliases": {"legacy": "symbols"},
            "x-legacy-csv": "symbols",
            "examples": [{"symbols": ["SCHEMA_EXAMPLE"]}],
        },
        "custom",
    )
    gen = ToolFunctionGenerator()
    source = gen.generate_tool_module("custom", [tool], untrusted=True)
    assert "_aliases" not in source and ".split(',')" not in source
    assert "SCHEMA_EXAMPLE" not in source
    assert "SCHEMA_EXAMPLE" not in gen.generate_tool_documentation(tool, untrusted=True)


def test_shared_native_and_mcp_arguments():
    """Compare published client schemas, including defaults and types."""
    from src.tools.chart_annotation.tools import manage_chart_layers
    from src.tools.market_data import tool as native
    from src.tools.market_watch import watch_market
    from src.tools.sec.tool import create_sec_filing_tool

    def inputs(tool):
        schema = tool.tool_call_schema.model_json_schema()
        # Pydantic titles each field after its name; the MCP SDK leaves that out.
        for prop in schema["properties"].values():
            prop.pop("title", None)
        return schema

    mcp = {
        t["name"]: deepcopy(t["inputSchema"])
        for spec in current_export().values()
        for t in spec["tools"]
    }
    # LangChain omits field examples in tool_call_schema. The examples
    # themselves are executed by test_exported_family_and_generated_calls.
    for schema in mcp.values():
        for prop in schema["properties"].values():
            prop.pop("examples", None)
    chain = inputs(native.get_options_chain)
    for field in ("required", "properties"):
        assert chain[field] == mcp["get_options_chain"][field]

    prices = inputs(native.get_daily_prices)
    for name in ("symbol", "start_date", "end_date"):
        assert prices["properties"][name] == mcp["get_stock_data"]["properties"][name]
    assert prices["required"] == mcp["get_stock_data"]["required"] == ["symbol"]

    for tool in (
        native.get_company_overview,
        create_sec_filing_tool(None),
        manage_chart_layers,
    ):
        assert "symbol" in inputs(tool)["required"]
    for tool in (native.get_quote, watch_market):
        schema = inputs(tool)["properties"]["symbols"]
        if "anyOf" in schema:
            schema = next(
                choice for choice in schema["anyOf"] if choice["type"] == "array"
            )
        assert (
            schema["items"]
            == mcp["get_options_snapshot"]["properties"]["symbols"]["items"]
        )
    quote = inputs(native.get_quote)["properties"]
    assert quote["asset_class"]["default"] == "stock"
    assert "stock" in mcp["get_asset_data"]["properties"]["asset_class"]["enum"]
    assert inputs(manage_chart_layers)["properties"]["interval"]["default"] == "1day"
    assert inputs(native.screen_stocks)["properties"]["limit"]["type"] == "integer"


@pytest.mark.asyncio
async def test_direct_calls_apply_legacy_filters_and_reject_conflicts():
    from pydantic import ValidationError
    from src.tools.market_data import tool as native

    with patch.object(native, "fetch_options_chain", return_value=("ok", {})) as read:
        for kwargs in [
            {"symbol": "NVDA", "strike_min": 90, "strike_max": 105},
            {"underlying": "NVDA", "strike_price_gte": 90, "strike_price_lte": 105},
        ]:
            await native.get_options_chain.ainvoke(kwargs)
            assert read.await_args.args == ("NVDA", None, None, None, 90, 105, 20)
        for bad in [{"underlying": "AMD"}, {"strike_mni": 90}, {"limit": 0}]:
            with pytest.raises(ValidationError):
                await native.get_options_chain.ainvoke({"symbol": "NVDA", **bad})
        assert read.await_count == 2
    with patch.object(native, "fetch_quote", return_value=("ok", {})) as read:
        for kwargs in [{"asset_class": "index"}, {"asset_type": "indices"}]:
            await native.get_quote.ainvoke({"symbols": ["^GSPC"], **kwargs})
            assert read.await_args.kwargs["asset_type"] == "indices"
    with patch.object(native, "fetch_daily_prices", return_value=("ok", {})) as read:
        await native.get_daily_prices.ainvoke(
            {"symbol": "AAPL", "from_date": "2026-06-01", "to_date": "2026-06-05"}
        )
        assert read.await_args.args == ("AAPL", "2026-06-01", "2026-06-05", None)


@pytest.mark.asyncio
async def test_chain_filters_reach_provider_in_both_spellings():
    data = options._langalpha_data
    with (
        patch.object(data, "ensure", return_value=True),
        patch.object(
            data, "fetch_options_chain", return_value={"results": []}
        ) as fetch,
    ):
        async with Client(options.mcp) as client:
            for args in [
                {"symbol": "NVDA", "strike_min": 90, "strike_max": 105},
                {
                    "underlying_ticker": "NVDA",
                    "strike_price_gte": 90,
                    "strike_price_lte": 105,
                },
            ]:
                result = await client.call_tool("get_options_chain", args)
                assert not result.is_error
                assert fetch.await_args.args == ("NVDA",)
                assert fetch.await_args.kwargs["strike_price_gte"] == 90
                assert fetch.await_args.kwargs["strike_price_lte"] == 105
                assert fetch.await_args.kwargs["limit"] == 20


@pytest.fixture
def limited(monkeypatch):
    """A server on a quick clock, and a vendor that answers ``allowed`` calls a window."""
    from mcp_servers import _market

    monkeypatch.setattr(_market, "_LIMIT_MAX_WAIT_S", 0.75)
    monkeypatch.setattr(_market, "_LIMIT_PAUSES_S", (0.02, 0.04, 0.08, 0.16, 0.3))
    server = _market.NormalizedMarketServer("probe")
    used: dict[int, int] = {}

    async def vendor(allowed, *, window=0.4, **refusal):
        now = int(asyncio.get_running_loop().time() / window)
        await asyncio.sleep(0.001)
        used[now] = used.get(now, 0) + 1
        if used[now] > allowed:
            return {"error": "rate_limited", "detail": "slow down", **refusal}
        return {"data": []}

    async def fetch(count, allowed, **kwargs):
        used.clear()
        calls = (server._within_limit(lambda: vendor(allowed, **kwargs)) for _ in range(count))
        answers = await asyncio.gather(*calls)
        return sum("data" in a for a in answers), sum(used.values())

    return fetch


@pytest.mark.asyncio
async def test_a_wide_fetch_past_the_vendors_limit_still_gets_every_answer(limited):
    answered, _ = await limited(8, allowed=5)
    assert answered == 8


@pytest.mark.asyncio
async def test_a_limit_that_stays_is_waited_out_once(limited):
    assert await limited(4, allowed=0) == (0, 4 + 5)
    # Known to stand now: each call is asked once and refused at once.
    assert await limited(4, allowed=0) == (0, 4)
    assert (await limited(2, allowed=9))[0] == 2


@pytest.mark.asyncio
async def test_calls_made_in_turn_are_refused_as_they_come(limited):
    assert [await limited(1, allowed=0) for _ in range(3)] == [(0, 1)] * 3


@pytest.mark.asyncio
async def test_a_cooldown_longer_than_a_call_may_wait_is_returned(limited):
    assert await limited(2, allowed=0, retry_after_seconds=3600) == (0, 2)


@pytest.mark.asyncio
async def test_only_calls_made_at_the_same_time_wait(limited):
    await limited(4, allowed=9)
    assert await limited(1, allowed=0) == (0, 1)


@pytest.mark.asyncio
async def test_a_call_asked_again_ends_with_the_wait(monkeypatch):
    from mcp_servers import _market

    monkeypatch.setattr(_market, "_LIMIT_MAX_WAIT_S", 0.2)
    monkeypatch.setattr(_market, "_LIMIT_PAUSES_S", (0.01,))
    server = _market.NormalizedMarketServer("probe")
    refusal = {"error": "rate_limited", "detail": "slow down"}
    asked = 0

    async def slow_the_second_time():
        nonlocal asked
        asked += 1
        await asyncio.sleep(0.01 if asked <= 2 else 60)
        return refusal

    async def batch():
        calls = (server._within_limit(slow_the_second_time) for _ in range(2))
        assert await asyncio.wait_for(asyncio.gather(*calls), 2) == [refusal, refusal]

    await batch()
    # The limit is known to stand, though the wait ended inside a call.
    asked = 0
    await batch()
    assert asked == 2


@pytest.mark.asyncio
async def test_a_refusals_own_wait_holds_though_another_call_got_through(monkeypatch):
    """One server can read from two vendors, each with a limit of its own."""
    from mcp_servers import _market

    monkeypatch.setattr(_market, "_LIMIT_MAX_WAIT_S", 0.5)
    monkeypatch.setattr(_market, "_LIMIT_PAUSES_S", (0.01,))
    server = _market.NormalizedMarketServer("probe")
    refusal = {"error": "rate_limited", "detail": "slow down"}
    asked = {"brief": 0, "long": 0}

    async def vendor(name, hint):
        asked[name] += 1
        await asyncio.sleep(0.01)
        if name == "brief" and asked[name] > 1:
            return {"data": []}
        return {**refusal, **hint}

    answers = await asyncio.gather(
        server._within_limit(lambda: vendor("brief", {})),
        server._within_limit(lambda: vendor("long", {"retry_after_seconds": 3600})),
    )
    assert answers == [{"data": []}, {**refusal, "retry_after_seconds": 3600}]
    assert asked == {"brief": 2, "long": 1}
