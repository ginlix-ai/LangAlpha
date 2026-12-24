"""Keep the exported market-data tool list in step with the servers.

A deployment may serve the four market-data servers over HTTP from another
implementation. ``mcp_servers/contract/market_data.tools.json`` is the surface
such a server publishes as its ``tools/list``, so the bundled skills and the
generated sandbox wrappers read the same names, arguments, docstrings and
output schemas on either path. This module never writes the file; regeneration
lives in ``scripts/utils/export_market_data_tools.py``.
"""

import ast
import asyncio
import importlib
import json
from pathlib import Path

EXPORT_PATH = (
    Path(__file__).resolve().parents[3]
    / "mcp_servers"
    / "contract"
    / "market_data.tools.json"
)

_SERVERS = {
    "fundamentals": "plugins.langalpha_market_data.fundamentals_mcp_server",
    "macro": "plugins.langalpha_market_data.macro_mcp_server",
    "options": "plugins.langalpha_market_data.options_mcp_server",
    "price_data": "plugins.langalpha_market_data.price_data_mcp_server",
}


def current_export() -> dict:
    """Each server's name and its tools exactly as ``tools/list`` sends them."""
    export = {}
    for key, module_name in _SERVERS.items():
        server = importlib.import_module(module_name).mcp
        tools = asyncio.run(server.list_tools())
        export[key] = {
            "name": server.name,
            "tools": [
                tool.model_dump(mode="json", by_alias=True, exclude_none=True)
                for tool in tools
            ],
        }
    return export


def render(export: dict) -> str:
    # No sort_keys: the order of an input schema's properties is the order of
    # the generated wrapper's parameters.
    return json.dumps(export, indent=2, ensure_ascii=False) + "\n"


def test_export_matches_servers():
    expected = render(current_export())
    actual = EXPORT_PATH.read_text(encoding="utf-8") if EXPORT_PATH.exists() else ""
    assert actual == expected, (
        f"{EXPORT_PATH.name} is stale. Regenerate it with "
        "`uv run python scripts/utils/export_market_data_tools.py` and commit it "
        "with the tool change."
    )


def test_compact_market_signatures_cover_the_export():
    from harness.agent.prompts.formatter import format_tool_summary
    from harness.config.core import MCPServerConfig
    from harness.core.mcp_schema import MCPToolInfo

    root = Path(__file__).resolve().parents[3]
    manifest = json.loads(
        (root / "plugins/langalpha_market_data/plugin.json").read_text()
    )
    servers = manifest["extensions"]["ai.langalpha"]["servers"]
    shapes = {
        "get_short_data": "{short_interest, short_volume}",
        "get_financial_statements": "list | {income_statement, balance_sheet, cash_flow}",
        "get_financial_ratios": "{key_metrics, ratios}",
        "get_growth_metrics": "{financial_growth, income_statement_growth}",
        "get_analyst_ratings": "{target_consensus, rating_counts, rating_actions, price_targets}",
        "get_insider_trades": "{trades, stats}",
        "get_dividends_and_splits": "{dividends, splits}",
        "get_ownership_breakdown": "record",
    }
    for name, server in json.loads(EXPORT_PATH.read_text()).items():
        config = MCPServerConfig(name=name, **servers[name])
        assert config.tool_exposure_mode == "compact"
        tools = [
            MCPToolInfo(t["name"], t["description"], t["inputSchema"], name, output_schema=t["outputSchema"])
            for t in server["tools"]
        ]
        roster = format_tool_summary(
            {name: [t.to_dict() for t in tools]}, server_configs={name: config}
        )
        assert roster.count("retry_after_seconds") == 1
        assert "retry only that item once" in roster
        signatures = [line[2:] for line in roster.splitlines() if line.startswith("- ")]
        for tool, signature in zip(tools, signatures, strict=True):
            signature, _, hint = signature.partition(" → ")
            assert hint == shapes.get(tool.name, "")
            fn = ast.parse(f"def {signature}: pass").body[0]
            assert fn.name == tool.name
            params = tool.get_parameters()
            assert roster.count("0.05 = 5%") == 1
            assert "output_version" not in roster
            assert [a.arg for a in fn.args.args] == list(params)
            assert [ast.literal_eval(v) for v in fn.args.defaults] == [
                p["default"] for p in params.values() if not p["required"]
            ]
            assert tool.description not in roster
        if name == "options":
            assert "get_options_snapshot(symbols: list[str])" in roster
            assert "contract_type=None" in roster
            assert "contract_type: call|put" in roster
            assert "interval: 1min|5min|15min|30min|1hour|4hour|1day|1week|1month" in roster
        if name == "fundamentals":
            assert "indicator: rsi|ema|sma|wma|adx|williams|dema|tema|standardDeviation" in roster
            assert roster.count("period: annual|quarter") == 1
            assert "interval: 1min|5min|15min|30min|1hour|4hour|1day" in roster
        if name == "price_data":
            assert roster.count("interval: 1min|5min|15min|30min|1hour|4hour|1day") == 1
            assert "asset_class: stock|commodity|crypto|forex" in roster
            assert (
                "get_asset_data.interval when asset_class=commodity|crypto|forex: "
                "1min|5min|1hour|1day"
            ) in roster
        if name == "macro":
            assert "indicator: e.g. GDP|CPI|unemploymentRate|federalFundsRate|inflationRate" in roster
