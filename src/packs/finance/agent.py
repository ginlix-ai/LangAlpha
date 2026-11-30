"""What finance adds to an agent."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ptc_agent.agent.parts import AgentPart, ToolSet

if TYPE_CHECKING:
    from ptc_agent.agent.parts import ToolBuild


def _tool_sets(build: ToolBuild) -> tuple[ToolSet, ...]:
    from src.tools.market_data.tool import (
        get_company_overview,
        get_daily_prices,
        get_market_overview,
        get_options_chain,
        get_quote,
        screen_stocks,
    )
    from src.tools.market_watch import watch_market
    from src.tools.sec.tool import create_sec_filing_tool

    market_data = (
        get_quote,  # Real-time quotes (cheap — price freshness)
        get_daily_prices,  # Stock OHLCV price data
        get_company_overview,  # Company investment analysis (includes real-time quote)
        get_market_overview,  # Single-day market snapshot (indices + US sectors)
        get_options_chain,  # Options contracts chain with snapshot pricing
        screen_stocks,  # Stock screener with filters
    )
    tools = [
        create_sec_filing_tool(build.filesystem_backend),  # SEC filings; full text to data/sec/
        *market_data,
    ]
    if build.config.feature_enabled("market_watch"):
        tools.append(watch_market)  # Market watch start/stop (live price injection)
    return (
        ToolSet(
            name="finance",
            tools=tuple(tools),
            # The filing tool writes into the workspace, so it waits.
            free_of_computer=(*(tool.name for tool in market_data), watch_market.name),
        ),
    )


AGENT = AgentPart(name="finance", tool_sets=_tool_sets)
