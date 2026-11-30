"""What finance adds to an agent."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ptc_agent.agent.parts import AgentPart, ToolSet

if TYPE_CHECKING:
    from collections.abc import Mapping

    from ptc_agent.agent.parts import ProvenanceExtractor, RowBuild, ToolBuild
    from ptc_agent.agent.subagents.definition import SubagentDefinition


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
        # SEC filings; full text to data/sec/
        create_sec_filing_tool(build.filesystem_backend),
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


def _row_writers(build: RowBuild) -> tuple[Any, ...]:
    """The live price stamp of a watched list, written while its venue is
    open and not again while the last one for the same list is in view."""
    if not build.config.feature_enabled("market_watch"):
        return ()
    from ptc_agent.agent.middleware.market_watch import MarketWatchMiddleware

    return (MarketWatchMiddleware(guidance=build.guidance),)


def _provenance_extractors() -> Mapping[str, ProvenanceExtractor]:
    from src.packs.finance.provenance import EXTRACTORS

    return EXTRACTORS


def _subagents() -> tuple[SubagentDefinition, ...]:
    from src.packs.finance.subagents import SUBAGENTS

    return SUBAGENTS


def _tool_words() -> Mapping[str, str]:
    return {"market_data": "finance"}


AGENT = AgentPart(
    name="finance",
    tool_sets=_tool_sets,
    row_writers=_row_writers,
    provenance_extractors=_provenance_extractors,
    subagents=_subagents,
    tool_words=_tool_words,
)
