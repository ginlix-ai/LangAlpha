"""What finance adds to an agent."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ptc_agent.agent.parts import AgentPart, OutboxPublished, ToolSet

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from ptc_agent.agent.parts import (
        DirectToolBuild,
        ProvenanceExtractor,
        RowBuild,
        SkillBuild,
        ToolBuild,
    )
    from ptc_agent.agent.subagents.definition import SubagentDefinition
    from ptc_agent.core.sandbox.jobs.protocol import Outbox


def _tool_sets(build: ToolBuild) -> tuple[ToolSet, ...]:
    from src.tools.market_data.tool import (
        get_company_overview,
        get_daily_prices,
        get_market_overview,
        get_options_chain,
        get_quote,
        screen_stocks,
    )
    from src.tools.chart_annotation import CHART_LAYER_TOOLS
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
        ToolSet(
            name="chart_layers",
            tools=tuple(CHART_LAYER_TOOLS),
            free_of_computer=tuple(tool.name for tool in CHART_LAYER_TOOLS),
            # A drawing is part of the reply the user sees.
            main_only=True,
            skill="chart-annotation",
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


def _forwarded_artifacts() -> Mapping[str, tuple[str, ...]]:
    from src.server.models.chart_layer import CHART_LAYER_FORWARDED_KEYS

    # A layer a subagent's code published is already stored; an open chart
    # refetches it on the task lane's add, which names it without its body.
    return {"chart_layer": CHART_LAYER_FORWARDED_KEYS}


async def _job_outbox(outbox: Outbox, workspace_id: str | None) -> OutboxPublished:
    """The chart layers a job's code drew, stored and streamed."""
    # Lazy: a build with no server behind it, and every run that published
    # nothing, never loads the store.
    from src.tools.chart_annotation.layers import publish_outbox

    published = await publish_outbox(outbox, workspace_id)
    return OutboxPublished(
        text=published.text,
        artifact={"chart_layers": published.layers} if published.layers else {},
    )


def _direct_tool_guards(build: DirectToolBuild) -> tuple[Any, ...]:
    """The order gate, which writes each order call down as a durable attempt
    before anyone is asked and runs it only on that attempt's one grant. Its
    input is the turn's ledger. Without a ledger there is no gate, and no
    order runs at all, since the binder pins every order tool to the direct
    path."""
    if build.inputs is None:
        return ()
    from ptc_agent.agent.middleware.order_governance import OrderGovernanceMiddleware

    return (OrderGovernanceMiddleware(build.inputs, build.tools),)


def _withheld_skills(build: SkillBuild) -> Iterable[str]:
    """The order guide is read before a brokerage tool is used, and only the
    direct path binds one, so a build without an order tool has no use for
    it."""
    from ptc_agent.agent.middleware.order_governance import places_order

    if any(places_order(tool) for tool in build.direct_tools):
        return ()
    return ("order-execution",)


AGENT = AgentPart(
    name="finance",
    tool_sets=_tool_sets,
    row_writers=_row_writers,
    provenance_extractors=_provenance_extractors,
    subagents=_subagents,
    tool_words=_tool_words,
    forwarded_artifacts=_forwarded_artifacts,
    job_outbox=_job_outbox,
    direct_tool_guards=_direct_tool_guards,
    withheld_skills=_withheld_skills,
)
