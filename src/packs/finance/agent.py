"""What finance adds to an agent."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from harness.agent.parts import AgentPart, OutboxPublished, ToolSet

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from collections.abc import Callable

    from harness.agent.parts import (
        DirectToolBuild,
        JobOutbox,
        PlacedSkill,
        ProfilePart,
        PromptBuild,
        ProvenanceExtractor,
        RowBuild,
        SkillBuild,
        ToolBuild,
        TurnCalendar,
    )
    from harness.agent.subagents.definition import SubagentDefinition
    from harness.core.sandbox.jobs.protocol import Outbox
    from src.config.features import PlacedFeature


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
    if build.feature_enabled("market_watch"):
        tools.append(watch_market)  # Market watch start/stop (live price injection)
    return (
        ToolSet(
            name="finance",
            tools=tuple(tools),
            # The filing tool writes into the workspace, so it waits.
            free_of_computer=(*(tool.name for tool in market_data), watch_market.name),
            saves_nothing=tuple(tool.name for tool in market_data),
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
    open and not again while the last one for the same list is in view: on
    a main agent that binds the market tools, which start the watch."""
    if not build.feature_enabled("market_watch") or "finance" not in build.tool_sets:
        return ()
    from src.packs.finance.market_watch import MarketWatchMiddleware

    return (MarketWatchMiddleware(guidance=build.guidance),)


def _provenance_extractors() -> Mapping[str, ProvenanceExtractor]:
    from src.packs.finance.provenance import EXTRACTORS

    return EXTRACTORS


def _subagents() -> tuple[SubagentDefinition, ...]:
    from src.packs.finance.subagents import SUBAGENTS

    return SUBAGENTS


def _tool_words() -> Mapping[str, str]:
    return {"market_data": "finance"}


def _is_brokerage(url: str | None) -> bool:
    from src.server.services.brokerage_capabilities import vendor_for_url

    return vendor_for_url(url) is not None


def _server_classes() -> Mapping[str, Callable[[str | None], bool]]:
    """A brokerage connection, which a subagent's ``brokerages`` switch
    allows apart from its other connectors."""
    return {"brokerages": _is_brokerage}


def _forwarded_artifacts() -> Mapping[str, tuple[str, ...]]:
    from src.server.models.chart_layer import CHART_LAYER_FORWARDED_KEYS

    # A layer a subagent's code published is already stored; an open chart
    # refetches it on the task lane's add, which names it without its body.
    return {"chart_layer": CHART_LAYER_FORWARDED_KEYS}


async def _publish_layers(outbox: Outbox, workspace_id: str | None) -> OutboxPublished:
    """The chart layers a job's code drew, stored and streamed."""
    # Lazy: a build with no server behind it, and every run that published
    # nothing, never loads the store.
    from src.tools.chart_annotation.layers import publish_outbox

    published = await publish_outbox(outbox, workspace_id)
    return OutboxPublished(
        text=published.text,
        artifact={"chart_layers": published.layers} if published.layers else {},
    )


def _job_outbox() -> Mapping[str, JobOutbox]:
    """The layers ``chartkit``'s ``Chart.publish`` writes."""
    from chartkit.protocol import OUTBOX_KIND

    return {OUTBOX_KIND: _publish_layers}


def _direct_tool_guards(build: DirectToolBuild) -> tuple[Any, ...]:
    """The order gate, which writes each order call down as a durable attempt
    before anyone is asked and runs it only on that attempt's one grant. Its
    input is the turn's ledger. Beside it, the gate that proposes trading
    plans, at every level: a card waits in the gate's own node, and the user
    may change their level before they answer it. Without a ledger there is no
    gate, and no order runs at all, since the binder pins every order tool to
    the direct path."""
    if build.inputs is None:
        return ()
    from src.packs.finance.order_governance import OrderGovernanceMiddleware
    from src.packs.finance.trading_plan_gate import TradingPlanGate

    return (
        OrderGovernanceMiddleware(build.inputs, build.tools),
        # After it, so its model hook runs first: an order sent beside the
        # plan it relies on is judged once the plan is answered.
        TradingPlanGate(build.tools, **build.inputs.ids),
    )


def _skills() -> tuple[PlacedSkill, ...]:
    from src.packs.finance.skills import SKILLS

    return SKILLS


def _withheld_skills(build: SkillBuild) -> Iterable[str]:
    """The order guide is read before a brokerage tool is used, and only the
    direct path binds one, so a build without an order tool has no use for
    it."""
    from src.packs.finance.order_governance import places_order

    withheld = []
    if not any(places_order(tool) for tool in build.direct_tools):
        withheld.append("order-execution")
    return withheld


_PROMPTS = Path(__file__).parent / "prompts"


def _prompt_defaults() -> Mapping[str, Any]:
    return {
        # What the agent does, after the product's sentence on the prompt's
        # first line, so it opens with its own space.
        "agent_focus": (
            " You are an investment research agent specializing in financial"
            " analysis, market research, and trading strategy. You help users"
            " with equity research, portfolio analysis, SEC filings, economic"
            " data, and data-driven investment decisions \u2014 producing"
            " professional reports, visualizations, and quantitative models."
        ),
        # The investor's words inside the memory section's sentences, keyed by
        # the place in `components/memory.md.j2` that reads each one.
        "memory_terms": {
            "who": "who the user is as an investor",
            "user_tier": "Investor profile",
            "workspace_tier": "background on the thesis, facts about a ticker, source quirks",
            "user_type": (
                "Who the investor is: role, goals, time horizon, risk tolerance,"
                " style, sectors and benchmarks they care about, professional context"
            ),
            "project_type": "facts about a ticker, how a source behaves",
            "person": "the investor",
            "project_moment": "the evidence behind the thesis or a flaw in a source",
            "stale_facts": " — especially prices, holdings, or thesis state —",
        },
        # The same for the paragraphs `components/agent_preferences.md.j2`
        # selects from the user's answer preferences.
        "preference_terms": {
            "asked_work": "a valuation or a report",
            "question": "a market or investing question",
            "updates": (
                "a morning briefing, a weekly portfolio review or price alerts on what they hold"
            ),
            "alert": (
                " on what they hold, such as a price alert on a sharp move or a one-time"
                " run ahead of an earnings date,"
            ),
        },
        # And for the Chief of Staff's role section, `components/chief_of_staff.md.j2`;
        # its examples table is the `chief_of_staff.examples` slot.
        "chief_of_staff_terms": {
            "quick": (
                "quick facts, prices and news, a quick read such as whether a stock looks expensive"
            ),
            "complex_work": (
                "a valuation such as a DCF, a financial model, a screen or a backtest,"
                " a multi-step research report"
            ),
            "offer": "I can have your NVDA analyst run a full valuation. Want that?",
            "skill_example": ", such as `dcf-model`,",
            "workspace": "NVDA",
            "task": "dcf",
            "home_task": "nvda_amd",
            "subject": "ticker or topic",
        },
        # Set at runtime: an order tool is bound and its skill is on.
        "order_skill": False,
        # Market watch (live price injection). Gates the watch_market row in
        # tool_guide. Agent render overrides with the config.yaml master switch.
        "market_watch_enabled": True,
        # Tool-tier gate for tool_guide. The main agent binds the set, so the
        # default matches it; the subagent compiler passes the real per-agent
        # value because a subagent that cannot call a tool must not be taught to.
        "finance_enabled": True,
        # Gates the chart-layer line in the main agent's visualizations section.
        # The agent builds pass false when the chart-annotation skill is off, and
        # the subagent compiler always does: only the main agent binds the tools.
        "chart_annotation_enabled": True,
    }


def _prompt_vars(build: PromptBuild) -> Mapping[str, Any]:
    # Each agent's prompt follows its binding: one without the finance set
    # (a subagent that names none, a main agent whose ceiling takes it off)
    # is taught none of its tools. The order and chart layer tools bind on
    # the main agent only, and there the skills are read after the parts
    # withheld theirs: the order guide's line goes with a build that binds an
    # order tool, and the chart-annotation switch, which no longer gates the
    # tools' set, still takes the line naming them.
    finance = "finance" in build.tool_sets
    return {
        "market_watch_enabled": build.feature_enabled("market_watch") and finance,
        "finance_enabled": finance,
        "order_skill": build.main_agent and "order-execution" in build.skills,
        "chart_annotation_enabled": build.main_agent and "chart-annotation" in build.skills,
    }


def _prompt_templates() -> Path:
    return _PROMPTS


def _prompt_sources() -> Iterable[Path]:
    here = Path(__file__).parent
    return (*_PROMPTS.rglob("*.j2"), here / "subagents.py", here / "agent.py")


def _turn_calendar() -> TurnCalendar:
    """The market clock, so a turn row names the user's market session and
    the sessions closed since the last turn."""
    from src.packs.finance.market_clock import TURN_CALENDAR

    return TURN_CALENDAR


def _profile() -> ProfilePart:
    """The investment profile, the trading rule and the counts of the
    user's portfolio, watchlists and preferences."""
    from src.packs.finance.profile import PROFILE

    return PROFILE


async def _user_data_counts(user_id: str) -> Mapping[str, Any]:
    from src.packs.finance.profile import read_user_data_counts

    return await read_user_data_counts(user_id)


def _features() -> tuple[PlacedFeature, ...]:
    from src.packs.finance.features import features

    return features()


def _bundles() -> tuple[str, ...]:
    """The market-data servers and the research skills. Finance's skills in
    the deliverables and service bundles are named by ``_skills``."""
    return ("langalpha-market-data", "yfinance", "langalpha-research")


def _sandbox_env() -> dict[str, str | None]:
    from src.packs.finance.edgar_identity import sandbox_edgar_identity

    daily, intraday = _sandbox_bars_markets()
    return {
        "EDGAR_IDENTITY": sandbox_edgar_identity(),
        "LANGALPHA_DATA_BARS_DAILY_MARKETS": daily,
        "LANGALPHA_DATA_BARS_INTRADAY_MARKETS": intraday,
    }


def _sandbox_bars_markets() -> tuple[str | None, str | None]:
    """The markets the sandbox price tool reads daily and intraday bars of
    from the protocol bars route: where the market_data chain reads them from
    langalpha-data-bars first, so the sandbox and the backend send a listing
    to the same source. The server's own value for either, when set, wins,
    and set empty it names no markets. The price tool reads us and cn on its
    other paths whatever is set."""
    import os

    from src.data_client.registry import protocol_bars_markets

    daily, intraday = (
        os.environ.get(f"LANGALPHA_DATA_BARS_{c}_MARKETS") for c in ("DAILY", "INTRADAY")
    )
    if daily is None or intraday is None:
        derived = protocol_bars_markets()
        if daily is None:
            daily = ",".join(sorted(derived["daily"]))
        if intraday is None:
            intraday = ",".join(sorted(derived["intraday"]))
    return daily.strip() or None, intraday.strip() or None


AGENT = AgentPart(
    name="finance",
    tool_sets=_tool_sets,
    row_writers=_row_writers,
    provenance_extractors=_provenance_extractors,
    subagents=_subagents,
    tool_words=_tool_words,
    server_classes=_server_classes,
    forwarded_artifacts=_forwarded_artifacts,
    job_outbox=_job_outbox,
    direct_tool_guards=_direct_tool_guards,
    skills=_skills,
    withheld_skills=_withheld_skills,
    prompt_defaults=_prompt_defaults,
    prompt_vars=_prompt_vars,
    prompt_templates=_prompt_templates,
    prompt_sources=_prompt_sources,
    turn_calendar=_turn_calendar,
    profile=_profile,
    user_data_counts=_user_data_counts,
    bundles=_bundles,
    features=_features,
    sandbox_env=_sandbox_env,
)
