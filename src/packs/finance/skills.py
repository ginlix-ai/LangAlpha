"""Finance's built-in skills, each placed in the registry the model reads."""

from __future__ import annotations

from harness.agent.middleware.skills.registry import SkillDefinition
from harness.agent.parts import PlacedSkill

SKILLS: tuple[PlacedSkill, ...] = (
    PlacedSkill(
        SkillDefinition(
            name="onboarding",
            # Keep in sync with the `description:` in
            # plugins/langalpha_service/skills/onboarding/SKILL.md frontmatter.
            description="First run after the user saves their investing profile: import holdings and watchlists from the brokerage they connected or the screenshots they attached, then propose three first tasks (one on their portfolio or watchlist, one from their profile, one on today's market) and do the one they pick.",
            # Guidance-only: the agent saves what it learns to the profile files
            # under .agents/user/profile/, so the skill binds no tools of its own.
            # The web's kickoff names the action and may carry the day's market
            # brief as a directive. This loads alone: when the user picks the
            # health check, the body sends the agent to portfolio-diagnosis's
            # SKILL.md.
            skill_md_path="skills/onboarding/SKILL.md",
            hidden=True,
        ),
        after=None,
    ),
    PlacedSkill(
        SkillDefinition(
            name="chart-annotation",
            # Keep this text in sync with the `description:` in
            # plugins/langalpha_deliverables/skills/chart-annotation/SKILL.md
            # frontmatter, both are live (this one drives the agent's discovery; the
            # frontmatter drives the sandbox skill manifest), so they must not
            # drift.
            description=(
                "Drawing on the user's chart from Python with chartkit, as one "
                "chart layer per analysis (levels, lines, zones, indicators, "
                "channels, fibs, projections, trade setups). Also answering a "
                "comment the user leaves on a chart."
            ),
            switched_tools=("manage_chart_layers",),
            skill_md_path="skills/chart-annotation/SKILL.md",
            # Guidance-only: every chat in the app can open the chart a layer
            # lands on (MarketView's, or the chart tab a chat card opens), so the
            # main agent binds manage_chart_layers without loading this, and
            # drops it when this skill is switched off.
            # MarketView still injects it each turn, because its per-turn
            # instruction carries the active chart's symbol and timeframe.
            command="chart-annotation",
        ),
        after=None,
        # The chart guide covers annotation tools that only the main agent
        # binds.
        subagents=False,
    ),
    PlacedSkill(
        SkillDefinition(
            name="market-watch",
            # Keep in sync with the `description:` in
            # plugins/langalpha_research/skills/market-watch/SKILL.md
            # frontmatter (this drives the agent's discovery; the frontmatter drives the
            # sandbox skill manifest).
            description=(
                "Track live prices for the tickers central to the current task. "
                "Registers symbols for an ambient real-time price feed, keeps "
                "analysis current with the newest quotes, and re-checks staleness "
                "before stating prices."
            ),
            # Guidance-only skill: the watch_market tool (subsystem c) and the
            # <market-watch> stamping middleware (subsystem b) are registered
            # whenever the market_watch feature resolves enabled. This skill
            # just tells the agent how to use them. Activated by the frontend
            # Watch toggle via additional_context.
            skill_md_path="skills/market-watch/SKILL.md",
            command="market-watch",
            feature="market_watch",
            requires=("research-conventions",),
        ),
        after=None,
    ),
    PlacedSkill(
        SkillDefinition(
            name="research-conventions",
            # Keep in sync with the `description:` in
            # plugins/langalpha_research/skills/research-conventions/SKILL.md
            # frontmatter (this drives the agent's discovery; the frontmatter drives the
            # sandbox skill manifest).
            description=(
                "The evidence, judgement, intake and market-data rules every "
                "research deliverable follows. Read before the first deliverable "
                "of a research task; when a number has no source; when two "
                "sources disagree; when a figure may be stale; when deciding what "
                "to ask the user; before any valuation, thesis or recommendation."
            ),
            # No `command`: the shared layer is read by the research skills that
            # point into it, never invoked as a slash command of its own.
            skill_md_path="skills/research-conventions/SKILL.md",
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="comps-analysis",
            description="Comparable company analysis: peer set, operating metrics, valuation multiples, statistics and an implied value. Triggers on comps, trading comparables, how does it trade against peers, peer benchmarking, what multiple should it get.",
            skill_md_path="skills/comps-analysis/SKILL.md",
            command="comps-analysis",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="dcf-model",
            description="Build a DCF valuation in Excel: FCF projections, WACC, terminal value, scenarios, sensitivity grids, reverse DCF. Triggers on build a DCF, what is it worth, intrinsic value, fair value, price target from cash flows.",
            skill_md_path="skills/dcf-model/SKILL.md",
            command="dcf-model",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="earnings-preview",
            description="Pre-print setup for a company about to report: the expectation bar, EPS-quality watch, call questions, scenarios and the reaction framework. Triggers on earnings preview, what to watch for [company] earnings, pre-earnings setup, preview Q[N].",
            skill_md_path="skills/earnings-preview/SKILL.md",
            command="earnings-preview",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="company-profile",
            description="One-page company profile slide, four quadrants of overview, financial summary, share price chart and key facts. Also the compact profile paragraph when it has to sit inside a memo, a deck or a chat reply. Triggers on one-page profile, tear sheet, company snapshot, profile slide, quick profile of [company].",
            skill_md_path="skills/company-profile/SKILL.md",
            command="company-profile",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="idea-generation",
            description="Find long and short candidates across a universe when no name is on the table yet: mandate, universe validation, archetype screens, thematic sweep, triage, idea cards, idea log. Triggers on idea generation, stock screen, find ideas, what looks interesting, screen for, new ideas, pitch me something.",
            skill_md_path="skills/idea-generation/SKILL.md",
            command="idea-generation",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="check-model",
            description="Audit a model somebody already built, and report on it without editing it: structure, formulas, integrity identities, source tie-out and reasonableness, ending in a routed issue log. Triggers on check my formulas, QA this spreadsheet, audit model, model review, something is off in my model, why does my balance sheet not balance.",
            skill_md_path="skills/check-model/SKILL.md",
            command="check-model",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="morning-note",
            description="Daily research briefing on overnight news, pre-market movers, earnings and macro events. Triggers on morning note, morning meeting, what happened overnight, morning call prep, daily note, trade idea for the open.",
            skill_md_path="skills/morning-note/SKILL.md",
            command="morning-note",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="catalyst-calendar",
            description="Dated events ranked by what they can change: earnings, regulatory decisions, flow events, macro releases, with prep owners and a weekly preview. Triggers on catalyst calendar, upcoming events, what is coming up, earnings calendar, event calendar, catalyst tracker, what should I prepare for.",
            skill_md_path="skills/catalyst-calendar/SKILL.md",
            command="catalyst-calendar",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="check-deck",
            description="QC an investment deck (a .pptx) before it circulates: number consistency, chart and narrative alignment, source coverage, language, then a circulation verdict. Triggers on check this deck, deck QC, review my presentation, is this ready to send, proofread the pitch book.",
            skill_md_path="skills/check-deck/SKILL.md",
            command="check-deck",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="thesis-tracker",
            description="Keep a live thesis honest: pillar status, evidence ledger, monitoring triggers, drift detection. Triggers on thesis tracker, thesis update, is the thesis still intact, post-earnings thesis check, portfolio thesis review, re-underwrite.",
            skill_md_path="skills/thesis-tracker/SKILL.md",
            command="thesis-tracker",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="portfolio-diagnosis",
            # Keep in sync with the `description:` in
            # plugins/langalpha_research/skills/portfolio-diagnosis/SKILL.md
            # frontmatter (locked by a unit test).
            description=(
                "Health check of the user's own portfolio against their investing "
                "profile: concentration, exposure by sector, region and asset "
                "class, cash, currency mix, and risk fit (volatility, beta, "
                "drawdown), ending in a few next steps. Triggers on diagnose my "
                "portfolio, portfolio review, portfolio health check, am I too "
                "concentrated, how risky is my portfolio."
            ),
            skill_md_path="skills/portfolio-diagnosis/SKILL.md",
            # The figures come from one execute_code call. Onboarding reads it by
            # path for the health check; the command reaches it any time after.
            command="portfolio-diagnosis",
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="model-update",
            description="Refresh an existing financial model after a print, a guidance change, a consensus move, a filing, a KPI release or a capital-structure change. Triggers on update the model, roll it forward, the new quarter is out, revise estimates, refresh the price target.",
            skill_md_path="skills/model-update/SKILL.md",
            command="model-update",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="impact-analysis",
            description="Translate a macro, policy, rate, commodity, geopolitical or industry shock into equity exposure through a named transmission channel. Triggers on what does X mean for, impact of, exposure to, who benefits from, tariff, rate cut, oil shock, new regulation.",
            skill_md_path="skills/impact-analysis/SKILL.md",
            command="impact-analysis",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="trade-pitch",
            description="Turn finished analysis on one named security into a position: variant view, falsifiable evidence, scenario tree, expression, risk and monitoring. Triggers on pitch this name, should I buy, a long idea or short idea on a named stock, position, trade recommendation, risk reward.",
            skill_md_path="skills/trade-pitch/SKILL.md",
            command="trade-pitch",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="order-execution",
            # Keep in sync with the `description:` in
            # plugins/langalpha_service/skills/order-execution/SKILL.md
            # frontmatter (locked by a unit test). Guidance only: agent.py drops it
            # from any build that binds no brokerage order tool.
            description=(
                "Read before placing, changing or cancelling an order through a "
                "brokerage tool. The rules every order follows, the defaults the "
                "user's own order preferences replace, the wakeups and tools that "
                "follow an order, and where to save how the user likes orders placed."
            ),
            skill_md_path="skills/order-execution/SKILL.md",
        ),
        after="xlsx",
        # The order guide covers brokerage tools that only the main agent
        # binds directly.
        subagents=False,
    ),
    PlacedSkill(
        SkillDefinition(
            name="3-statements",
            description="Build or repair an integrated three-statement model: linked IS, BS and CF, supporting schedules, scenarios and a Checks sheet. Triggers on three-statement model, build me a model, link the statements, populate this template, make my balance sheet balance.",
            skill_md_path="skills/3-statements/SKILL.md",
            command="3-statement-model",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="earnings-analysis",
            description="Post-print earnings update for a covered name: beat/miss decomposition, EPS quality, transcript debate map, estimate revisions, thesis impact. Also the call-only ask that wants the transcript Q&A and the debate map alone. Triggers on earnings update, post-earnings report, analyze quarterly results, Q[N] update, what management said on the call.",
            skill_md_path="skills/earnings-analysis/SKILL.md",
            command="earnings-analysis",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="sector-overview",
            description="Sector and industry landscape report, built on the sector's own archetypes, metrics and valuation lenses. Triggers on sector overview, industry landscape, industry primer, sector deep dive, market map.",
            skill_md_path="skills/sector-overview/SKILL.md",
            command="sector-overview",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="competitive-analysis",
            description="Competitive landscape analysis: positioning, scorecards, moat assessment, market share trends. Triggers on competitive analysis, competitive landscape, competitor benchmarking, moat assessment, market share, who are the competitors.",
            skill_md_path="skills/competitive-analysis/SKILL.md",
            command="competitive-analysis",
            requires=("research-conventions",),
        ),
        after="xlsx",
    ),
    PlacedSkill(
        SkillDefinition(
            name="dashboard-page",
            description="The user's own LangAlpha Dashboard: build or change the page they see when they open LangAlpha, with live market data and custom data refreshed on a schedule",
            skill_md_path="skills/dashboard-page/SKILL.md",
            command="dashboard",
        ),
        after="interactive-dashboard",
        # Its apps read the LangAlpha kit from this skill's references.
        needed_by=("interactive-dashboard",),
    ),
    PlacedSkill(
        SkillDefinition(
            name="initiating-coverage",
            description="First-time coverage of a company, or a refresh of coverage already published, run one task per request by default: company research, financial model, valuation, charts, then a 30 to 50 page report with a model. Triggers on initiation report, initiate coverage, initiating coverage, full equity research report, refresh the initiation.",
            skill_md_path="skills/initiating-coverage/SKILL.md",
            command="initiating-coverage",
            requires=("research-conventions",),
        ),
        after="interactive-dashboard",
    ),
    PlacedSkill(
        SkillDefinition(
            name="trade-plan",
            description="Short-horizon trade plan on one instrument (stock, index, FX pair, commodity, crypto) for the next day to few weeks: bias and timing, a review of the last plan, a setup table with entries, stops, targets and windows, book rules, the event calendar mapped to actions, and what changes the view. Triggers on trading ideas this week, trade setups, levels to trade, weekly plan, how to trade X this week, swing trade, entries and stops.",
            skill_md_path="skills/trade-plan/SKILL.md",
            command="trade-plan",
            requires=("research-conventions",),
        ),
        # Last, after the agent's own skills: the list is part of the cached
        # prompt, and an entry at its end leaves every one before it in place.
        after="ui-design",
    ),
)
