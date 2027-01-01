"""What a pack adds to an agent, and what an agent is without one."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel

from harness.agent import parts
from langchain.agents.middleware import AgentMiddleware

from harness.agent.context_stack import build_context_middleware
from harness.agent.graph import fetch_user_data_counts
from harness.agent.middleware.background_subagent.token_forwarder import (
    forwarded_artifacts,
)
from harness.agent.middleware.provenance import ProvenanceMiddleware
from harness.agent.middleware.runtime_context import TurnContext, render_template
from harness.agent.middleware.runtime_context.clock import turn_calendar
from harness.agent.middleware.runtime_context.profile import (
    ProfileSnapshot,
    render_user_profile,
    turn_keys,
)
from harness.agent.middleware.skills.registry import (
    SkillDefinition,
    builtin_skills,
    subagent_withheld_skills,
)
from harness.agent.parts import (
    AFTER_PLAN,
    BEFORE_PLAN,
    LAST,
    LEAD,
    AgentPart,
    OutboxPublished,
    PlacedSkill,
    PromptBuild,
    ToolSet,
)
from harness.agent.prompts import get_loader, part_prompt_vars
from harness.agent.prompts.release import source_digest
from harness.agent.subagents import SubagentRegistry, builtin_subagents
from harness.agent.subagents.assembly import subagent_compiler
from harness.agent.subagents.builtins import absent_subagents
from harness.agent.subagents.compiler import subagent_template_vars
from harness.agent.subagents.definition import SubagentDefinition
from harness.agent.subagents.tool_sets import tool_set_order, tool_word_sets
from harness.agent.tools.command_handoff import _published
from harness.core.sandbox.jobs.protocol import Outbox
from src.packs import TurnIds, agent_parts, turn_inputs
from src.packs.finance.agent import AGENT as FINANCE
from src.packs.finance.profile import TRADING_KEYS
from src.server.agent_runtime.part import RUNTIME
from tests.unit.llms.test_request_lock import _graph_build_of

#: What the session's finance pack adds to the agent, asserted only where it runs.
finance = pytest.mark.pack("finance")

MARKET_DATA = [
    "get_quote",
    "get_daily_prices",
    "get_company_overview",
    "get_market_overview",
    "get_options_chain",
    "screen_stocks",
]

# The default main agent's tools with finance installed, in the order the
# model reads them.
DEFAULT_TOOLS = [
    "ExecuteCode",
    "Bash",
    "GetPreviewUrl",
    "ShowWidget",
    "Read",
    "Write",
    "Edit",
    "Glob",
    "Grep",
    "WebSearch",
    "WebFetch",
    "get_sec_filing",
    "get_quote",
    "get_daily_prices",
    "get_company_overview",
    "get_market_overview",
    "get_options_chain",
    "screen_stocks",
    "TaskOutput",
    "AskUserQuestion",
    "RunWorkflow",
    "manage_chart_layers",
    "send_message",
    "schedule_wakeup",
    "UpdatePlan",
    "reply_to_comment",
    "ThreadStatus",
    "message_agent",
]

#: The ones a turn that saves nothing still binds.
SAVES_NOTHING_TOOLS = [
    "Read", "Glob", "Grep", "WebSearch", "WebFetch", *MARKET_DATA, "send_message", "UpdatePlan",
]

# The main agent's middleware in a build with an order tool, a ledger and
# market watch on, in the order a call passes through it.
ORDER_BUILD_MIDDLEWARE = [
    "FrozenPromptMiddleware",
    "TimeUpToolStopMiddleware",
    "UnfinishedCallMiddleware",
    "LargeResultEvictionMiddleware",
    "SubAgentMiddleware",
    "TurnEndGuardMiddleware",
    "PlanCloseOutMiddleware",
    "CreditGateMiddleware",
    "RepeatCallGuardMiddleware",
    "ComputerUnreachableStopMiddleware",
    "ToolArgumentParsingMiddleware",
    "ComputerArgumentGuardMiddleware",
    "ProtectedPathMiddleware",
    "CodeValidationMiddleware",
    "ToolErrorHandlingMiddleware",
    "LeakDetectionMiddleware",
    "ToolResultNormalizationMiddleware",
    "AssetGateMiddleware",
    "FileOperationMiddleware",
    "ProvenanceMiddleware",
    "SkillsMiddleware",
    "SteeringMiddleware",
    "CommentGuidanceMiddleware",
    "OrderGovernanceMiddleware",
    "TradingPlanGate",
    "DirectMcpPolicyMiddleware",
    "BackgroundSubagentMiddleware",
    "AskUserMiddleware",
    "PlanStateMiddleware",
    "StreamHeartbeatMiddleware",
    "CompactionMiddleware",
    "ModelResilienceMiddleware",
    "MultimodalStripMiddleware",
    "MultimodalMiddleware",
    "AnthropicPromptCachingMiddleware",
    "SystemPromptCacheMiddleware",
    "ToolSurfaceMiddleware",
    "EmptyToolCallRetryMiddleware",
    "PatchToolCallsMiddleware",
    "TurnContextMiddleware",
    "BaselineContextMiddleware",
    "FileMountNoticeMiddleware",
    "NotesDueMiddleware",
    "MarketWatchMiddleware",
    "RowCarrierMiddleware",
    "SystemPinMiddleware",
    "ReasoningCompatibilityMiddleware",
]


def _tools() -> list[str]:
    return _graph_build_of("deepseek-flash", GenericFakeChatModel(messages=iter([])))[
        "tools"
    ]


def test_an_agent_with_no_pack_installed_has_none_of_finances_tools(installing):
    installing((RUNTIME,))

    tools = _tools()

    assert not {"get_sec_filing", *MARKET_DATA} & set(tools)
    assert {"ExecuteCode", "Bash", "WebSearch"} <= set(tools)


def test_the_tests_build_the_agent_with_the_server_and_the_configured_packs():
    assert parts.installed() == (RUNTIME, *agent_parts())


@finance
def test_the_tests_build_the_agent_with_finances_tools():
    assert [part.name for part in parts.installed()] == ["runtime", "finance"]
    assert {"get_sec_filing", *MARKET_DATA} <= set(_tools())


def test_a_part_cannot_take_the_name_of_one_of_the_agents_own_tool_sets():
    with pytest.raises(ValueError, match="bash"):
        subagent_compiler(
            MagicMock(),
            sandbox=MagicMock(),
            mcp_registry=MagicMock(),
            execute_code=MagicMock(),
            bash=MagicMock(),
            filesystem=[],
            web=[],
            added={"bash": []},
            search_tool=MagicMock(),
            sandbox_tools=MagicMock(),
            turn_context=None,
            user_profile=None,
            user_data_counts=None,
            current_time="",
            thread_id="",
            project=None,
            sources=None,
            skills=MagicMock(),
            skill_registry={},
            scratchpad=None,
        )


def test_a_refused_install_leaves_the_parts_installed_before(installing):
    installing((FINANCE,))
    clash = AgentPart(name="probe", forwarded_artifacts=lambda: {"chart_layer": ()})

    with pytest.raises(ValueError, match="'probe'.*'chart_layer'.*'finance'"):
        installing((FINANCE, clash))

    assert parts.installed() == (FINANCE,)
    assert set(forwarded_artifacts()) == {"file_operation", "chart_layer"}


class _ProbeRows(AgentMiddleware):
    """A row writer made up for the test."""


def test_a_parts_row_writers_follow_every_row_writer_of_the_agents_own(installing):
    """So a row of theirs lands after the turn's anchor, and before the
    carrier composes the rows into the request."""
    installing((AgentPart(name="probe", row_writers=lambda build: (_ProbeRows(),)),))

    middleware = _graph_build_of(
        "deepseek-flash", GenericFakeChatModel(messages=iter([]))
    )["middleware"]

    at = middleware.index("_ProbeRows")
    own = [
        middleware.index(name)
        for name in (
            "TurnContextMiddleware",
            "BaselineContextMiddleware",
            "FileMountNoticeMiddleware",
        )
    ]
    assert max(own) < at < middleware.index("RowCarrierMiddleware")


def test_with_no_part_installed_provenance_reads_only_its_own_tools(installing):
    installing(())

    extractors = ProvenanceMiddleware()._extractors

    assert not {"get_sec_filing", "get_quote"} & set(extractors)
    assert {"WebSearch", "WebFetch", "Read", "Grep", "ExecuteCode", "Bash"} <= set(
        extractors
    )


def test_finance_reads_the_sources_of_exactly_its_data_tools(installing):
    installing(())
    own = set(ProvenanceMiddleware()._extractors)
    installing((FINANCE,))

    assert set(ProvenanceMiddleware()._extractors) - own == {
        "get_sec_filing",
        *MARKET_DATA,
        "get_market_movers",
    }


def test_a_part_cannot_replace_one_of_provenances_own_extractors(installing):
    installing(
        (AgentPart(name="probe", provenance_extractors=lambda: {"Read": print}),)
    )

    with pytest.raises(ValueError, match="'probe'.*'Read'.*the agent"):
        ProvenanceMiddleware()


def _orders() -> tuple[list[str], list[str], list[str]]:
    return list(builtin_subagents()), list(tool_word_sets()), list(tool_set_order())


@finance
def test_finances_subagents_and_tool_words_sit_where_they_always_have():
    """The roster's order reaches the main agent, and the set order is the
    order general-purpose's tools reach its model."""
    assert _orders() == (
        [
            "research",
            "general-purpose",
            "data-prep",
            "equity-analyst",
            "report-builder",
        ],
        ["web", "market_data", "code", "shell"],
        ["execute_code", "filesystem", "bash", "finance", "web_search"],
    )
    assert builtin_subagents()["general-purpose"].tools == [
        "execute_code",
        "filesystem",
        "bash",
        "finance",
        "web_search",
    ]


def test_with_no_part_installed_the_subagents_are_the_agents_own(installing):
    installing(())

    assert _orders() == (
        ["research", "general-purpose", "report-builder"],
        ["web", "code", "shell"],
        ["execute_code", "filesystem", "bash", "web_search"],
    )
    assert "finance" not in builtin_subagents()["general-purpose"].tools
    assert not {"data-prep", "equity-analyst"} & set(SubagentRegistry().list_all())


@finance
def test_finances_subagents_are_the_ones_its_pack_defines():
    from src.packs.finance.subagents import SUBAGENTS

    assert [builtin_subagents()[d.name] for d in SUBAGENTS] == list(SUBAGENTS)
    # New analysis is the workspace's own, so the Chief of Staff never gets it.
    assert builtin_subagents()["equity-analyst"].roles == {"analyst"}


def _probe_subagent(name: str) -> SubagentDefinition:
    return SubagentDefinition(name=name, description="probe")


@pytest.mark.parametrize(
    ("taken", "name"),
    [
        # A built-in of the agent's own.
        ((), "research"),
        # Another part's.
        ((FINANCE,), "data-prep"),
    ],
)
def test_a_part_cannot_take_a_built_in_subagents_name(installing, taken, name):
    probe = AgentPart(name="probe", subagents=lambda: (_probe_subagent(name),))

    with pytest.raises(ValueError, match=f"'probe'.*'{name}'"):
        installing((*taken, probe))


@pytest.mark.parametrize(
    ("taken", "words", "named"),
    [
        ((), {"shell": "probe"}, "'shell'"),
        ((FINANCE,), {"market_data": "probe"}, "'market_data'"),
        ((), {"probe": "bash"}, "'bash'"),
        ((), {"probe": "filesystem"}, "'filesystem'"),
        ((FINANCE,), {"probe": "finance"}, "'finance'"),
    ],
)
def test_a_part_cannot_take_a_tool_word_or_set_already_named(
    installing, taken, words, named
):
    with pytest.raises(ValueError, match=f"'probe'.*{named}"):
        installing((*taken, AgentPart(name="probe", tool_words=lambda: words)))


AGENTS_OWN_SKILLS = [
    "run-workflow",
    "langalpha-doc",
    "knowledge-base",
    "pdf",
    "docx",
    "pptx",
    "xlsx",
    "inline-widget",
    "interactive-dashboard",
    "web-scraping",
    "browser",
    "html-report",
    "ui-design",
    "data-catalog",
    "alt-data",
]


@finance
def test_finances_skills_sit_where_the_model_has_always_read_them():
    assert list(builtin_skills()) == [
        "onboarding",
        "chart-annotation",
        "chart-layout",
        "market-watch",
        "run-workflow",
        "langalpha-doc",
        "knowledge-base",
        "org-catalog",
        "org-admin",
        "pdf",
        "docx",
        "pptx",
        "xlsx",
        "research-conventions",
        "comps-analysis",
        "dcf-model",
        "earnings-preview",
        "company-profile",
        "idea-generation",
        "check-model",
        "morning-note",
        "catalyst-calendar",
        "check-deck",
        "thesis-tracker",
        "portfolio-diagnosis",
        "model-update",
        "impact-analysis",
        "trade-pitch",
        "order-execution",
        "3-statements",
        "earnings-analysis",
        "sector-overview",
        "competitive-analysis",
        "inline-widget",
        "interactive-dashboard",
        "dashboard-page",
        "initiating-coverage",
        "web-scraping",
        "browser",
        "html-report",
        "ui-design",
        "data-catalog",
        "alt-data",
    ]
    assert subagent_withheld_skills() == {
        "chart-annotation",
        "chart-layout",
        "order-execution",
    }


def test_with_no_part_installed_the_skills_are_the_agents_own(installing):
    installing(())

    assert list(builtin_skills()) == AGENTS_OWN_SKILLS
    assert subagent_withheld_skills() == frozenset()


def test_the_servers_own_part_places_the_catalog_skills_after_the_knowledge_base(installing):
    """Server product features, so the server's part gives them, not the
    harness, where the model has always read them."""
    installing((RUNTIME,))

    names = list(builtin_skills())

    assert names[names.index("knowledge-base") :][:4] == [
        "knowledge-base", "org-catalog", "org-admin", "pdf",
    ]


def _placed(name: str, after: str | None) -> PlacedSkill:
    return PlacedSkill(SkillDefinition(name=name, description=name), after=after)


def test_a_parts_skills_follow_their_anchor_in_the_order_given(installing):
    one = AgentPart(
        name="one",
        skills=lambda: (_placed("a", None), _placed("b", None), _placed("c", "pdf")),
    )
    two = AgentPart(name="two", skills=lambda: (_placed("d", "pdf"),))
    installing((one, two))

    names = list(builtin_skills())

    assert names[:3] == ["a", "b", "run-workflow"]
    assert names[names.index("pdf") :][:4] == ["pdf", "c", "d", "docx"]


def test_a_skill_follows_everything_already_placed_on_its_anchor(installing):
    """What one part places on a skill stays together, its chains with it."""
    installing(
        (
            AgentPart(
                name="probe",
                skills=lambda: (
                    _placed("a", "xlsx"),
                    _placed("b", "a"),
                    _placed("c", "xlsx"),
                ),
            ),
        )
    )

    names = list(builtin_skills())

    assert names[names.index("xlsx") :][:5] == ["xlsx", "a", "b", "c", "inline-widget"]


@pytest.mark.parametrize(
    ("placed", "named"),
    [
        (_placed("probe", "no-such-skill"), "'no-such-skill'"),
        (_placed("pdf", "xlsx"), "'pdf'"),
        (_placed("market-watch", None), "'market-watch'"),
    ],
)
def test_a_part_cannot_take_a_skill_name_or_name_no_skills_place(
    installing, placed, named
):
    with pytest.raises(ValueError, match=f"'probe'.*{named}"):
        installing((FINANCE, AgentPart(name="probe", skills=lambda: (placed,))))


def _compiler_over(servers: dict[str, str | None]) -> Any:
    from harness.agent.prompts import RegistryTools
    from harness.agent.subagents.compiler import SubagentCompiler

    compiler = SubagentCompiler.__new__(SubagentCompiler)
    compiler.__dict__["_registry"] = RegistryTools(
        tools_by_server={name: [] for name in servers},
        server_configs={
            name: SimpleNamespace(url=url) for name, url in servers.items()
        },
    )
    return compiler


def _subagent(**access: Any) -> SubagentDefinition:
    return SubagentDefinition(
        name="probe", description="probe", tools=["execute_code"], **access
    )


def test_a_server_class_is_allowed_by_its_own_switch(installing):
    installing(
        (
            AgentPart(
                name="probe",
                server_classes=lambda: {
                    "brokerages": lambda url: url == "https://broker.test"
                },
            ),
        )
    )
    compiler = _compiler_over(
        {"broker": "https://broker.test", "plain": "https://plain.test"}
    )

    def allowed(**access: Any) -> frozenset[str] | None:
        return compiler._allowed_servers(_subagent(**access))

    assert allowed(connectors=True, brokerages="on") is None
    assert allowed(connectors=True, brokerages="off") == {"plain"}
    assert allowed(connectors=False, brokerages="on") == {"broker"}
    assert allowed(connectors=False, brokerages="off") == frozenset()


def test_with_no_part_installed_every_server_follows_connectors(installing):
    installing(())
    compiler = _compiler_over({"broker": "https://api.ibkr.com", "plain": None})

    assert compiler._allowed_servers(_subagent(brokerages="off")) is None
    assert compiler._allowed_servers(_subagent(connectors=False)) == frozenset()


def test_two_parts_cannot_give_one_server_class(installing):
    def probe(name: str) -> AgentPart:
        return AgentPart(name=name, server_classes=lambda: {"brokerages": bool})

    with pytest.raises(ValueError, match="'two'.*'brokerages'.*'one'"):
        installing((probe("one"), probe("two")))


def test_a_server_class_with_no_switch_is_refused_at_install(installing):
    part = AgentPart(name="probe", server_classes=lambda: {"exchanges": bool})

    with pytest.raises(ValueError, match="'probe'.*'exchanges'.*no switch"):
        installing((part,))


def _build(
    *,
    role: str = "analyst",
    ceiling: Any = None,
    mcp_registry: Any = None,
    computers: Any = None,
    attended: bool = True,
    project: Any = None,
    own_data: bool = True,
    **config: Any,
) -> SimpleNamespace:
    """A main agent's build in order: its tools, each subagent's, the tools
    the asset gate lets past, and its middleware. Messaging is on, so the
    main-only place has a neighbour after it. ``ceiling`` is the build's
    ``tool_ceiling``, ``computers`` its other computers' reach, ``attended``
    whether someone sits in the thread."""
    from langchain_core.tools import tool

    from harness.agent.agent import AgentBuilder
    from harness.agent.middleware.tool.asset_gate import AssetGateMiddleware
    from harness.agent.subagents.compiler import SubagentCompiler
    from harness.config.agent import AgentConfig, LLMConfig
    from harness.config.core import (
        DaytonaConfig,
        FilesystemConfig,
        LoggingConfig,
        MCPConfig,
        SandboxConfig,
        SecurityConfig,
    )

    @tool
    def send_message(text: str) -> str:
        """Send."""
        return text

    built, subagent_tools, exempt = [], {}, []
    resolve, free = (
        SubagentCompiler._resolve_tools,
        AssetGateMiddleware.free_of_computer,
    )

    def resolving(self, definition):
        tools = resolve(self, definition)
        subagent_tools[definition.name] = [t.name for t in tools]
        return tools

    def freeing(self, names):
        names = list(names)
        exempt.extend(names)
        return free(self, names)

    def capture(model, **kw):
        built.append(kw)
        return MagicMock()

    client = GenericFakeChatModel(messages=iter([]))
    agent_config = AgentConfig(
        llm=LLMConfig(name="deepseek-flash"),
        security=SecurityConfig(),
        logging=LoggingConfig(),
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="lock")),
        mcp=MCPConfig(),
        filesystem=FilesystemConfig(),
        **config,
    )
    sandbox = MagicMock()
    with (
        patch.object(AgentConfig, "get_llm_client", return_value=client),
        patch(
            "harness.agent.middleware.compaction.compact.create_llm",
            return_value=GenericFakeChatModel(messages=iter([])),
        ),
        patch("harness.agent.agent.create_agent", side_effect=capture),
        patch(
            "src.tools.messaging.build_messaging_tools", return_value=[send_message]
        ),
        patch.object(SubagentCompiler, "_resolve_tools", resolving),
        patch.object(AssetGateMiddleware, "free_of_computer", freeing),
    ):
        AgentBuilder(agent_config).build(
            llm=client,
            thread_id="parts-thread",
            sandbox=sandbox,
            mcp_registry=mcp_registry if mcp_registry is not None else MagicMock(),
            user_id="parts-user",
            tool_summary="",
            claude_code_launcher=MagicMock(),
            role=role,
            tool_ceiling=ceiling,
            computers=computers,
            attended=attended,
            project=project,
            own_data=own_data,
        )
    return SimpleNamespace(
        tools=[t.name for t in built[0]["tools"]],
        subagent_tools=subagent_tools,
        exempt=exempt,
        middleware=[type(m).__name__ for m in built[0]["middleware"]],
        prompt=str(built[0]["system_prompt"]),
        built=built[0],
    )


def test_an_unattended_build_asks_nobody_and_sets_nothing_for_later():
    """A workspace bot answering a group chat: the member whose call a turn answers is
    gone once it ends, so nothing asks them or wakes the thread for them."""
    attended, alone = _build(), _build(attended=False)
    assert {"AskUserQuestion", "schedule_wakeup"} <= set(attended.tools)
    assert not {"AskUserQuestion", "schedule_wakeup"} & set(alone.tools)
    assert "AskUserMiddleware" not in alone.middleware
    assert "AskUserQuestion" in attended.prompt and "AskUserQuestion" not in alone.prompt
    # Everything else is the attended build's, in its order. The turn-end
    # guard stays: a bot's final message ends the turn with nobody there.
    gone = {"AskUserQuestion", "schedule_wakeup"}
    assert alone.tools == [t for t in attended.tools if t not in gone]
    assert alone.middleware == [m for m in attended.middleware if m != "AskUserMiddleware"]
    assert "TurnEndGuardMiddleware" in alone.middleware


def test_a_shared_bots_build_binds_no_message_agent():
    """A workspace bot's turn (unattended, with none of the caller's own data)
    messages none of the caller's conversations or bots."""
    shared = _build(attended=False, own_data=False)
    assert "message_agent" in _build().tools
    assert "message_agent" not in shared.tools


@finance
def test_a_build_that_saves_nothing_binds_an_allowlist():
    """A workspace bot answering another workspace's chat: reads, the web,
    quotes and its own post, whole. A tool added to the agent or a part is
    off here until the list names it, so adding one never fails this."""
    from harness.agent.subagents.ceiling import ToolCeiling

    whole, capped = _build(), _build(ceiling=ToolCeiling(saves_nothing=True))

    assert sorted(capped.tools) == sorted(SAVES_NOTHING_TOOLS)
    assert set(capped.tools) < set(whole.tools)
    # Held at every request and call too, for one a middleware adds.
    assert "OnlyToolsMiddleware" in capped.middleware
    assert "OnlyToolsMiddleware" not in whole.middleware
    # No subagent, whose own tools the list does not hold, and no scratchpad.
    assert capped.subagent_tools == {} and "SubAgentMiddleware" not in capped.middleware
    for gone in ("ExecuteCode", "ShowWidget", "scratchpad", "AskUserQuestion", "schedule_wakeup"):
        assert gone in whole.prompt or gone in whole.tools, gone
        assert gone not in capped.prompt, gone


def test_a_build_that_saves_nothing_holds_its_allowlist_and_teaches_no_writing():
    """In every deployment, a pack running or not: what the stack holds is
    what the build bound, and the prompt has no section on what it cannot
    do, one on reading in their place."""
    from harness.agent.subagents.ceiling import ToolCeiling

    whole, capped = _build(), _build(ceiling=ToolCeiling(saves_nothing=True))

    (held,) = [
        m for m in capped.built["middleware"] if type(m).__name__ == "OnlyToolsMiddleware"
    ]
    assert set(capped.tools) <= held.names
    assert not {"Write", "Edit", "Bash", "ExecuteCode", "Task"} & held.names
    for taught in (
        "<task_workflow>", "<subagent_coordination>", "Task(", "<visualizations>",
        "html-report", "Update agent.md", "Write a report",
    ):
        assert taught in whole.prompt, taught
        assert taught not in capped.prompt, taught
    assert "<reads_only>" in capped.prompt and "<reads_only>" not in whole.prompt


@pytest.mark.parametrize("attended", [True, False])
def test_an_unattended_builds_commands_stay_in_the_turn(attended):
    """Nothing reports a command back after a workspace bot's turn: its Bash
    and ExecuteCode hand nothing to the thread (``HandOff.background``), so
    ``run_in_background`` is refused and a command still running at its
    wait is stopped, and no arrival cuts a wait short to hand one off."""
    from harness.agent.host import Host
    from harness.core.project_context import ProjectContext

    tools: dict[str, dict] = {}

    def capture(name, real):
        def make(*a, **kw):
            # The main agent's, which hands off; a subagent's names none.
            if kw.get("hand_off") is not None:
                tools[name] = kw
            return real(*a, **kw)

        return make

    from harness.agent import agent as agent_module

    with (
        patch("harness.agent.agent.host", return_value=Host(commands=MagicMock())),
        patch.object(
            agent_module,
            "create_execute_bash_tool",
            side_effect=capture("bash", agent_module.create_execute_bash_tool),
        ),
        patch.object(
            agent_module,
            "create_execute_code_tool",
            side_effect=capture("code", agent_module.create_execute_code_tool),
        ),
    ):
        _build(attended=attended, project=ProjectContext(workspace_id="w-1", dir_name="w"))
    for kw in (tools["bash"], tools["code"]):
        assert kw["hand_off"].background is attended
        assert (kw["wake"] is not None) is attended


@finance
def test_the_main_agents_tools_keep_the_order_the_model_has_cached():
    assert _build().tools == DEFAULT_TOOLS


@pytest.mark.parametrize("on", [pytest.param(True, marks=finance), False])
def test_market_watch_binds_its_tool_and_rows_only_where_the_feature_is_on(on):
    build = _build(features={"market_watch": on})

    assert ("watch_market" in build.tools) is on
    assert ("MarketWatchMiddleware" in build.middleware) is on


@finance
def test_the_filing_tool_waits_for_the_computer_and_the_rest_do_not():
    """It writes the filing's text into the workspace."""
    build = _build(features={"market_watch": True})

    assert "get_sec_filing" in build.tools
    assert "get_sec_filing" not in build.exempt
    assert {*MARKET_DATA, "watch_market"} <= set(build.exempt)


def test_two_parts_cannot_give_tool_sets_one_name(installing):
    def probe(name: str) -> AgentPart:
        return AgentPart(
            name=name, tool_sets=lambda build: (ToolSet(name="probe", tools=()),)
        )

    installing((probe("one"), probe("two")))

    with pytest.raises(ValueError, match="'two'.*'probe'.*'one'"):
        _tools()


def test_the_agent_alone_binds_no_web_tool_and_its_web_word_binds_nothing(installing):
    """A subagent that asks for ``web`` still compiles, with none of it."""
    installing(())

    build = _build(features={"site_crawl": True})

    web = {"WebSearch", "WebFetch", "WebCrawl", "WebMap"}
    assert not web & set(build.tools)
    assert not web & set(build.exempt)
    assert not web & set(build.subagent_tools["general-purpose"])
    assert "web_search" in builtin_subagents()["general-purpose"].tools
    assert "code, web" not in build.prompt
    general = builtin_subagents()["general-purpose"]
    assert subagent_template_vars(general, guidance="lean")["web_enabled"] is False


def test_the_server_binds_web_where_the_files_end(installing):
    installing((RUNTIME,))

    build = _build()

    assert "code, web" in build.prompt

    at = build.tools.index("Grep")
    assert build.tools[at + 1 : at + 3] == ["WebSearch", "WebFetch"]
    assert build.exempt[:2] == ["WebSearch", "WebFetch"]
    assert build.subagent_tools["general-purpose"][-2:] == ["WebSearch", "WebFetch"]


def test_two_parts_cannot_both_give_the_web_tools(installing):
    before = parts.installed()
    probe = AgentPart(name="probe", web=RUNTIME.web)

    with pytest.raises(ValueError, match="'runtime' and 'probe' both give the web tools"):
        installing((RUNTIME, probe))
    assert parts.installed() == before


def test_with_no_web_part_the_config_runs_the_engine_it_names(installing):
    from harness.config.utils import default_search_api

    installing(())

    assert default_search_api({}) == "tavily"
    assert default_search_api({"search_api": "serper"}) == "serper"


@pytest.mark.parametrize("server", [True, False])
def test_the_servers_main_only_tools_and_the_profiles_wakeup_line_go_together(
    installing, server
):
    """The agent alone sets no wakeup, so its profile does not point to one."""
    from harness.agent.middleware.runtime_context.profile import ProfileSwitches

    installing((RUNTIME,) if server else ())
    with patch("harness.agent.agent.ProfileSwitches", wraps=ProfileSwitches) as switches:
        build = _build()

    own = ["send_message", "schedule_wakeup", "ThreadStatus"]
    assert [name for name in build.tools if name in own] == (own if server else [])
    assert switches.call_args.kwargs["wakeups"] is server


@pytest.mark.parametrize("server", [True, False])
def test_the_servers_shown_tools_and_the_widget_guide_go_together(installing, server):
    """The agent alone shows the user nothing beside its reply, so its
    prompt teaches no widget."""
    installing((RUNTIME,) if server else ())

    build = _build()

    own = ["GetPreviewUrl", "ShowWidget", "reply_to_comment"]
    assert [name for name in build.tools if name in own] == (own if server else [])
    assert ("reply_to_comment" in build.exempt) is server
    assert ("ShowWidget" in build.prompt) is server


@pytest.mark.parametrize("server", [True, False])
def test_the_chief_of_staffs_hand_off_and_its_approval_step_go_together(installing, server):
    installing((RUNTIME,) if server else ())

    build = _build(role="chief_of_staff")

    assert (build.tools[-1:] == ["delegate_to_analyst"]) is server
    assert ("delegate_to_analyst" in build.exempt) is server
    assert ("StandingApprovalMiddleware" in build.middleware) is server
    analyst = _build()
    assert "delegate_to_analyst" not in analyst.tools
    assert "StandingApprovalMiddleware" not in analyst.middleware


def _routes(*, bare: bool = False, **gate_kwargs: Any) -> list[tuple[str, str]]:
    """The routes a build mounts, as (class, root): every gate this user may
    have open, or with ``bare`` none."""
    from langgraph.store.memory import InMemoryStore

    from harness.agent.filesystem_routes import (
        IdentityGates,
        build_filesystem_backend,
        resolve_identity_gates,
    )

    sandbox = MagicMock()
    sandbox.computer_root = "/home/workspace"
    store = InMemoryStore()
    gates = (
        IdentityGates(
            user_memory=False,
            workspace_memory=False,
            user_data=False,
            workflow=False,
            workflow_fs=False,
            workflow_tool=False,
        )
        if bare
        else resolve_identity_gates(
            store=store,
            user_id="parts-user",
            own_data=True,
            workspace_id="ws-1",
            disable_subagents=False,
            **gate_kwargs,
        )
    )
    backend, _ = build_filesystem_backend(
        backend=sandbox, gates=gates, store=store, user_id="parts-user", workspace_id="ws-1"
    )
    return sorted((type(r).__name__, r.root_prefix) for r in backend._routes)


@pytest.mark.parametrize("server", [True, False])
def test_the_users_files_are_the_servers_routes(installing, server):
    """The agent alone mounts memory and workflows; the user's rows,
    chat-app settings and the Drive's refusal are the server's."""
    installing((RUNTIME,) if server else ())

    classes = {name for name, _ in _routes(channels=True)}

    own = {"StoreBackend", "WorkflowsBackend"}
    servers = {
        "UserDataBackend",
        "AutomationsBackend",
        "SubagentsBackend",
        "ChannelsBackend",
        "NothingHere",
    }
    assert classes == (own | servers if server else own)
    # A build with no gate open mounts only what the server serves there.
    bare = _routes(bare=True)
    assert [name for name, _ in bare] == (["NothingHere"] if server else [])


def test_two_routes_with_one_root_are_refused_naming_both(installing):
    drive_root = "/home/workspace/.agents/drive/"
    probe = AgentPart(
        name="probe",
        file_routes=lambda build: (SimpleNamespace(root_prefix=drive_root),),
    )
    installing((RUNTIME, probe))

    with pytest.raises(
        ValueError,
        match=r"the 'probe' agent part mounts SimpleNamespace at "
        r"'/home/workspace/\.agents/drive/', where the 'runtime' agent part "
        r"mounts NothingHere",
    ):
        _routes()


def _probe_tool(name: str) -> Any:
    from langchain_core.tools import StructuredTool

    return StructuredTool.from_function(lambda: name, name=name, description=name)


def _placed_part(**sets: ToolSet) -> AgentPart:
    return AgentPart(name="probe", tool_sets=lambda build: tuple(sets.values()))


def _at(place: str, *, main_only: bool | None = None, **kwargs: Any) -> ToolSet:
    name = f"probe_{place}"
    return ToolSet(
        name=name,
        tools=(_probe_tool(name),),
        free_of_computer=(name,),
        main_only=place != LEAD if main_only is None else main_only,
        place=place,
        **kwargs,
    )


def test_a_set_at_each_place_binds_beside_the_servers_own(installing):
    """A second part's set at a named place follows the server's sets there,
    and is let past the asset gate where its place is."""
    installing(
        (
            RUNTIME,
            _placed_part(
                lead=_at(LEAD),
                before=_at(BEFORE_PLAN),
                after=_at(AFTER_PLAN),
                last=_at(LAST),
            ),
        )
    )

    build = _build()

    def beside(name: str) -> list[str]:
        at = build.tools.index(name)
        return build.tools[at - 1 : at + 2]

    assert beside("probe_lead") == ["ShowWidget", "probe_lead", "Read"]
    assert beside("probe_before_plan") == ["schedule_wakeup", "probe_before_plan", "UpdatePlan"]
    assert beside("probe_after_plan")[:2] == ["message_agent", "probe_after_plan"]
    assert build.tools[-1] == "probe_last"
    exempt = build.exempt
    assert exempt.index("probe_lead") < exempt.index("WebSearch")
    assert (
        exempt.index("schedule_wakeup")
        < exempt.index("probe_before_plan")
        < exempt.index("UpdatePlan")
        < exempt.index("ThreadStatus")
        < exempt.index("probe_after_plan")
        < exempt.index("probe_last")
    )
    assert not {"probe_lead", "probe_before_plan"} & set(build.subagent_tools["general-purpose"])


@pytest.mark.parametrize(
    "tool_set",
    [
        pytest.param(_at(BEFORE_PLAN, skill="pdf"), id="skill"),
        pytest.param(_at(LEAD, main_only=True), id="main-only-lead"),
        pytest.param(_at(AFTER_PLAN, main_only=False), id="shared-after-plan"),
        pytest.param(_at("middle"), id="no-such-place"),
    ],
)
def test_a_set_its_place_cannot_hold_is_refused(installing, tool_set):
    installing((RUNTIME, _placed_part(probe=tool_set)))

    with pytest.raises(ValueError, match=f"'probe'.*'{tool_set.name}'"):
        _build()


def test_with_no_part_installed_no_build_has_the_chart_tool(installing):
    installing(())

    assert "manage_chart_layers" not in _build().tools


@finance
def test_the_chart_tool_sits_where_it_always_has_and_no_subagent_gets_it():
    """A drawing is part of the reply the user sees."""
    build = _build()

    at = build.tools.index("manage_chart_layers")
    assert build.tools[at - 1 : at + 2] == [
        "RunWorkflow",
        "manage_chart_layers",
        "send_message",
    ]
    assert "manage_chart_layers" in build.exempt
    assert build.subagent_tools
    assert not any("manage_chart_layers" in t for t in build.subagent_tools.values())


def test_a_main_only_set_whose_skill_is_off_is_neither_bound_nor_exempted():
    build = _build(disabled_skills=frozenset({"chart-annotation"}))

    assert "manage_chart_layers" not in build.tools
    assert "manage_chart_layers" not in build.exempt


def test_a_shared_set_cannot_be_gated_on_a_skill(installing):
    probe = ToolSet(name="probe", tools=(), skill="chart-annotation")
    installing((AgentPart(name="probe", tool_sets=lambda build: (probe,)),))

    with pytest.raises(ValueError, match="'probe'"):
        _tools()


def test_a_subagents_lane_forwards_finances_chart_layers_only_with_finance(
    installing,
):
    installing((FINANCE,))
    assert set(forwarded_artifacts()) == {"file_operation", "chart_layer"}
    assert "layer" not in forwarded_artifacts()["chart_layer"]

    installing(())

    assert set(forwarded_artifacts()) == {"file_operation"}


@pytest.mark.parametrize(
    ("taken", "kind"), [((), "file_operation"), ((FINANCE,), "chart_layer")]
)
def test_a_part_cannot_forward_a_type_already_forwarded(installing, taken, kind):
    probe = AgentPart(name="probe", forwarded_artifacts=lambda: {kind: ()})

    with pytest.raises(ValueError, match=f"'probe'.*'{kind}'"):
        installing((*taken, probe))


_CALL = SimpleNamespace(config={"configurable": {"workspace_id": "ws-1"}})
_OUTBOX = Outbox(('{"layer": 1}',))


@pytest.mark.asyncio
async def test_with_no_part_installed_an_ended_jobs_records_are_reported_untaken(installing):
    installing(())
    artifact = {"mcp_trace": []}

    content, after = await _published(("ok\n", artifact), _OUTBOX, _CALL)

    # A line naming no kind is a chart layer, from before lines named kinds.
    assert content == (
        "ok\n\n1 record of kind 'chart_layer' NOT published: nothing here takes that kind."
    )
    assert after is artifact
    assert await _published(("ok\n", artifact), Outbox(), _CALL) == ("ok\n", artifact)


@finance
@pytest.mark.asyncio
async def test_finance_adds_the_layers_a_job_drew_to_its_result():
    from src.tools.chart_annotation.layers import Published

    layers = [{"id": "spy-orb"}]
    publish = AsyncMock(
        return_value=Published(text="Chart layer published.", layers=layers)
    )
    with patch("src.tools.chart_annotation.layers.publish_outbox", publish):
        content, artifact = await _published(
            ("ok\n", {"mcp_trace": []}), _OUTBOX, _CALL
        )

    publish.assert_awaited_once_with(_OUTBOX, "ws-1")
    assert content == "ok\n\nChart layer published."
    assert artifact == {"mcp_trace": [], "chart_layers": layers}


def test_a_part_cannot_take_finances_chart_layers(installing):
    from chartkit.protocol import OUTBOX_KIND

    probe = AgentPart(name="probe", job_outbox=lambda: {OUTBOX_KIND: _taker()})

    with pytest.raises(ValueError, match="'probe'.*'chart_layer'.*'finance'"):
        installing((FINANCE, probe))


def _kind_line(kind: str, **record: Any) -> str:
    return json.dumps({"kind": kind, **record})


def _taker(text: str = "", **artifact: Any) -> AsyncMock:
    return AsyncMock(return_value=OutboxPublished(text=text, artifact=artifact))


@pytest.mark.asyncio
async def test_each_part_takes_the_records_of_its_own_kinds(installing):
    """Two parts each get their kinds' lines alone, in the order written;
    their texts follow the result in the order of their first lines, then a
    line for what nothing took, and their artifact entries join, the first
    standing on a key both give."""
    notes = _taker("2 notes.", notes=["n"], shared="from notes")
    cards = _taker("1 card.", cards=["c"], shared="from cards")
    installing((
        AgentPart(name="notes", job_outbox=lambda: {"note": notes}),
        AgentPart(name="cards", job_outbox=lambda: {"card": cards, "deck": cards}),
    ))
    lines = (
        _kind_line("card", n=1),
        _kind_line("note", n=2),
        _kind_line("deck", n=3),
        _kind_line("note", n=4),
        _kind_line("zz"),
    )

    content, artifact = await _published(("ok\n", {"mcp_trace": []}), Outbox(lines), _CALL)

    cards.assert_awaited_once_with(Outbox((lines[0], lines[2])), "ws-1")
    notes.assert_awaited_once_with(Outbox((lines[1], lines[3])), "ws-1")
    assert content == (
        "ok\n\n1 card.\n\n2 notes.\n\n"
        "1 record of kind 'zz' NOT published: nothing here takes that kind."
    )
    assert artifact == {"mcp_trace": [], "cards": ["c"], "shared": "from cards", "notes": ["n"]}


@pytest.mark.asyncio
async def test_a_takers_text_carrying_a_lone_surrogate_follows_the_result_replaced(installing):
    """A record's JSON can name an unpaired surrogate, which a taker's text
    can carry on; the result, which the checkpoint and the stream encode,
    carries it replaced."""
    installing((AgentPart(name="pages", job_outbox=lambda: {"page": _taker("a\ud800b")}),))

    content, _ = await _published(("ok", {}), Outbox((_kind_line("page"),)), _CALL)

    assert content == "ok\n\na\ufffdb"


@pytest.mark.asyncio
async def test_a_taker_that_fails_costs_its_own_records_alone(installing):
    broken = AsyncMock(side_effect=RuntimeError("bug"))
    installing((
        AgentPart(name="broken", job_outbox=lambda: {"bad": broken}),
        AgentPart(name="fine", job_outbox=lambda: {"good": _taker("Good.", good=1)}),
    ))
    outbox = Outbox((_kind_line("bad"), _kind_line("good")), truncated=True)

    content, artifact = await _published(("ok", {}), outbox, _CALL)

    assert content == (
        "ok\n\n1 record of kind 'bad' NOT published: they could not be processed. "
        "Publish them again in a moment. Records past the first 4 MB this run "
        "published were cut off and NOT published.\n\nGood."
    )
    assert artifact == {"good": 1}
    # The cut reaches each taker that got lines, which says so itself.
    assert broken.await_args.args[0].truncated


def test_a_part_giving_the_one_taker_of_contract_1_is_refused(installing):
    async def take(outbox, workspace_id):
        raise AssertionError("never called")

    with pytest.raises(ValueError, match="'old'.*job_outbox as one taker.*contract 2"):
        installing((AgentPart(name="old", job_outbox=take),))


def test_two_parts_cannot_take_one_kind(installing):
    first = AgentPart(name="first", job_outbox=lambda: {"note": _taker()})
    second = AgentPart(name="second", job_outbox=lambda: {"note": _taker()})

    with pytest.raises(ValueError, match="'second'.*job outbox kind 'note'.*'first'"):
        installing((first, second))


@finance
@pytest.mark.asyncio
async def test_finance_takes_its_layers_typed_or_not_beside_another_parts_kind(installing):
    """A layer published with its kind, and one chartkit wrote naming none,
    reach finance's taker in one call, in the order written; another part's
    kind reaches that part alone."""
    from chartkit.protocol import OUTBOX_KIND

    from src.tools.chart_annotation.layers import Published

    pages = _taker("1 page.")
    installing((FINANCE, AgentPart(name="pages", job_outbox=lambda: {"page": pages})))
    typed, untyped = _kind_line(OUTBOX_KIND, id="a"), '{"id": "b"}'
    publish = AsyncMock(return_value=Published(text="Layers.", layers=[{"id": "a"}]))
    with patch("src.tools.chart_annotation.layers.publish_outbox", publish):
        content, artifact = await _published(
            ("ok", {}), Outbox((typed, _kind_line("page"), untyped)), _CALL
        )

    publish.assert_awaited_once_with(Outbox((typed, untyped)), "ws-1")
    pages.assert_awaited_once_with(Outbox((_kind_line("page"),)), "ws-1")
    assert content == "ok\n\nLayers.\n\n1 page."
    assert artifact == {"chart_layers": [{"id": "a"}]}


def _direct_tool(name: str, *, order: bool) -> Any:
    from langchain_core.tools import StructuredTool

    from harness.agent.middleware.direct_mcp import METADATA_KEY

    tool = StructuredTool.from_function(
        func=lambda symbol: "ok", name=f"mcp__broker__{name}", description="t"
    )
    stamp = {"server": "broker", "tool": name, "approval": order}
    if order:
        stamp["order"] = {"action": "place", "mode": "paper"}
    tool.metadata = {METADATA_KEY: stamp}
    return tool


_ORDER = _direct_tool("place_order", order=True)
_QUOTE = _direct_tool("get_quote", order=False)


def _ledger() -> MagicMock:
    """The turn's order ledger, as finance's guards read it."""
    return MagicMock(ids={"user_id": "u-1", "workspace_id": "w-1", "thread_id": "t-1", "run_id": "r-1"})


def _direct_build(
    tools: list[Any], *, features: dict[str, bool] | None = None, **create: Any
) -> SimpleNamespace:
    """The main agent's middleware, and the skills its registry ends with,
    in a build that binds ``tools`` directly."""
    from harness.agent.agent import AgentBuilder
    from harness.agent.middleware.skills.middleware import SkillsMiddleware
    from harness.config.agent import AgentConfig, LLMConfig
    from harness.config.core import (
        DaytonaConfig,
        FilesystemConfig,
        LoggingConfig,
        MCPConfig,
        SandboxConfig,
        SecurityConfig,
    )

    built = []

    def capture(model, **kw):
        built.append(kw)
        return MagicMock()

    client = GenericFakeChatModel(messages=iter([]))
    config = AgentConfig(
        llm=LLMConfig(name="deepseek-flash"),
        security=SecurityConfig(),
        logging=LoggingConfig(),
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="lock")),
        mcp=MCPConfig(),
        filesystem=FilesystemConfig(),
        features=features,
    )
    with (
        patch.object(AgentConfig, "get_llm_client", return_value=client),
        patch(
            "harness.agent.middleware.compaction.compact.create_llm",
            return_value=GenericFakeChatModel(messages=iter([])),
        ),
        patch("harness.agent.agent.create_agent", side_effect=capture),
    ):
        AgentBuilder(config).build(
            llm=client,
            thread_id="parts-thread",
            sandbox=MagicMock(),
            mcp_registry=MagicMock(),
            user_id="parts-user",
            tool_summary="",
            claude_code_launcher=MagicMock(),
            direct_mcp=MagicMock(tools=tools) if tools else None,
            **create,
        )
    middleware = list(built[0]["middleware"])
    skills = next(m for m in middleware if isinstance(m, SkillsMiddleware))
    return SimpleNamespace(
        middleware=middleware,
        names=[type(m).__name__ for m in middleware],
        skills=set(skills.skill_registry),
    )


def test_the_agent_library_alone_puts_only_the_consent_gate_around_a_direct_tool(
    installing,
):
    """The library with no part installed. Whether a deployment without the
    pack is handed an order tool at all is the server's binding decision,
    which this does not settle."""
    installing(())

    build = _direct_build([_ORDER], part_inputs={"finance": _ledger()})

    assert "DirectMcpPolicyMiddleware" in build.names
    assert "OrderGovernanceMiddleware" not in build.names
    # The order guide is finance's skill, so the agent alone has none.
    assert "order-execution" not in build.skills


@finance
def test_the_middleware_of_a_build_with_an_order_tool_keeps_its_order():
    build = _direct_build(
        [_ORDER], part_inputs={"finance": _ledger()}, features={"market_watch": True}
    )

    assert build.names == ORDER_BUILD_MIDDLEWARE


def test_a_guard_that_is_no_direct_tool_guard_is_refused(installing):
    """A Claude Code turn reads its held tools and abandons through it."""
    installing(
        (AgentPart(name="probe", direct_tool_guards=lambda build: (_ProbeRows(),)),)
    )

    with pytest.raises(TypeError, match="'probe'.*_ProbeRows"):
        _direct_build([_QUOTE])


@finance
def test_finances_order_gate_sits_just_outside_the_consent_gate():
    """So a consent refusal is an answer the gate records."""
    build = _direct_build([_ORDER, _QUOTE], part_inputs={"finance": _ledger()})

    at = build.names.index("DirectMcpPolicyMiddleware")
    # The plan gate between them passes every call but a proposal on.
    assert build.names[at - 2 : at] == ["OrderGovernanceMiddleware", "TradingPlanGate"]
    assert build.middleware[at - 2].held_tools == {"mcp__broker__place_order"}


def test_without_a_ledger_finance_puts_no_gate_around_direct_tools():
    build = _direct_build([_ORDER])

    assert "DirectMcpPolicyMiddleware" in build.names
    assert "OrderGovernanceMiddleware" not in build.names


@pytest.mark.parametrize(
    ("tools", "kept"),
    [pytest.param([_ORDER, _QUOTE], True, marks=finance), ([_QUOTE], False), ([], False)],
)
def test_the_order_guide_is_kept_exactly_where_a_direct_tool_places_an_order(
    tools, kept
):
    build = _direct_build(tools, part_inputs={"finance": _ledger()})

    assert ("order-execution" in build.skills) is kept


@finance
def test_a_claude_code_turn_holds_finances_order_calls_and_abandons_their_cards():
    from tests.unit.harness.agent.claude_code.test_agent import _RUN, _built

    seen: list[dict[str, Any]] = []
    with patch(
        "harness.agent.claude_code.agent.build_claude_code_graph",
        side_effect=lambda node, **kw: seen.append(kw) or MagicMock(),
    ):
        graph = _built(
            direct_mcp=MagicMock(tools=[_ORDER, _QUOTE]),
            part_inputs={"finance": _ledger()},
        )

    waits = graph.turn(_RUN).spec.waits
    assert waits("mcp__broker__place_order", {})
    assert not waits("mcp__broker__get_quote", {})
    assert "OrderGovernanceMiddleware.after_model" in [n for n, _ in seen[0]["pause"]]
    assert "TradingPlanGate.after_model" in [n for n, _ in seen[0]["pause"]]


class _ProbeGuard(AgentMiddleware):
    """A direct-tool guard made up for the test."""

    def __init__(self, name: str, held: str, log: list[str]) -> None:
        self._name, self.held_tools, self._log = name, frozenset({held}), log

    @property
    def name(self) -> str:
        return self._name

    async def abandon(self, message: Any, calls: Any) -> None:
        self._log.append(self._name)


@pytest.mark.asyncio
async def test_a_claude_code_turn_holds_every_guards_tools_and_abandons_in_part_order(
    installing,
):
    from tests.unit.harness.agent.claude_code.test_agent import _RUN, _built

    log: list[str] = []
    installing(
        tuple(
            AgentPart(
                name=name,
                direct_tool_guards=lambda build, name=name, held=held: (
                    _ProbeGuard(name, held, log),
                ),
            )
            for name, held in (("one", "mcp__broker__get_quote"), ("two", "x"))
        )
    )
    seen: list[dict[str, Any]] = []
    with patch(
        "harness.agent.claude_code.agent.build_claude_code_graph",
        side_effect=lambda node, **kw: seen.append(kw) or MagicMock(),
    ):
        graph = _built(direct_mcp=MagicMock(tools=[_QUOTE]))

    assert graph.turn(_RUN).spec.waits("mcp__broker__get_quote", {})
    assert graph.turn(_RUN).spec.waits("x", {})
    await seen[0]["abandon"](MagicMock(), [])
    assert log == ["one", "two"]


def _templates(root: Path, files: dict[str, str]) -> Path:
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    return root


def _prompt_part(name: str, folder: Path | None = None, **fields: Any) -> AgentPart:
    if folder is not None:
        fields["prompt_templates"] = lambda: folder
    return AgentPart(name=name, **fields)


@finance
def test_finances_defaults_reach_a_component_rendered_on_its_own():
    guide = get_loader().render("components/tool_guide.md.j2")

    assert "## Financial Tools (Direct)" in guide
    assert "| watch_market |" in guide
    assert "chart layer" in get_loader().render("components/visualizations.md.j2")


@pytest.mark.parametrize(
    ("taken", "key"), [((), "guidance"), ((FINANCE,), "finance_enabled")]
)
def test_a_part_cannot_set_a_default_already_set(installing, taken, key):
    with pytest.raises(ValueError, match=f"'probe'.*'{key}'"):
        installing((*taken, _prompt_part("probe", prompt_defaults=lambda: {key: 1})))


def test_two_parts_cannot_set_one_prompt_variable(installing):
    installing(
        (FINANCE, _prompt_part("probe", prompt_vars=lambda build: {"order_skill": 1}))
    )

    with pytest.raises(ValueError, match="'probe'.*'order_skill'.*'finance'"):
        part_prompt_vars(
            PromptBuild(feature_enabled=lambda key: False, main_agent=True)
        )


def test_a_part_cannot_set_a_variable_the_agent_passes_its_own_prompt(installing):
    installing((_prompt_part("probe", prompt_vars=lambda build: {"role": 1}),))

    with pytest.raises(ValueError, match="'probe'.*'role'.*the agent"):
        _tools()


def test_a_part_cannot_set_a_variable_the_compiler_passes_a_subagent(installing):
    from harness.agent.subagents.compiler import subagent_template_vars

    installing((_prompt_part("probe", prompt_vars=lambda build: {"thread_id": 1}),))

    with pytest.raises(ValueError, match="'probe'.*'thread_id'.*the subagent compiler"):
        subagent_template_vars(_probe_subagent("probe"), guidance="lean")


def test_with_no_part_installed_the_guides_name_no_finance_and_still_render(
    installing,
):
    installing(())

    guide = get_loader().render("components/tool_guide.md.j2", finance_enabled=True)
    visuals = get_loader().render(
        "components/visualizations.md.j2", chart_annotation_enabled=True
    )

    assert "Financial" not in guide and "get_quote" not in guide
    assert "## MCP Tools (via Python)" in guide
    assert "chart layer" not in visuals and "**Choosing a surface**" in visuals


def test_a_parts_template_is_found_after_the_agents_own(installing, tmp_path):
    folder = _templates(tmp_path, {"probe.md.j2": "{{ probe_word }}"})
    installing(
        (_prompt_part("probe", folder, prompt_defaults=lambda: {"probe_word": "hi"}),)
    )

    assert get_loader().render("probe.md.j2") == "hi"


def test_a_part_cannot_shadow_an_agent_template(installing, tmp_path):
    folder = _templates(tmp_path, {"components/tool_guide.md.j2": "mine"})

    with pytest.raises(
        ValueError, match="'probe'.*'components/tool_guide.md.j2'.*agent"
    ):
        installing((_prompt_part("probe", folder),))


def test_two_parts_cannot_provide_one_template(installing, tmp_path):
    one = _templates(tmp_path / "one", {"probe.md.j2": "one"})
    two = _templates(tmp_path / "two", {"probe.md.j2": "two"})
    with pytest.raises(ValueError, match="'two'.*'probe.md.j2'.*'one'"):
        installing((_prompt_part("one", one), _prompt_part("two", two)))


def test_a_slot_renders_each_parts_file_in_part_order(installing, tmp_path):
    slot = "slots/visualizations.surfaces"
    installing(
        tuple(
            _prompt_part(
                name, _templates(tmp_path / name, {f"{slot}/{name}.md.j2": f"{name}\n"})
            )
            for name in ("two", "one")
        )
    )

    visuals = get_loader().render("components/visualizations.md.j2")

    assert visuals.endswith("SKILL.md`).\ntwo\none\n")


def test_a_part_cannot_fill_a_slot_no_agent_template_names(installing, tmp_path):
    """Its file would render nowhere."""
    folder = _templates(tmp_path, {"slots/no.such.slot/probe.md.j2": "lost"})

    with pytest.raises(ValueError, match="'probe'.*'no.such.slot'"):
        installing((_prompt_part("probe", folder),))


def test_the_digest_covers_a_parts_prompt_sources(installing):
    installing(())
    alone = source_digest()
    installing((_prompt_part("probe", prompt_sources=lambda: (Path(__file__),)),))

    assert source_digest() != alone


_TURN_AT = datetime(2026, 9, 9, 17, 0, tzinfo=UTC)


async def _turn_row(stack: Any) -> str:
    written = await stack.turn.abefore_agent({})
    return written["messages"][0].content


def _context(profile: dict) -> Any:
    return build_context_middleware(
        now=_TURN_AT,
        guidance="lean",
        model_name=None,
        turn_context=TurnContext(last_turn_at=_TURN_AT - timedelta(days=3)),
        user_profile=profile,
        user_data_counts={},
    )


def _identity_block(stack: Any) -> str:
    return render_template(
        "envelope/baseline_identity.md.j2",
        shared=False,
        **stack.baseline._identity().to_state(),
    )


@pytest.mark.asyncio
async def test_with_no_part_installed_a_turn_has_no_session_and_no_market(
    installing,
):
    installing(())
    stack = _context({"name": "Li", "preferred_market": "CN"})

    row = await _turn_row(stack)

    assert row.splitlines() == [
        "5:00 PM UTC, Wednesday, September 9, 2026",
        "3d since your last turn",
    ]
    assert stack.baseline._identity().preferred_market == ""
    assert "market" not in _identity_block(stack)


@finance
@pytest.mark.asyncio
async def test_finance_gives_the_turn_its_market_calendar():
    calendar = turn_calendar()
    stack = _context({"name": "Li"})

    row = await _turn_row(stack)

    assert calendar is not None and calendar.default == "US"
    assert "US: regular hours, closes Wed 16:00 ET" in row
    assert "3d since your last turn (1 US session closed in between)" in row
    assert "- Preferred market: US\n</user_identity>" in _identity_block(stack)


def test_two_parts_cannot_both_give_a_turns_calendar(installing):
    probe = AgentPart(name="probe", turn_calendar=FINANCE.turn_calendar)

    with pytest.raises(ValueError, match="'finance'.*'probe'"):
        installing((FINANCE, probe))


_PROFILE = {
    "name": "Li",
    "investment_profile": {"risk_level": "high"},
    "trading_permission": "approve_each",
}
_COUNTS = {"portfolio_count": 2, "watchlist_summary": "1:3", "prefs_set": True}
_FINANCE_SECTIONS = (
    "## Investment Profile",
    "## Financial Context",
    "## Trading Permission",
)


def _profile_part(name: str, **profile: Any) -> AgentPart:
    given = SimpleNamespace(
        turn_keys=(),
        fields=lambda snapshot: {},
        template_vars=lambda user_profile, counts: {},
        at_build=lambda user_profile, skills: {},
    )
    for key, value in profile.items():
        setattr(given, key, value)
    return AgentPart(name=name, profile=lambda: given)


def test_with_no_part_installed_the_profile_is_the_agents_own(installing):
    installing(())

    block = render_user_profile(_PROFILE, _COUNTS, main_agent_steering=True)
    snapshot = ProfileSnapshot(_PROFILE, _COUNTS, preferred_market="US")

    assert block.startswith("# User Profile") and "## Automations" in block
    assert not [heading for heading in _FINANCE_SECTIONS if heading in block]
    assert snapshot.fields() == {"Name": "Li"}
    assert turn_keys() == ()


@finance
def test_finance_gives_the_profile_its_lines_and_its_turn_keys():
    block = render_user_profile(_PROFILE, _COUNTS, main_agent_steering=True)
    fields = ProfileSnapshot(_PROFILE, _COUNTS, preferred_market="US").fields()

    assert all(heading in block for heading in _FINANCE_SECTIONS)
    assert fields.keys() == {
        "Name",
        "Preferred market",
        "Risk level",
        "Trading permission",
        "Portfolio holdings",
        "Watchlists",
        "Preferences set",
    }
    # After the server's own part's, in part order.
    assert turn_keys() == (*RUNTIME.profile().turn_keys, *TRADING_KEYS)


@pytest.mark.parametrize(("taken", "label"), [((), "Name"), ((FINANCE,), "Watchlists")])
def test_a_profile_label_already_given_is_refused(installing, taken, label):
    installing((*taken, _profile_part("probe", fields=lambda snapshot: {label: "x"})))

    with pytest.raises(ValueError, match=f"'probe'.*'{label}'"):
        ProfileSnapshot(_PROFILE, _COUNTS).fields()


@pytest.mark.parametrize(
    ("taken", "key"), [((), "role"), ((FINANCE,), "investment_lines")]
)
def test_a_profile_template_variable_already_set_is_refused(installing, taken, key):
    installing(
        (*taken, _profile_part("probe", template_vars=lambda profile, counts: {key: 1}))
    )

    with pytest.raises(ValueError, match=f"'probe'.*'{key}'"):
        render_user_profile(_PROFILE, _COUNTS, main_agent_steering=True)


def _counting(name: str, read: Any) -> AgentPart:
    return AgentPart(name=name, user_data_counts=read)


@pytest.mark.asyncio
async def test_with_no_part_installed_a_users_counts_answer_with_nothing(installing):
    installing(())

    assert await fetch_user_data_counts("user-1") == {}
    assert await fetch_user_data_counts(None) is None


@pytest.mark.asyncio
async def test_a_count_two_parts_both_return_is_refused(installing):
    read = AsyncMock(return_value={"holdings": 1})
    installing((_counting("one", read), _counting("two", read)))

    with pytest.raises(ValueError, match="'two'.*'holdings'.*'one'"):
        await fetch_user_data_counts("user-1")


@pytest.mark.asyncio
async def test_a_counts_read_that_fails_is_none(installing):
    installing(
        (
            _counting("one", AsyncMock(return_value={"holdings": 1})),
            _counting("two", AsyncMock(side_effect=RuntimeError("down"))),
        )
    )

    assert await fetch_user_data_counts("user-1") is None


@pytest.mark.asyncio
async def test_a_counts_read_that_answers_no_mapping_is_none(installing):
    installing((_counting("one", AsyncMock(return_value=[("holdings", 1)])),))

    assert await fetch_user_data_counts("user-1") is None


def test_with_no_pack_running_a_turn_has_no_inputs_and_finance_is_absent(deploy):
    deploy()

    assert turn_inputs(TurnIds("user-1", "ws-1", "thread-1", "run-1", 0)) == {}
    assert parts.installed() == (RUNTIME,)
    assert {"data-prep", "equity-analyst"} <= absent_subagents()


BASE_BUNDLES = [
    "alternative_data",
    "firecrawl",
    "langalpha_deliverables",
    "langalpha_service",
]
SHIPPED_BUNDLES = {
    "alternative-data",
    "firecrawl",
    "langalpha-deliverables",
    "langalpha-market-data",
    "langalpha-research",
    "langalpha-service",
    "yfinance",
}


def test_with_no_pack_running_only_the_bases_bundles_load(deploy):
    from harness.config.plugins import bundled_mcp_servers, bundled_skill_dirs, bundles

    deploy()

    assert [bundle.name for bundle in bundles()] == BASE_BUNDLES
    assert [server.name for server in bundled_mcp_servers()] == [
        "scrape",
        "monid",
        "firecrawl",
    ]
    assert [d.parent.name for d in bundled_skill_dirs()] == BASE_BUNDLES


def test_an_override_of_an_absent_packs_server_is_not_the_operators_own(deploy):
    from harness.config.utils import create_mcp_config

    data = {
        "tool_discovery_enabled": True,
        "servers": [
            {"name": "price_data", "transport": "http", "url": "http://data.test/mcp"},
            {"name": "scrape", "enabled": False},
        ],
    }

    deploy()
    without = {server.name: server for server in create_mcp_config(data).servers}
    assert "price_data" not in without
    assert without["scrape"].enabled is False

    deploy("finance")
    assert "price_data" in {server.name for server in create_mcp_config(data).servers}


def test_a_definition_named_after_an_absent_packs_subagent_is_left_out(deploy):
    from structlog.testing import capture_logs

    from harness.config.agent import SubagentConfig

    definitions = {"data-prep": SubagentConfig(model="m-deploy")}

    deploy()
    with capture_logs() as logs:
        without = SubagentRegistry(user_definitions=definitions)
    assert without.get("data-prep") is None
    assert "data-prep" not in without.list_all()
    assert [log["log_level"] for log in logs if log.get("name") == "data-prep"] == ["warning"]

    # With finance running, the same definition patches its built-in.
    deploy("finance")
    patched = SubagentRegistry(user_definitions=definitions).get("data-prep")
    assert patched is not None
    assert patched.model == "m-deploy"
    assert patched.description == builtin_subagents()["data-prep"].description


def test_with_no_pack_running_no_finance_skill_reaches_a_computer_or_a_listing(
    deploy,
):
    from harness.agent.middleware.skills.registry import skills_outside_sandbox
    from src.server.services.plugins.bundled import component_owners

    finance = {placed.skill.name for placed in FINANCE.skills()}
    deploy()

    assert finance <= skills_outside_sandbox()
    owners = component_owners()
    assert not finance & set(owners.skills)
    assert {"price_data", "yf_price"}.isdisjoint(owners.servers)


def test_an_absent_packs_bundles_and_skills_stay_reserved(deploy):
    from harness.config.plugins import bundles_on_disk
    from src.server.services.plugins.bundled import bundled_names
    from src.server.services.user_skills.validate import (
        _reserved_skill_names,
        reserved_for_a_command_only,
    )

    deploy()

    # And every bundle in a pack's own folder, which are all absent here.
    own_folders = {b.package for b in bundles_on_disk() if b.pack is not None}
    assert bundled_names() == SHIPPED_BUNDLES | own_folders
    reserved = _reserved_skill_names(None)
    for placed in FINANCE.skills():
        assert placed.skill.name in reserved
        assert reserved_for_a_command_only(placed.skill.name)
        if placed.skill.command:
            assert placed.skill.command in reserved


def test_with_finance_running_every_bundle_but_another_packs_own_loads(deploy):
    from harness.config.plugins import bundles, bundles_on_disk

    deploy("finance")

    assert [b.name for b in bundles()] == [
        b.name for b in bundles_on_disk() if b.pack in (None, "finance")
    ]


def test_the_web_app_skill_needs_the_dashboard_skill_only_with_finance(installing):
    installing(())
    assert builtin_skills()["interactive-dashboard"].requires == ()

    installing((FINANCE,))
    assert builtin_skills()["interactive-dashboard"].requires == ("dashboard-page",)
    # The agent's own definition is left as it is for a build without finance.
    assert builtin_skills(())["interactive-dashboard"].requires == ()


def test_a_skill_needed_by_no_skill_in_the_registry_is_refused(installing):
    placed = PlacedSkill(
        SkillDefinition(name="probe-skill", description="x"),
        after=None,
        needed_by=("no-such-skill",),
    )

    with pytest.raises(ValueError, match="'probe'.*'no-such-skill'"):
        installing((AgentPart(name="probe", skills=lambda: (placed,)),))


def test_a_bundle_two_parts_name_is_refused_even_when_one_is_absent(installing):
    probe = AgentPart(name="probe", bundles=lambda: ("yfinance",))

    with pytest.raises(ValueError, match="'finance'.*'yfinance'.*'probe'"):
        installing((probe,), absent=(FINANCE,))


def test_a_bundle_no_bundle_on_disk_has_is_logged_and_the_process_starts(
    installing, caplog
):
    # An operator may remove a pack's bundle to go without its servers.
    probe = AgentPart(name="probe", bundles=lambda: ("no-such-bundle",))

    with caplog.at_level("ERROR", logger="harness.agent.parts"):
        installing((probe,))

    assert parts.installed() == (probe,)
    assert "'probe'" in caplog.text and "'no-such-bundle'" in caplog.text


def test_every_bundle_a_pack_on_disk_names_is_under_plugins():
    from harness.config.plugins import bundles_on_disk
    from src.packs import available_packs

    on_disk = {bundle.package for bundle in bundles_on_disk()}
    for pack in available_packs().values():
        if pack.agent is not None and pack.agent.bundles is not None:
            assert set(pack.agent.bundles()) <= on_disk, pack.name
