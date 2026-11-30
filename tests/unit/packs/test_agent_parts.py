"""What a pack adds to an agent, and what an agent is without one."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel

from ptc_agent.agent import parts
from langchain.agents.middleware import AgentMiddleware

from ptc_agent.agent.middleware.provenance import ProvenanceMiddleware
from ptc_agent.agent.parts import AgentPart, RowBuild, ToolBuild, ToolSet
from ptc_agent.agent.subagents import SubagentRegistry, builtin_subagents
from ptc_agent.agent.subagents.assembly import subagent_compiler
from ptc_agent.agent.subagents.definition import SubagentDefinition
from ptc_agent.agent.subagents.tool_sets import tool_set_order, tool_word_sets
from src.packs.finance.agent import AGENT as FINANCE
from tests.unit.llms.test_request_lock import _graph_build_of

MARKET_DATA = [
    "get_quote",
    "get_daily_prices",
    "get_company_overview",
    "get_market_overview",
    "get_options_chain",
    "screen_stocks",
]


@pytest.fixture
def installing():
    """Install the given parts for one test, then the session's again."""
    before = parts.installed()
    yield parts.install
    parts.install(before)


def _tools() -> list[str]:
    return _graph_build_of("deepseek-flash", GenericFakeChatModel(messages=iter([])))[
        "tools"
    ]


def _finance_sets(*, market_watch: bool) -> tuple[ToolSet, ...]:
    config = SimpleNamespace(
        feature_enabled=lambda key: market_watch and key == "market_watch"
    )
    return FINANCE.tool_sets(ToolBuild(config=config, filesystem_backend=MagicMock()))


def test_an_agent_with_no_part_installed_has_none_of_finances_tools(installing):
    installing(())

    tools = _tools()

    assert not {"get_sec_filing", *MARKET_DATA} & set(tools)
    assert {"ExecuteCode", "Bash", "WebSearch"} <= set(tools)


def test_the_tests_build_the_agent_with_the_configured_packs():
    assert [part.name for part in parts.installed()] == ["finance"]
    assert {"get_sec_filing", *MARKET_DATA} <= set(_tools())


def test_finances_tools_keep_the_order_the_model_has_cached():
    (tool_set,) = _finance_sets(market_watch=True)

    assert tool_set.name == "finance"
    assert [tool.name for tool in tool_set.tools] == [
        "get_sec_filing",
        *MARKET_DATA,
        "watch_market",
    ]


def test_market_watch_is_bound_only_where_the_feature_is_on():
    (off,) = _finance_sets(market_watch=False)

    assert "watch_market" not in [tool.name for tool in off.tools]


def test_the_filing_tool_waits_for_the_computer_and_the_rest_do_not():
    """It writes the filing's text into the workspace."""
    (tool_set,) = _finance_sets(market_watch=False)

    assert tool_set.free_of_computer == (*MARKET_DATA, "watch_market")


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


def test_installing_replaces_what_was_installed(installing):
    one, two = AgentPart(name="one"), AgentPart(name="two")

    installing((one,))
    installing((two,))

    assert parts.installed() == (two,)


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


def test_market_watch_writes_rows_only_where_the_feature_is_on():
    def writers(*, on: bool) -> list[str]:
        config = SimpleNamespace(
            feature_enabled=lambda key: on and key == "market_watch"
        )
        return [
            type(w).__name__
            for w in FINANCE.row_writers(RowBuild(config=config, guidance="detailed"))
        ]

    assert writers(on=False) == []
    assert writers(on=True) == ["MarketWatchMiddleware"]


def test_with_no_part_installed_provenance_reads_only_its_own_tools(installing):
    installing(())

    extractors = ProvenanceMiddleware()._extractors

    assert not {"get_sec_filing", "get_quote"} & set(extractors)
    assert {"WebSearch", "WebFetch", "Read", "Grep", "ExecuteCode", "Bash"} <= set(
        extractors
    )


def test_finance_reads_the_sources_of_exactly_its_data_tools():
    assert set(FINANCE.provenance_extractors()) == {
        "get_sec_filing",
        *MARKET_DATA,
        "get_market_movers",
    }


def test_a_part_cannot_replace_one_of_provenances_own_extractors(installing):
    installing(
        (AgentPart(name="probe", provenance_extractors=lambda: {"Read": print}),)
    )

    with pytest.raises(ValueError, match="'Read'"):
        ProvenanceMiddleware()


def _orders() -> tuple[list[str], list[str], list[str]]:
    return list(builtin_subagents()), list(tool_word_sets()), list(tool_set_order())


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


def test_finances_subagents_are_the_ones_its_pack_defines():
    from src.packs.finance.subagents import SUBAGENTS

    assert FINANCE.subagents() == SUBAGENTS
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
    installing(
        (*taken, AgentPart(name="probe", subagents=lambda: (_probe_subagent(name),)))
    )

    with pytest.raises(ValueError, match=f"'probe'.*'{name}'"):
        builtin_subagents()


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
    installing((*taken, AgentPart(name="probe", tool_words=lambda: words)))

    with pytest.raises(ValueError, match=f"'probe'.*{named}"):
        tool_word_sets()
