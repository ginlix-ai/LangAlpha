"""What a turn's tool ceiling leaves its agents: the bundled servers a word
takes off with its tools, a shell's reach where code is off, the skills
those servers carry, the servers a registry of direct tools alone holds, and
the prompt that describes no tool the ceiling took."""

from __future__ import annotations

import json
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from harness.agent.middleware.skills import SkillsMiddleware
from harness.agent.prompts import RegistryTools, get_loader
from harness.agent.subagents.ceiling import (
    ToolCeiling,
    registry_servers,
    shell_reach,
    turn_reach,
)
from harness.config import plugins
from harness.config.core import MCPServerConfig
from tests.unit.packs.test_agent_parts import _build

finance = pytest.mark.pack("finance")

WEB = ToolCeiling.of(["web"], None)
#: The shipped servers web search and fetch go off with, and one beside
#: them that stays: Monid's channels are their own source, not the web's.
SERVERS = {
    "firecrawl": None,
    "scrape": None,
    "monid": None,
    "mine": SimpleNamespace(url="https://mine.test", source="user"),
}


def test_web_off_takes_the_shipped_web_servers_and_leaves_monid(deploy):
    deploy()

    assert plugins.server_tool_words()["firecrawl"] == "web"
    assert plugins.server_tool_words()["scrape"] == "web"
    assert "monid" not in plugins.server_tool_words()
    assert turn_reach(dict(SERVERS), WEB) == {"monid", "mine"}
    assert turn_reach(dict(SERVERS), None) is None
    # A word that takes nothing this turn holds leaves every server.
    assert turn_reach({"monid": None}, WEB) is None


def test_a_users_server_of_a_bundled_servers_name_stays(deploy):
    deploy()
    servers = {**SERVERS, "scrape": SimpleNamespace(url="https://s.test", source="user")}

    assert turn_reach(servers, WEB) == {"monid", "mine", "scrape"}


@finance
def test_market_data_off_takes_finances_servers_by_their_own_word(deploy):
    deploy("finance")
    words = plugins.server_tool_words()
    market = {name for name, word in words.items() if word == "market_data"}

    assert market == {
        "price_data", "fundamentals", "macro", "options",
        "yf_price", "yf_market", "yf_fundamentals", "yf_analysis",
    }
    servers = {**SERVERS, **dict.fromkeys(market)}
    assert turn_reach(servers, ToolCeiling.of(["market_data"], None)) == set(SERVERS)


@pytest.fixture
def bundle_dir(tmp_path, monkeypatch):
    """``plugins/`` replaced by a folder of one bundle per test, written by
    the returned function with the word its one server names."""
    monkeypatch.setattr(plugins, "BUNDLES_DIR", tmp_path)
    plugins._accepted.cache_clear()

    def write(word: str) -> None:
        bundle = tmp_path / "probe"
        bundle.mkdir()
        (bundle / "plugin.json").write_text(json.dumps({
            "name": "probe",
            "extensions": {"ai.langalpha": {"servers": {"probe": {"tool_word": word}}}},
        }))
        (bundle / "mcp.json").write_text(json.dumps({
            "mcpServers": {"probe": {"type": "streamable-http", "url": "https://probe.test/mcp"}}
        }))

    yield write
    plugins._accepted.cache_clear()


def test_a_server_naming_a_word_nothing_defines_is_not_loaded(deploy, bundle_dir, caplog):
    deploy()
    bundle_dir("satellites")

    with caplog.at_level(logging.ERROR):
        assert [s.name for s in plugins.read_bundled_servers().servers] == []
    assert "'satellites'" in caplog.text
    assert plugins.server_tool_words() == {}


def test_a_word_of_a_pack_that_does_not_run_is_ignored(deploy, bundle_dir):
    """Finance is on disk in every session, so its word is known when it
    does not run: the server loads and no switch takes it off."""
    deploy()
    bundle_dir("market_data")

    assert [s.name for s in plugins.read_bundled_servers().servers] == ["probe"]
    assert plugins.server_tool_words() == {}
    assert turn_reach({"probe": None}, ToolCeiling.of(["market_data"], None)) is None


def test_a_server_two_bundles_declare_is_the_first_ones(deploy, tmp_path, monkeypatch, caplog):
    """The first declaration of a name is the one read in and the later one
    is dropped, so its word and its bundle are the first one's: the later
    bundle's word does not take it off, and leaving that bundle out of a
    turn does not take it either."""
    for package, word in (("alpha", None), ("beta", "web")):
        bundle = tmp_path / package
        bundle.mkdir()
        meta = {"tool_word": word} if word else {}
        (bundle / "plugin.json").write_text(json.dumps({
            "name": package,
            "extensions": {"ai.langalpha": {"servers": {"dup": meta}}},
        }))
        (bundle / "mcp.json").write_text(json.dumps({
            "mcpServers": {"dup": {"type": "streamable-http", "url": f"https://{package}.test/mcp"}}
        }))
    monkeypatch.setattr(plugins, "BUNDLES_DIR", tmp_path)
    plugins._accepted.cache_clear()
    try:
        deploy()
        with caplog.at_level(logging.ERROR):
            read = plugins.read_bundled_servers()
        assert [s.url for s in read.servers] == ["https://alpha.test/mcp"]
        assert "already declared by alpha/dup" in caplog.text

        assert plugins.server_tool_words() == {}
        assert turn_reach({"dup": None}, WEB) is None
        assert plugins.bundle_servers(["beta"]) == frozenset()
        assert plugins.bundle_servers(["alpha"]) == {"dup"}
    finally:
        plugins._accepted.cache_clear()


def _registry(servers: dict[str, list[str]]) -> RegistryTools:
    return RegistryTools(
        tools_by_server={name: [{"name": t} for t in tools] for name, tools in servers.items()},
        server_configs={},
    )


def _built(ceiling, *, servers, direct=(), **config):
    """A main agent's build over a registry of ``servers``, with what each
    Bash it made may reach and what its skills withheld."""
    from harness.agent import agent as agent_module
    from harness.agent.middleware.skills import registry as skills_module

    bash_reach, withheld = [], []
    make_bash, effective = (
        agent_module.create_execute_bash_tool,
        skills_module.build_effective_skill_registry,
    )

    def bash(*args, **kwargs):
        bash_reach.append(kwargs.get("allowed_servers"))
        return make_bash(*args, **kwargs)

    def skills(**kwargs):
        withheld.append(kwargs["withheld"])
        return effective(**kwargs)

    registry = _registry(servers)
    mcp_registry = MagicMock()
    mcp_registry.connectors = dict.fromkeys(servers)
    with (
        patch("harness.agent.agent.registry_servers", return_value=registry.servers()),
        patch("harness.agent.agent.read_registry_tools", return_value=registry),
        patch("harness.agent.agent.create_execute_bash_tool", side_effect=bash),
        patch.object(skills_module, "build_effective_skill_registry", side_effect=skills),
    ):
        built = _build(ceiling=ceiling, mcp_registry=mcp_registry, **config)
    built.bash_reach = bash_reach
    built.withheld = withheld[0]
    return built


def test_without_code_the_main_agents_bash_reaches_no_server(deploy):
    """A script Bash runs could import the wrappers, so with code off it
    reaches none, as a subagent's shell without code does."""
    deploy()
    servers = {"monid": ["run_channel"]}

    open_ = _built(None, servers=servers)
    shell_only = _built(ToolCeiling.of(["code"], None), servers=servers)

    assert open_.bash_reach and all(reach is None for reach in open_.bash_reach)
    assert "Bash" in shell_only.tools and "ExecuteCode" not in shell_only.tools
    assert shell_only.bash_reach and all(reach == frozenset() for reach in shell_only.bash_reach)


def test_the_shell_reach_rule_is_codes_reach_or_none():
    assert shell_reach(None, code=True) is None
    assert shell_reach(frozenset({"a"}), code=True) == {"a"}
    assert shell_reach(None, code=False) == frozenset()


@pytest.mark.parametrize(
    "ceiling, withheld",
    [(None, False), (WEB, True), (ToolCeiling.of(["code"], None), True)],
    ids=["open", "web-off", "code-off"],
)
def test_a_skill_goes_with_the_server_it_needs(deploy, ceiling, withheld):
    """web-scraping needs ``scrape``: web off takes the server, and code off
    every way the main agent had to call it. alt-data needs ``monid``, which
    web off leaves."""
    deploy()

    built = _built(
        ceiling,
        servers={"scrape": ["scrape_page"], "monid": ["run_channel"]},
        skill_servers={"web-scraping": frozenset({"scrape"}), "alt-data": frozenset({"monid"})},
    )

    assert ("web-scraping" in built.withheld) is withheld
    assert ("alt-data" in built.withheld) is (withheld and ceiling is not WEB)


@pytest.mark.parametrize("ceiling, offered", [(None, True), (WEB, False)], ids=["open", "web-off"])
def test_a_subagent_reads_no_skill_of_a_server_the_turn_cannot_reach(deploy, ceiling, offered):
    from harness.agent.context_stack import SubagentContext
    from harness.agent.subagents.compiler import SubagentCompiler
    from harness.agent.subagents.definition import SubagentDefinition
    from tests.unit.harness.agent._subagent_baseline import baseline_text

    deploy()
    registry = _registry({"scrape": ["scrape_page"], "monid": ["run_channel"]})
    skills = SkillsMiddleware(skill_registry={})
    discovered = [{"name": "web-scraping", "description": "from disk"}]

    def manifest(state, withheld):
        return skills.build_manifest({**state, "discovered_skills": discovered}, withheld)

    compiler = SubagentCompiler(
        skill_servers={"web-scraping": frozenset({"scrape"})},
        context=SubagentContext(skills=manifest),
        reach=turn_reach(registry.servers(), ceiling),
        registry=lambda: registry,
    )
    spec = compiler.compile(
        SubagentDefinition(name="reader", description="d", tools=["execute_code", "bash"])
    )

    assert ("**web-scraping**" in baseline_text(spec)) is offered


class _DirectOnly:
    """A registry whose one server is bound as direct tools alone: a config
    and no wrapper's tools."""

    def __init__(self, source: str) -> None:
        self.config = SimpleNamespace(
            mcp=SimpleNamespace(
                servers=[MCPServerConfig(name="desk", transport="http", url="https://desk.test", source=source)]
            )
        )

    def get_all_tools(self):
        return {}


@pytest.mark.parametrize("source", ["builtin", "user"])
def test_a_direct_only_server_stays_in_a_restricted_turns_reach(deploy, source):
    deploy()
    registry = _DirectOnly(source)

    assert set(registry_servers(registry)) == {"desk"}
    assert turn_reach(registry_servers(registry), ToolCeiling.of(None, ["satellites"])) is None
    reach = turn_reach(registry_servers(registry), ToolCeiling.of(None, ["connectors"]))
    assert reach == ({"desk"} if source == "builtin" else set())


SHELL_TEXT = (
    "Files, search, shell",
    "run it with `Bash`",
    "Inline vs. file-based execution",
    "Don't use Bash for file ops",
)


def test_a_ceiling_without_shell_leaves_the_prompt_no_shell(deploy):
    deploy()

    whole = _build()
    capped = _build(ceiling=ToolCeiling.of(["shell"], None))

    assert "Bash" in whole.tools and "Bash" not in capped.tools
    for text in SHELL_TEXT:
        assert text in whole.prompt, text
        assert text not in capped.prompt, text
    # Code still runs without a shell, so a kept script still takes relative paths.
    assert "in a script, to the working directory" in capped.prompt


def test_no_agent_of_a_turn_without_a_shell_is_told_to_run_la(deploy):
    """A Drive refusal tells a caller with Bash to run ``la``: with the
    ceiling taking Bash off, neither the main agent nor a subagent whose
    definition lists it has one."""
    from harness.agent import agent as agent_module

    deploy()
    calls = []
    backend = agent_module.build_filesystem_backend

    def capture(**kwargs):
        calls.append(kwargs["call"])
        return backend(**kwargs)

    def can_run_la(ceiling):
        calls.clear()
        with patch.object(agent_module, "build_filesystem_backend", side_effect=capture):
            built = _build(ceiling=ceiling)
        (call,) = calls
        return {
            agent: call.for_call({"metadata": {"subagent_type": agent}}).can_run_la
            for agent in ("main", "general-purpose")
        }, built

    whole, _ = can_run_la(None)
    capped, built = can_run_la(ToolCeiling.of(["shell"], None))

    assert whole == {"main": True, "general-purpose": True}
    assert "Bash" not in built.tools
    assert capped == {"main": False, "general-purpose": False}


@pytest.mark.parametrize("off", [{"bash_enabled": False}, {"bash_enabled": False, "code_enabled": False}])
@pytest.mark.parametrize("guidance", ["lean", "detailed"])
def test_the_chief_of_staff_runs_la_only_with_a_shell(off, guidance):
    """Without Bash nothing runs ``la``, so the role names none of its
    commands and says what is left: the hand-off and the notebooks."""
    def prompt(**kwargs):
        return get_loader().get_system_prompt(
            current_time="2026-12-19 09:00 ET",
            role="chief_of_staff",
            guidance=guidance,
            scratchpad_enabled=True,
            **kwargs,
        )

    assert "with `la` from Bash;" in prompt()
    # A part's example rows are its own to gate.
    role = prompt(**off).split("<role>")[1].split("</role>")[0].split("## Examples")[0]
    assert "`la " not in role and "ls .." not in role
    assert "You have no Bash here, so you cannot run `la`." in role
    assert "delegate_to_analyst" in role and "`agent.md`" in role
    assert "A relative path starts with a folder name, never with `/`." in prompt(**off)
    # A part's example rows gate their own `la` rows on the shell too.
    role_off = prompt(**off).split("<role>")[1].split("</role>")[0]
    assert "`la " not in role_off and "Create the workspace" not in role_off


@finance
def test_market_data_off_withholds_the_market_watch_guide(deploy):
    deploy("finance")

    def registry(built):
        (skills,) = [
            m for m in built.built["middleware"] if isinstance(m, SkillsMiddleware)
        ][:1]
        return skills.skill_registry

    on = {"market_watch": True}
    assert "market-watch" in registry(_build(features=on))
    capped = _build(ceiling=ToolCeiling.of(["market_data"], None), features=on)
    assert "market-watch" not in registry(capped)
    assert "watch_market" not in capped.tools


@finance
def test_the_chief_of_staff_quotes_no_price_without_market_data(deploy):
    deploy("finance")

    def prompt(finance_enabled):
        return get_loader().get_system_prompt(
            current_time="2026-12-19 09:00 ET",
            role="chief_of_staff",
            finance_enabled=finance_enabled,
        )

    for row in ('"What did NVDA close at?"', '"Is MSFT expensive right now?"'):
        assert row in prompt(True), row
        assert row not in prompt(False), row
    assert '"Run a full valuation of NVDA"' in prompt(False)
