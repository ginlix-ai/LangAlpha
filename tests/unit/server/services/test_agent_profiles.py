"""The agent profiles a bot runs with, and the tool ceiling its switches set.

Each test deploys the packs it is about (``deploy``): finance is on disk in
every session, the one that runs no pack included. A deployment of two packs
gets the second from a made-up pack on disk (``_two_packs``)."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import src.packs as packs
from harness.agent import parts
from harness.agent.bot_memory import BotMemory
from harness.agent.parts import AgentPart
from harness.agent.prompts import RegistryTools
from harness.agent.subagents.ceiling import ToolCeiling, turn_reach
from harness.agent.subagents.definition import SubagentDefinition
from src.packs import Pack
from src.server.agent_runtime.part import RUNTIME
from src.server.services import agent_profiles
from tests.unit.packs.test_agent_parts import MARKET_DATA, _build

FOCUS = "investment research agent"
DIRECT = "Financial Tools (Direct)"


def test_a_deployment_with_no_pack_has_general_alone_as_every_part(deploy):
    deploy()

    assert [p.name for p in agent_profiles.profiles()] == ["general"]
    assert agent_profiles.default_profile() == "general"
    assert agent_profiles.scope_parts(None) is None
    assert agent_profiles.scope_parts("general") is None
    # A bot's tool switches still have words to list.
    assert agent_profiles.tool_words("general") == ("web", "code", "shell")


def test_one_pack_gives_general_and_itself_and_runs_itself_by_default(deploy):
    deploy("finance")

    assert [p.name for p in agent_profiles.profiles()] == ["general", "finance"]
    assert agent_profiles.default_profile() == "finance"
    # The default is every installed part: no scope, today's agent.
    assert agent_profiles.scope_parts("finance") is None
    assert agent_profiles.scope_parts(None) is None
    assert agent_profiles.scope_parts("general") == (RUNTIME,)
    assert "market_data" in agent_profiles.tool_words("finance")
    assert agent_profiles.tool_words("general") == ("web", "code", "shell")
    assert agent_profiles.switches("finance") == ("connectors", "brokerages")
    assert agent_profiles.switches("general") == ("connectors",)


def _two_packs(deploy) -> None:
    """finance and a second pack with an agent part of its own."""
    second = Pack(name="notes", agent=AgentPart(name="notes"))
    deploy("finance", "notes", on_disk=(*packs.available_packs().values(), second))


def test_two_packs_give_all_which_runs_by_default(deploy):
    _two_packs(deploy)

    assert [p.name for p in agent_profiles.profiles()] == ["general", "finance", "notes", "all"]
    assert agent_profiles.get_profile("all").packs == ("finance", "notes")
    assert agent_profiles.default_profile() == "all"
    assert agent_profiles.scope_parts(None) is None
    assert agent_profiles.scope_parts("all") is None
    assert agent_profiles.scope_parts("finance") == (RUNTIME, packs.agent_parts()[0])
    assert [p.name for p in agent_profiles.scope_parts("notes")] == ["runtime", "notes"]
    assert "market_data" in agent_profiles.tool_words("all")
    assert "market_data" not in agent_profiles.tool_words("notes")
    # The profile carrying one pack is a scope the process put together.
    with parts.scope(agent_profiles.scope_parts("notes")):
        assert [p.name for p in parts.installed()] == ["runtime", "notes"]


@pytest.mark.parametrize("name", ["general", "all"])
def test_a_pack_named_after_a_profile_is_refused(name):
    assert not packs._is_pack_name(name)


def test_a_profile_no_pack_gives_now_runs_as_general(deploy, caplog):
    """Never as the default, which would give the bot the parts of packs its
    owner did not pick."""
    deploy("finance")

    with caplog.at_level(logging.WARNING):
        assert agent_profiles.scope_parts("research") == (RUNTIME,)
    assert "'research'" in caplog.text


def test_the_general_profile_builds_an_agent_with_no_pack_in_it(deploy):
    deploy("finance")
    whole = _build()

    with parts.scope(agent_profiles.scope_parts("general")):
        general = _build()

    assert FOCUS in whole.prompt and DIRECT in whole.prompt
    assert set(MARKET_DATA) <= set(whole.tools)
    assert FOCUS not in general.prompt and DIRECT not in general.prompt
    assert not set(MARKET_DATA) & set(general.tools)
    assert "market_watch" not in general.tools


def test_the_general_profile_leaves_a_packs_subagents_out_of_the_roster(deploy):
    """The roster is resolved for every installed part, before the turn's
    build; the build leaves out what its scope does not run."""
    from harness.agent.subagents import builtin_subagents, create_subagents
    from harness.agent.subagents.merge import ResolvedSubagents

    deploy("finance")
    builtins = builtin_subagents()
    custom = SubagentDefinition(name="equity-analyst", description="mine", source="custom")
    roster = ResolvedSubagents(
        definitions={"general-purpose": builtins["general-purpose"], "equity-analyst": builtins["equity-analyst"]},
        enabled=("general-purpose", "equity-analyst"),
    )
    compiler = SimpleNamespace(compile=lambda defn: defn.name)

    assert create_subagents(roster, compiler, "analyst") == ["general-purpose", "equity-analyst"]
    with parts.scope(agent_profiles.scope_parts("general")):
        assert create_subagents(roster, compiler, "analyst") == ["general-purpose"]
        mine = ResolvedSubagents(definitions={"equity-analyst": custom}, enabled=("equity-analyst",))
        assert create_subagents(mine, compiler, "analyst") == ["equity-analyst"]


def _settings(words_off=None, switches_off=None) -> SimpleNamespace:
    """A bot's stored tool settings, as the bot record keeps them."""
    return SimpleNamespace(words_off=words_off, switches_off=switches_off)


def test_switches_left_on_set_no_ceiling():
    assert agent_profiles.tool_ceiling(None) is None
    assert agent_profiles.tool_ceiling(_settings()) is None
    assert agent_profiles.tool_ceiling(_settings([], [])) is None
    assert agent_profiles.tool_ceiling(
        _settings(["web"], ["connectors", "brokerages"])
    ) == ToolCeiling(frozenset({"web"}), frozenset({"connectors", "brokerages"}))


def test_a_turn_scope_reads_the_bots_profile_and_switches(deploy):
    deploy("finance")
    memory = BotMemory("bot-1", in_home=True)
    bot = SimpleNamespace(profile_name="general", tools=_settings(["web"]), memory=memory)

    scope = agent_profiles.TurnScope.of(bot)

    assert scope.parts == (RUNTIME,)
    assert scope.ceiling == ToolCeiling(frozenset({"web"}))
    assert agent_profiles.TurnScope.of(None) is agent_profiles.EVERY_PART
    with scope.bound():
        assert parts.installed() == (RUNTIME,)
        assert parts.bot_memory() == memory
    assert parts.bot_memory() is None
    assert RUNTIME in parts.installed() and len(parts.installed()) > 1


def test_a_ceilings_words_cap_the_main_agent_and_its_subagents(deploy):
    deploy("finance")

    capped = _build(ceiling=ToolCeiling.of(["web", "market_data"], None))

    assert "ExecuteCode" in capped.tools and "Bash" in capped.tools
    assert "WebSearch" not in capped.tools and "WebFetch" not in capped.tools
    assert not set(MARKET_DATA) & set(capped.tools)
    # Its prompt describes none of the tools it lost.
    assert DIRECT not in capped.prompt and "get_quote" not in capped.prompt
    for name, tools in capped.subagent_tools.items():
        assert "WebSearch" not in tools, name
        assert not set(MARKET_DATA) & set(tools), name


@pytest.mark.parametrize("name", ["finance", "general"])
def test_a_ceiling_without_code_leaves_the_prompt_no_code_to_route_to(deploy, name):
    deploy("finance")

    with parts.scope(agent_profiles.scope_parts(name)):
        capped = _build(ceiling=ToolCeiling.of(["code"], None))

    assert "ExecuteCode" not in capped.tools
    for gone in ("ExecuteCode", "execute_code", "MCP (via Python)", "<data_processing>"):
        assert gone not in capped.prompt, gone


def test_a_ceiling_takes_the_tool_sets_above_it_off_a_definition(deploy):
    from harness.agent.subagents.ceiling import CeilingPlan

    deploy("finance")
    defn = SubagentDefinition(
        name="probe", description="probe", tools=["execute_code", "filesystem", "web_search"]
    )

    def plan(ceiling):
        return CeilingPlan.plan(ceiling, own_tools={}, given=(), skills=())

    capped = plan(ToolCeiling.of(["code"], ["brokerages"])).cap(defn)

    assert capped.tools == ["filesystem", "web_search"]
    assert capped.tools_narrowed
    # The prompt drops what code reaches through its own gate, not the cap.
    assert capped.sections == defn.sections
    assert capped.brokerages == "off"
    assert plan(None).cap(defn) is defn


_SERVERS = {
    "builtin": SimpleNamespace(url=None, source="builtin"),
    "mine": SimpleNamespace(url="https://mine.test", source="user"),
    "broker": SimpleNamespace(url="https://api.ibkr.com", source="user"),
}


def _reach(ceiling: ToolCeiling | None, servers=_SERVERS) -> frozenset[str] | None:
    return turn_reach(dict(servers), ceiling)


def _off(*switches: str) -> ToolCeiling | None:
    return ToolCeiling.of(None, switches)


def test_a_ceilings_connectors_and_brokerages_cap_the_servers(deploy):
    deploy("finance")

    assert _reach(None) is None
    assert _reach(_off()) is None
    assert _reach(_off("connectors")) == {"builtin", "broker"}
    assert _reach(_off("brokerages")) == {"builtin", "mine"}
    assert _reach(_off("connectors", "brokerages")) == {"builtin"}
    # A switch the turn's parts do not give is ignored.
    assert _reach(_off("satellites")) is None


def test_market_data_off_takes_finances_market_data_servers(deploy):
    from harness.config.plugins import bundle_servers

    deploy("finance")
    market = bundle_servers(["langalpha-market-data", "yfinance"])
    servers = {**_SERVERS, **{name: SimpleNamespace(url=None, source="builtin") for name in market}}

    assert market
    assert _reach(ToolCeiling.of(["market_data"], None), servers) == {"builtin", "mine", "broker"}
    assert _reach(ToolCeiling.of(["web"], None), servers) is None



@pytest.mark.parametrize("role", ["analyst", "chief_of_staff"])
def test_the_server_roster_follows_the_reach_on_a_build_with_other_computers(deploy, role):
    """A build that reaches other computers (the Chief of Staff's, a seated
    bot's) lists the turn's servers, not every server it was given."""
    deploy("finance")
    registry = RegistryTools(
        tools_by_server={name: [] for name in _SERVERS}, server_configs=dict(_SERVERS)
    )
    listed = []

    def fmt(_registry, *, mode, servers):
        listed.append(servers)
        return ""

    with (
        parts.scope(agent_profiles.scope_parts("general")),
        patch("harness.agent.agent.registry_servers", return_value=registry.servers()),
        patch("harness.agent.agent.read_registry_tools", return_value=registry),
        patch("harness.agent.prompts.formatter.format_registry_tools", side_effect=fmt),
    ):
        _build(role=role, computers=SimpleNamespace(user_computers=False, field="computer"))

    assert listed == [{"builtin", "mine"}]

def test_a_scope_takes_the_servers_of_a_class_only_a_left_out_part_tells_apart(deploy):
    """Under the general profile finance's order gate does not run, so a
    brokerage connection is out of the turn's reach."""
    deploy("finance")

    with parts.scope(agent_profiles.scope_parts("general")):
        assert _reach(None) == {"builtin", "mine"}


@pytest.mark.parametrize("name", ["general", "finance"])
def test_every_profile_is_put_together_at_start(deploy, name):
    deploy("finance")

    with parts.scope(agent_profiles.scope_parts(name)):
        assert RUNTIME in parts.installed()


def _bot(profile: str | None = None, *, words_off: tuple[str, ...] = ()):
    from src.server.models.bot import BotToolsSettings
    from src.server.services.bots.profile import BotTurn

    return BotTurn(
        name="Ada", handle="ada", description="", keeps_description=False,
        work_style="auto", reply_style="one_answer", hands_to=None, profile_name=profile,
        tools=BotToolsSettings(words_off=list(words_off)) if words_off else None,
    )


@pytest.mark.asyncio
async def test_a_bots_turn_resolves_its_config_under_its_profile(deploy):
    """The subagent roster is resolved before the build, so the resolve runs
    under the bot's scope too, read once for every model the turn tries."""
    from unittest.mock import AsyncMock

    from src.server.services.thread_agent import thread_resolver

    deploy("finance")
    seen = []

    async def resolve(*_args, **_kwargs):
        seen.append(parts.installed())
        return object()

    read = AsyncMock(return_value=_bot("general"))
    route = SimpleNamespace(workspace_id="ws-1", role="analyst")
    with (
        patch("src.server.services.bots.profile.read_bot_turn", read),
        patch("src.server.services.llm.config.resolve_llm_config", side_effect=resolve),
    ):
        resolver = thread_resolver(
            "u", "t", route, identity=SimpleNamespace(owner="u"),
            thread={
                "bot_id": "b", "bot_role": "conversation", "bot_chat_id": None,
                "workspace_shared_at": None,
            },
            is_byok=False,
        )
        await resolver(None)
        await resolver("other")

    assert seen == [(RUNTIME,), (RUNTIME,)]
    read.assert_awaited_once_with("b", user_id="u")


@pytest.mark.asyncio
async def test_a_thread_a_bot_handed_work_to_resolves_with_every_part():
    """As its build and run do (``conversation_bot_id``): it is not the
    bot's own conversation, so no bot is read."""
    from unittest.mock import AsyncMock

    from src.server.services.thread_agent import thread_resolver

    read = AsyncMock(return_value=_bot("general"))
    route = SimpleNamespace(workspace_id="ws-1", role="analyst")
    with (
        patch("src.server.services.bots.profile.read_bot_turn", read),
        patch("src.server.services.llm.config.resolve_llm_config", AsyncMock(return_value=object())),
    ):
        resolver = thread_resolver(
            "u", "t", route, identity=SimpleNamespace(owner="u"),
            thread={
                "bot_id": "b", "bot_role": "work", "bot_chat_id": None, "workspace_shared_at": None,
            },
            is_byok=False,
        )
        await resolver(None)

    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_turn_resolves_and_builds_from_one_read_of_its_bot(deploy):
    """A settings save between the resolve and the build changes neither: the
    turn's one read (``TurnBot``) is what both take, so the configuration its
    pin records is that of the roster it resolved."""
    from unittest.mock import AsyncMock, MagicMock

    from src.server.services.shared_workspaces.turn import TurnIdentity
    from src.server.services.thread_agent import AgentInputs, thread_resolver

    deploy("finance")
    # The first read sees General; a save then sets the default profile.
    read = AsyncMock(side_effect=[_bot("general"), _bot("finance")])
    seen = []

    async def resolve(*_args, **_kwargs):
        seen.append(parts.installed())
        return object()

    manager = MagicMock()
    manager.tool_view.return_value = MagicMock(turn_profile=None, mcp_registry={})
    with (
        patch("src.server.services.bots.profile.read_bot_turn", read),
        patch("src.server.services.llm.config.resolve_llm_config", side_effect=resolve),
        patch("src.server.services.workspace_manager.WorkspaceManager.get_instance", return_value=manager),
        patch("src.server.services.thread_agent.resolve_project_context", AsyncMock(return_value=None)),
        patch("src.server.services.thread_agent._chat_handle", AsyncMock(return_value=None)),
        patch("src.server.services.egress.direct_tools.direct_tools_for_turn", AsyncMock()),
    ):
        bot = await agent_profiles.TurnBot.read("b", user_id="u", chat=None)
        await thread_resolver(
            "u", "t", SimpleNamespace(workspace_id="ws-1", role="analyst"),
            identity=SimpleNamespace(owner="u"),
            thread={
                "bot_id": "b", "bot_role": "conversation", "bot_chat_id": None,
                "workspace_shared_at": None,
            },
            is_byok=False, bot=bot,
        )(None)
        inputs = await AgentInputs.read(
            SimpleNamespace(computer_id="c-1"), identity=TurnIdentity("u", "u", "u"),
            workspace_id="ws-1", thread_id="t", role="analyst", user_profile=None, bot=bot,
        )

    read.assert_awaited_once_with("b", user_id="u")
    assert seen == [(RUNTIME,)]
    assert inputs.scope.parts == (RUNTIME,) and inputs.bot.profile_name == "general"


def test_a_bot_on_the_default_profile_runs_the_ordinary_configuration(deploy):
    """Its pin compares as every thread pinned before pins recorded one
    (``release.configuration_of``): an untouched bot is not rebuilt."""
    from harness.agent.prompts import release

    for packs_run in ((), ("finance",)):
        deploy(*packs_run)
        default = agent_profiles.default_profile()
        for bot in (_bot(None), _bot(default), None):
            with agent_profiles.TurnScope.of(bot).bound():
                assert release.configuration() == release.UNSCOPED == release.configuration_of(None)
        with agent_profiles.TurnScope.of(_bot(default, words_off=("web",))).bound():
            assert release.configuration() != release.UNSCOPED
    deploy("finance")
    with agent_profiles.TurnScope.of(_bot("general")).bound():
        assert release.configuration() != release.UNSCOPED


OUTSIDE = {
    "bot_id": "b", "bot_role": "conversation", "bot_member_id": None,
    "bot_chat_id": "11111111-1111-4111-8111-11111111111A", "workspace_shared_at": None,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted", [False, True])
@pytest.mark.parametrize(
    ("thread", "saves_nothing"),
    [
        (OUTSIDE, True),
        # For a chat of the bot's own workspace, a private chat, and a
        # person's bot's.
        ({**OUTSIDE, "workspace_shared_at": "2026-12-20"}, False),
        ({**OUTSIDE, "bot_chat_id": None, "bot_member_id": "u"}, False),
        ({**OUTSIDE, "bot_chat_id": None}, False),
    ],
    ids=["outside", "own-chat", "private-chat", "persons-bot"],
)
async def test_the_thread_alone_says_a_turn_saves_nothing(thread, saves_nothing, deleted):
    """Whatever the bot's profile and tools, and with the bot gone since."""
    from unittest.mock import AsyncMock

    from harness.agent.prompts import release

    found = None if deleted else _bot("general")
    with patch("src.server.services.bots.profile.read_bot_turn", AsyncMock(return_value=found)):
        turn = await agent_profiles.TurnBot.of_thread(thread, user_id="u")
    assert turn.scope.saves_nothing is saves_nothing
    assert (turn.chat is not None and turn.chat.outside) is saves_nothing
    with turn.scope.bound():
        # A pin taken by a turn that saves is never read as one that does not.
        assert (release.configuration() != _configuration_of(found)) is saves_nothing


def _configuration_of(bot) -> object:
    from harness.agent.prompts import release

    with agent_profiles.TurnScope.of(bot).bound():
        return release.configuration()


def test_a_row_without_what_decides_it_is_refused_not_read_as_ordinary():
    from src.server.contracts.group_chat import chat_for, is_chat_conversation

    for missing in ("bot_chat_id", "workspace_shared_at"):
        row = {k: v for k, v in OUTSIDE.items() if k != missing}
        with pytest.raises(KeyError):
            chat_for(row)
    with pytest.raises(KeyError):
        is_chat_conversation({"bot_id": "b", "bot_role": "conversation"})
    assert chat_for(None) is None and not is_chat_conversation(None)


def test_a_turn_names_the_chats_its_conversation_lets_it():
    """For another workspace's chat that chat alone, for one of the bot's own
    workspace that workspace's, and anywhere else whatever its seats cover."""
    from src.server.contracts.group_chat import GroupBot, chat_for

    chat = OUTSIDE["bot_chat_id"]
    outside = GroupBot("b", "shared-x", "w", shared=True, chat=chat_for(OUTSIDE))
    assert outside.names(chat, "other")
    assert not outside.names("another", "other") and not outside.names("another", "w")
    inside = GroupBot(
        "b", "shared-x", "W", shared=True,
        chat=chat_for({**OUTSIDE, "workspace_shared_at": "2026-12-20"}),
    )
    assert inside.names(chat, "w") and inside.names("another", "w")
    assert not inside.names("another", "other")
    assert GroupBot("b", "u").names("another", "other")


def test_a_skill_command_outside_a_bots_profile_is_left_as_text(deploy):
    """Slash detection reads the skills under the turn's scope, as the build
    does: a General bot's ``/chart-layout`` is not stripped and then refused,
    but reaches the model as the person typed it, as an unknown command does."""
    from src.server.handlers.chat.request_prep import turn_skill_names
    from src.server.utils.skill_context import detect_slash_commands

    deploy("finance")
    config = SimpleNamespace()
    every = turn_skill_names(config, agent_profiles.EVERY_PART)
    general = turn_skill_names(config, agent_profiles.TurnScope.of(_bot("general")))
    typed = "/chart-layout fix the axis"

    assert "chart-layout" in every and "chart-layout" not in general
    assert [s.name for s in detect_slash_commands(typed, allowed_skills=every)[1]] == ["chart-layout"]
    assert detect_slash_commands(typed, allowed_skills=general) == (typed, [])


def test_a_skill_command_for_a_tool_set_a_bot_has_off_is_left_as_text(deploy):
    """The build leaves out a guide to tools the bot's limits take off, so
    detection does too: with market data off, ``/market-watch`` reaches the
    model as typed rather than stripped with nothing loaded."""
    from src.server.handlers.chat.request_prep import turn_skill_names

    deploy("finance")
    config = SimpleNamespace(feature_enabled=lambda feature: True)
    on = turn_skill_names(config, agent_profiles.TurnScope.of(_bot("finance")))
    off = turn_skill_names(
        config, agent_profiles.TurnScope.of(_bot("finance", words_off=("market_data",)))
    )
    assert "market-watch" in on and "market-watch" not in off


@pytest.mark.parametrize("words_off", [("web",), ("code",)], ids=["web-off", "code-off"])
def test_a_skill_command_for_a_server_a_bot_cannot_call_is_left_as_text(deploy, words_off):
    """web-scraping needs ``scrape``: web off takes the server, and code off
    every way to call one but a direct tool. Detection withholds the skill as
    the build does, so ``/web-scraping`` is not stripped and then refused."""
    from src.server.handlers.chat.request_prep import turn_skill_names

    deploy()
    config = SimpleNamespace(skill_servers={"web-scraping": frozenset({"scrape"})})
    registry = SimpleNamespace(
        get_all_tools=lambda: {"scrape": [], "x_api": []},
        connectors=dict.fromkeys(("scrape", "x_api")),
    )

    def names(bot):
        return turn_skill_names(config, agent_profiles.TurnScope.of(bot), mcp_registry=registry)

    assert "web-scraping" in names(_bot())
    assert "web-scraping" not in names(_bot(words_off=words_off))
