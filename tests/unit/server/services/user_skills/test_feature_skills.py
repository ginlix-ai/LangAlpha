"""A shipped skill reaches a computer only while its owner meets what it
needs (``SkillNeeds``): read from the bundle once, resolved into one
``Audience`` per request (the owner's features as the server resolves the
account's, a shared workspace's holder through its organization) and judged
by one rule, so the turn and the listings agree, with the delivery signature
moving when a feature does."""

from __future__ import annotations

import contextlib
import json
import types
from dataclasses import replace
from unittest.mock import AsyncMock, patch

import pytest

from harness.config import plugins
from harness.config.plugins import SkillNeeds
from src.config.features import KB_FEATURES, knows_kb
from src.server.database.shared_workspaces import SharedRow
from src.server.services import features
from src.server.services.account_contract import Account, Org
from src.server.services.user_skills import audience, materialize
from src.server.services.user_skills.audience import Audience, computer_withheld_skills

USER = "b7000000"
HOLDER = "shared-00000000-0000-4000-8000-000000000000"
NEEDS = {"pdf": SkillNeeds(features=frozenset({"org_library"}))}
BOTH = {"org_library": True, "drive": True}
NO_KB = {"org_library": False, "drive": True}


# --- the declaration -------------------------------------------------------------


@pytest.fixture
def bundles_dir(monkeypatch, tmp_path):
    root = tmp_path / "plugins"
    root.mkdir()
    monkeypatch.setattr(plugins, "BUNDLES_DIR", root)
    plugins._skill_needs.cache_clear()
    yield root
    plugins._skill_needs.cache_clear()


def _bundle(root, name, skills, *, carries=None):
    folder = root / name
    folder.mkdir()
    manifest = {"name": name, "extensions": {"ai.langalpha": {"skills": skills}}}
    (folder / "plugin.json").write_text(json.dumps(manifest))
    for skill in skills if carries is None else carries:
        (folder / "skills" / skill).mkdir(parents=True)
        (folder / "skills" / skill / "SKILL.md").write_text("body")


def test_a_bundle_declares_the_features_a_skill_needs(bundles_dir):
    _bundle(bundles_dir, "a", {
        "kb": {"needs_features": ["org_library", "drive"]},
        "own": {"needs_own_data": True},
    })
    assert plugins.skill_needs() == {
        "kb": SkillNeeds(features=frozenset({"org_library", "drive"})),
        "own": SkillNeeds(own_data=True),
    }


@pytest.mark.parametrize(
    "declared",
    [
        {"needs_servers": "ledger"},
        {"needs_servers": [""]},
        {"needs_servers": None},
        {"needs_features": "drive"},
        {"needs_features": []},
        {"needs_features": ["drive", ""]},
        {"needs_features": [3]},
        {"needs_features": None},
        # The keys with no ``needs_features`` block around them.
        ["org_library", "drive"],
        "drive",
    ],
)
def test_a_declaration_that_does_not_read_withholds_the_skill_from_everyone(
    bundles_dir, declared
):
    _bundle(bundles_dir, "a", {"kb": declared})
    assert plugins.skill_needs() == {"kb": SkillNeeds(readable=False)}


def test_a_bundle_declares_only_for_the_skills_it_carries(bundles_dir):
    _bundle(bundles_dir, "a", {}, carries=["kb"])
    _bundle(
        bundles_dir, "b",
        {"kb": {"needs_own_data": True}, "own": {"needs_features": ["drive"]}},
        carries=["own"],
    )
    assert plugins.skill_needs() == {"own": SkillNeeds(features=frozenset({"drive"}))}


# --- the rule --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("needs", "who", "withheld"),
    [
        (SkillNeeds(features=frozenset({"org_library"})), Audience({}, flags=NO_KB), True),
        (SkillNeeds(features=frozenset({"org_library"})), Audience({}, flags=BOTH), False),
        # An auth-service blip: withholding on it would re-sync the computer
        # and move the skills block, then put both back next turn.
        (SkillNeeds(features=frozenset({"org_library"})), Audience({}, flags=None), False),
        (SkillNeeds(readable=False), Audience({}, flags=BOTH), True),
        (SkillNeeds(readable=False), Audience({}, flags=None), True),
        (SkillNeeds(own_data=True), Audience({}, holder=True, flags=BOTH), True),
        (SkillNeeds(own_data=True), Audience({}, flags=BOTH), False),
        (SkillNeeds(servers=frozenset({"x"})), Audience({}, servers_without=frozenset({"x"})), True),
        (SkillNeeds(servers=frozenset({"x"})), Audience({}, servers_without=frozenset({"y"})), False),
    ],
)
def test_one_rule_judges_every_need(needs, who, withheld):
    who = replace(who, needs={"s": needs})
    assert computer_withheld_skills(who) == ({"s"} if withheld else set())


# --- whose features --------------------------------------------------------------


@pytest.fixture
def needs(monkeypatch):
    # One skill needing the knowledge base, shipped beside no server.
    monkeypatch.setattr(audience, "shipped_skill_needs", lambda: dict(NEEDS))


def _flags(flags):
    return patch.object(audience, "owner_flags", AsyncMock(return_value=flags))


async def _withheld(owner_id, **held):
    return computer_withheld_skills(await audience.skill_audience(owner_id, **held))


@pytest.mark.asyncio
async def test_an_owners_features_are_read_once(needs):
    with _flags(NO_KB) as read:
        assert await _withheld(USER) == {"pdf"}
    read.assert_awaited_once_with(USER, shared=None, sender=None)


@pytest.mark.asyncio
async def test_flags_the_caller_holds_are_not_read_again(needs):
    with _flags(BOTH) as read:
        assert await _withheld(USER, flags=NO_KB) == {"pdf"}
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_no_skill_needing_a_feature_reads_nothing(monkeypatch):
    monkeypatch.setattr(audience, "shipped_skill_needs", dict)
    with _flags(BOTH) as read:
        assert await _withheld(USER) == frozenset()
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_with_no_owner_every_skill_a_feature_limits_is_left_out(needs):
    assert "pdf" in await _withheld(None)


SHARED = SharedRow(
    workspace_id="w", holder_id=HOLDER, org_id="o1", everyone=False, created_by="u",
    share_out="members", team_ids=("t1",),
)


def _holders_org(accounts):
    return (
        patch("src.server.services.membership.teams_door_open", lambda: True),
        patch("src.server.services.features.org_flags", lambda a: dict(a.features)),
        patch(
            "src.server.database.shared_workspaces.shared_of_holder",
            AsyncMock(return_value=SHARED),
        ),
        patch(
            "src.server.database.shared_workspaces.list_members",
            AsyncMock(return_value=[{"user_id": u} for u in accounts]),
        ),
        patch("src.server.database.shared_workspaces.thread_starters", AsyncMock(return_value=[])),
        patch(
            "src.server.services.account.account_for",
            AsyncMock(side_effect=lambda user_id: accounts.get(user_id)),
        ),
        patch.object(features, "_platform_context", AsyncMock(side_effect=AssertionError)),
    )


def _org(org_id="o1", features=("teams", "drive", "org_library")):
    return Account(org=Org(org_id, "Acme"), features={k: True for k in features})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("accounts", "withheld"),
    [
        ({"u": _org()}, frozenset()),
        ({"u": _org(features=("teams", "drive"))}, {"pdf"}),
        # Its maker left; a member still in the organization speaks for it.
        ({"u": _org("o2"), "m": _org()}, frozenset()),
        # No account could be read: the answer is unknown, so it stays.
        ({"u": None}, frozenset()),
        ({"u": None, "m": _org(features=("teams", "drive"))}, {"pdf"}),
    ],
)
async def test_a_holder_reads_its_organizations_grants(needs, accounts, withheld):
    with contextlib.ExitStack() as stack:
        for patched in _holders_org(accounts):
            stack.enter_context(patched)
        assert await _withheld(HOLDER) == withheld


@pytest.mark.asyncio
async def test_a_shared_turn_reads_its_holders_features_through_its_sender(needs):
    """The turn holds the workspace's row and its sender's account, so it
    reads no row and no member list; the computer's sync, which holds
    neither, reads both."""
    from src.server.services.llm import config as llm_config

    accounts = {"u": _org(features=("teams", "drive")), "s": _org()}
    with contextlib.ExitStack() as stack:
        for patched in _holders_org(accounts):
            stack.enter_context(patched)
        row = stack.enter_context(patch(
            "src.server.database.shared_workspaces.shared_of_holder",
            AsyncMock(return_value=SHARED),
        ))
        members = stack.enter_context(patch(
            "src.server.database.shared_workspaces.list_members",
            AsyncMock(return_value=[{"user_id": u} for u in accounts]),
        ))
        read = stack.enter_context(patch(
            "src.server.services.account.account_for",
            AsyncMock(side_effect=lambda user_id: accounts.get(user_id)),
        ))
        stack.enter_context(patch.object(
            llm_config, "effective_flags_for_user", AsyncMock(return_value={})
        ))
        stack.enter_context(patch.object(materialize, "load_user_skill_bundle", _bundle_v1))
        stack.enter_context(patch(
            "src.server.services.user_skills.load_user_skill_bundle", _bundle_v1
        ))

        config = types.SimpleNamespace()
        await llm_config.load_user_context(
            config, "s", "w", {}, owner_id=HOLDER, shared=SHARED
        )
        # The sender speaks for the organization, which has the knowledge base.
        assert "pdf" not in config.withheld_skills
        # Its knowledge bases follow the holder's features, read once with
        # its skills, not the sender's own, which have them off.
        assert knows_kb(config.holder_features) and not knows_kb(config.features)
        assert (row.await_count, members.await_count) == (0, 0)
        assert [c.args for c in read.await_args_list] == [("s",)]

        # The sync: one row read, one member list, then its people read
        # together, whoever made it first.
        read.reset_mock()
        assert "pdf" in await _withheld(HOLDER)
        assert (row.await_count, members.await_count) == (1, 1)
        assert [c.args for c in read.await_args_list] == [("u",), ("s",)]


def _door_shut(monkeypatch):
    """The real resolver as an open-source deployment runs it: the teams door
    shut, so no account is in an organization."""
    monkeypatch.setattr("src.server.services.membership.teams_door_open", lambda: False)
    monkeypatch.setattr(features, "_get_overrides", AsyncMock(return_value={}))
    monkeypatch.setattr(
        "src.server.database.shared_workspaces.shared_of_holder", AsyncMock(return_value=SHARED)
    )


@pytest.mark.asyncio
async def test_with_the_teams_door_shut_a_skill_needing_an_organization_is_withheld(
    needs, monkeypatch
):
    _door_shut(monkeypatch)
    assert "pdf" in await _withheld(USER)
    assert "pdf" in await _withheld(HOLDER)


@pytest.mark.asyncio
async def test_a_subagents_skill_names_leave_out_what_the_computer_is_not_given(needs):
    from src.server.services.subagents import context

    assert "pdf" not in await context._skill_names(USER, NO_KB, [], None)


def test_a_users_own_skill_of_a_withheld_builtins_name_stays():
    """Only the built-in is withheld: a user's skill saved under its name
    before it shipped stays, as it shadows the built-in where nothing is."""
    from harness.agent.middleware.skills import build_effective_skill_registry

    own = types.SimpleNamespace(name="pdf", description="Mine", command="pdf")
    for withheld in (frozenset(), frozenset({"pdf"})):
        registry = build_effective_skill_registry(
            user_skills=[own], user_skill_dir="/skills/v1", withheld=withheld
        )
        assert registry["pdf"].description == "Mine"
    assert "pdf" not in build_effective_skill_registry(withheld={"pdf"})


@pytest.mark.asyncio
async def test_the_sync_keeps_a_users_own_skill_of_a_withheld_builtins_name(tmp_path):
    from harness.core.sandbox.assets import _collect_local_skill_names

    builtin, own = tmp_path / "builtin", tmp_path / "own"
    for root in (builtin, own):
        (root / "pdf").mkdir(parents=True)
        (root / "pdf" / "SKILL.md").write_text("body")
    roots = [str(builtin), str(own)]
    assert await _collect_local_skill_names(roots, disabled=frozenset({"pdf"})) == set()
    assert await _collect_local_skill_names(
        roots, disabled=frozenset({"pdf"}), managed_root=str(own)
    ) == {"pdf"}


# --- every view agrees -----------------------------------------------------------


async def _bundle_v1(user_id, workspace_id=None):
    return materialize.UserSkillBundle(
        dir="/skills/v1", skills=(), account_disabled_builtins=frozenset()
    )


@pytest.mark.asyncio
async def test_the_turn_and_the_signature_follow_the_owners_features(needs, monkeypatch):
    from src.server.services.llm import config as llm_config

    from src.server.services import user_skills

    monkeypatch.setattr(materialize, "load_user_skill_bundle", _bundle_v1)
    monkeypatch.setattr(user_skills, "load_user_skill_bundle", _bundle_v1)

    async def turn(flags):
        config = types.SimpleNamespace()
        with patch.object(llm_config, "effective_flags_for_user", AsyncMock(return_value=flags)):
            await llm_config.load_user_context(config, USER, None, {})
        return config, config.skills_signature

    off, off_signature = await turn(NO_KB)
    on, on_signature = await turn(BOTH)
    assert "pdf" in off.withheld_skills and "pdf" not in on.withheld_skills
    assert off_signature != on_signature

    from src.server.handlers.chat.request_prep import turn_skill_names

    assert "pdf" not in turn_skill_names(off)
    assert "pdf" in turn_skill_names(on)

    with _flags(NO_KB):
        synced = await materialize.sandbox_skill_sync_params(USER)
    assert "pdf" in synced["withheld_skills"]


@pytest.mark.asyncio
async def test_the_skills_page_lists_what_the_computer_is_given(needs):
    from src.server.services.user_skills import listing

    with _flags(NO_KB):
        assert "pdf" not in {s["name"] for s in await listing.offered_platform_skills(USER)}
    with _flags(BOTH):
        assert "pdf" in {s["name"] for s in await listing.offered_platform_skills(USER)}
    assert "pdf" not in {s["name"] for s in await listing.offered_platform_skills(None)}


def test_the_shipped_declarations_name_features_the_catalog_has():
    from src.config.features import feature_catalog

    declared = plugins.skill_needs()
    # What ``knows_kb`` checks: the knowledge base's flag and the Drive.
    assert declared["knowledge-base"] == SkillNeeds(features=frozenset(KB_FEATURES))
    for name, needs in declared.items():
        assert needs.readable and needs.features <= set(feature_catalog()), name


@pytest.mark.asyncio
async def test_with_the_teams_door_shut_the_knowledge_base_skill_is_withheld(monkeypatch):
    """The shipped declaration and the real resolver, as an open-source
    deployment runs them."""
    _door_shut(monkeypatch)
    assert "knowledge-base" in await _withheld(USER)
    assert "knowledge-base" in await _withheld(HOLDER)


@pytest.mark.asyncio
@pytest.mark.parametrize("cause", ["credentials", "omitted", "config", "account", "discovery", "enabled"])
async def test_skill_follows_its_server(bundles_dir, monkeypatch, cause):
    from harness.config.utils import create_mcp_config
    from src.server import runtime
    from src.server.database.account_disables import AccountDisables
    from src.server.services.egress.platform_accounts import disable_unreachable_platform_servers

    _bundle(bundles_dir, "catalog", {"lookup": {}, "guide": {"needs_servers": []}})
    folder = bundles_dir / "catalog"
    manifest = json.loads((folder / "plugin.json").read_text())
    auth = "unknown_ticket" if cause == "omitted" else "firecrawl_account"
    manifest["extensions"]["ai.langalpha"]["servers"] = {"search": {"auth": auth}}
    (folder / "plugin.json").write_text(json.dumps(manifest))
    (folder / "mcp.json").write_text(json.dumps({"mcpServers": {
        "search": {"type": "streamable-http", "url": "https://example.test/mcp"}
    }}))
    monkeypatch.setattr("src.config.env.EGRESS_RELAY_SECRET", "s" * 32)
    monkeypatch.setattr("src.config.env.FIRECRAWL_PLATFORM_KEY", "")
    monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
    section = {"tool_discovery_enabled": True, "servers": []}
    config = types.SimpleNamespace(mcp=create_mcp_config(section))
    monkeypatch.setattr(runtime, "agent_config", config)
    registry = types.SimpleNamespace(connectors={} if cause == "discovery" else {"search": object()})
    monkeypatch.setattr("harness.core.mcp_registry.get_global_registry", lambda: registry)
    if cause == "omitted":
        assert config.mcp.servers == []
    elif cause == "credentials":
        disable_unreachable_platform_servers(config)
        assert not config.mcp.servers[0].enabled
    elif cause == "config":
        config.mcp.servers[0].enabled = False
    off = frozenset({"search"}) if cause == "account" else frozenset()
    read = AsyncMock(return_value=AccountDisables(off, frozenset()))
    monkeypatch.setattr("src.server.database.account_disables.list_account_disables", read)
    current = await audience.skill_audience(USER, flags=BOTH)
    assert audience.worker_withheld_skills(current) == (set() if cause == "enabled" else {"lookup"})
    assert computer_withheld_skills(current) == (
        set() if cause in {"enabled", "discovery"} else {"lookup"}
    )

    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-key")
    read.return_value = AccountDisables(frozenset(), frozenset())
    registry.connectors["search"] = object()
    if cause != "omitted":
        config.mcp = create_mcp_config(section)
        disable_unreachable_platform_servers(config)
        assert config.mcp.servers[0].enabled
        assert not audience.worker_withheld_skills(await audience.skill_audience(USER, flags=BOTH))


@pytest.mark.asyncio
async def test_named_servers_can_span_bundles_and_follow_bundle_switches(bundles_dir, monkeypatch):
    from harness.config.core import MCPConfig, MCPServerConfig
    from src.server.database.account_disables import AccountDisables
    from src.server.services.plugins.bundled import ComponentOwners

    _bundle(bundles_dir, "charts", {
        "draw": {"needs_servers": ["plot"]},
        "report": {"needs_servers": ["plot", "search"]},
        "guide": {"needs_servers": []},
        "all": {},
    })
    owners = ComponentOwners(
        servers={"plot": "charts", "export": "charts", "search": "catalog"},
        skills=dict.fromkeys(("draw", "report", "guide", "all"), "charts"),
    )
    monkeypatch.setattr("src.server.runtime.bundle_owners", owners)
    config = MCPConfig(servers=[MCPServerConfig(name=n) for n in owners.servers])
    monkeypatch.setattr("src.server.runtime.agent_config", types.SimpleNamespace(mcp=config))
    disabled = AccountDisables(frozenset({"export"}), frozenset({"catalog"}))
    monkeypatch.setattr(
        "src.server.database.account_disables.list_account_disables", AsyncMock(return_value=disabled)
    )
    assert await _withheld(USER) == {"all", "report"}
    config.servers[0].enabled = False
    assert await _withheld(None) == {"all", "report", "draw"}
