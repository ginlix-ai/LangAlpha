"""A built-in a user goes without is absent from what the app shows them: the
built-in list leaves it out, and every route here by its name answers as for
a name that is no built-in. So do the plugin cards, the vault's suggested
secrets and the subagent settings' connectors. The skills its bundle ships go
with it: from the skills listing and pages, the subagent settings, and every
computer the user owns."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from harness.config.core import MCPConfig, MCPServerConfig
from src.server.database.account_disables import AccountDisables
from src.server.pack_api.relay import AudienceSource
from src.server.services.plugins.bundled import ComponentOwners

WORD = "acme_roles"
USER = "user-1"


def _pictures() -> MCPServerConfig:
    return MCPServerConfig(
        name="pictures", transport="http", url="https://pictures.example.test/mcp",
        relay=True, headers={"Authorization": "Bearer operator-key"},
        audience={"roles": ["reader"], "role_source": WORD},
        vault_blueprints=[{
            "name": "PICTURES_USER_KEY", "label": "Pictures key",
            "description": "Your key for the pictures service",
        }],
    )


@pytest.fixture
def deployment(monkeypatch):
    """``market`` for everyone and ``pictures`` for holders of ``reader``,
    each discovered with one tool; ``pictures`` ships in the bundle
    ``imagery`` beside the skill ``picture-search``."""
    from src.server import runtime

    state = SimpleNamespace(held=frozenset({"reader"}), asked=[])
    monkeypatch.setattr("harness.config.plugins.skill_needs", dict)
    monkeypatch.setattr(
        "src.server.database.account_disables.list_account_disables",
        AsyncMock(return_value=AccountDisables(frozenset(), frozenset())),
    )
    # The owner's features as no account read answers them: no skill is
    # withheld for a feature here.
    monkeypatch.setattr(
        "src.server.services.user_skills.audience.owner_flags", AsyncMock(return_value=None)
    )

    async def roles(user_id: str) -> frozenset[str]:
        state.asked.append(user_id)
        return state.held

    monkeypatch.setattr(
        runtime,
        "agent_config",
        SimpleNamespace(mcp=MCPConfig(servers=[MCPServerConfig(name="market"), _pictures()])),
    )
    tool = SimpleNamespace(name="search", description="", input_schema={})
    registry = SimpleNamespace(
        connectors={
            "market": SimpleNamespace(tools=[tool], server_info=None),
            "pictures": SimpleNamespace(tools=[tool], server_info=None),
        }
    )
    owners = ComponentOwners(
        servers={"pictures": "imagery"}, skills={"picture-search": "imagery"}
    )
    with (
        patch(
            "src.server.services.egress.builtin_parts.audience_sources",
            return_value={WORD: AudienceSource(roles=roles)},
        ),
        patch("harness.core.mcp_registry.get_global_registry", return_value=registry),
        patch(
            "src.server.app.mcp_builtin.list_account_disables",
            new=AsyncMock(return_value=AccountDisables(frozenset(), frozenset())),
        ),
        patch("src.server.app.mcp_builtin.component_owners", return_value=owners),
        patch("src.server.app.mcp_builtin.component_mark", new=AsyncMock(return_value=None)),
        patch("src.server.services.plugins.bundled.enforcement_owners", return_value=owners),
        patch("src.server.app.mcp_builtin.set_account_disable", new=AsyncMock()),
    ):
        yield state


@pytest.mark.asyncio
async def test_the_list_shows_it_only_to_one_admitted(deployment):
    from src.server.app.mcp_builtin import list_builtin_servers

    admitted = await list_builtin_servers(USER)
    deployment.held = frozenset()
    withheld = await list_builtin_servers(USER)

    assert [s.name for s in admitted.servers] == ["market", "pictures"]
    assert [s.name for s in withheld.servers] == ["market"]


@pytest.mark.asyncio
async def test_withheld_builtin_404_on_tools_route(deployment):
    from src.server.app.mcp_builtin import get_builtin_server_tools

    assert (await get_builtin_server_tools("pictures", USER))["connected"] is True

    deployment.held = frozenset()
    with pytest.raises(HTTPException) as withheld:
        await get_builtin_server_tools("pictures", USER)
    with pytest.raises(HTTPException) as unknown:
        await get_builtin_server_tools("no-such-server", USER)

    assert (withheld.value.status_code, withheld.value.detail) == (
        unknown.value.status_code, unknown.value.detail,
    ) == (404, "Unknown builtin server")


@pytest.mark.asyncio
async def test_a_route_by_another_name_asks_no_source(deployment):
    from src.server.app.mcp_builtin import get_builtin_server_tools

    await get_builtin_server_tools("market", USER)

    assert deployment.asked == []


@pytest.mark.asyncio
async def test_its_switch_is_not_found_either(deployment):
    from src.server.app.mcp_builtin import set_builtin_enabled
    from src.server.models.mcp_server import EnabledInput

    deployment.held = frozenset()
    with pytest.raises(HTTPException) as refused:
        await set_builtin_enabled("pictures", EnabledInput(enabled=False), USER)

    assert refused.value.status_code == 404


@pytest.mark.asyncio
async def test_the_subagent_connector_list_leaves_it_out(deployment):
    from src.server import runtime
    from src.server.services.subagents import context

    policy = SimpleNamespace(allows=lambda _: True)
    with (
        patch("src.server.services.account.policy_for", new=AsyncMock(return_value=policy)),
        patch(
            "src.server.services.mcp_config.account_disabled_builtins",
            new=AsyncMock(return_value=frozenset()),
        ),
        patch(
            "src.server.database.mcp_servers.list_catalog_servers",
            new=AsyncMock(return_value=[]),
        ),
        patch(
            "src.server.database.mcp_oauth.list_connections", new=AsyncMock(return_value=[])
        ),
    ):
        admitted = (await context._connectors(USER, runtime.agent_config)).entries
        deployment.held = frozenset()
        withheld = (await context._connectors(USER, runtime.agent_config)).entries

    assert [c.name for c in admitted] == ["market", "pictures"]
    assert [c.name for c in withheld] == ["market"]


@pytest.mark.asyncio
async def test_a_computer_is_not_given_the_skills_of_its_bundle(deployment):
    from src.server.services.user_skills import computer_withheld_skills, skill_audience

    async def withheld(owner_id):
        # Every feature on, so only the server's audience withholds.
        audience = await skill_audience(owner_id, flags={"org_library": True, "drive": True})
        return computer_withheld_skills(audience)

    assert await withheld(USER) == frozenset()
    deployment.held = frozenset()
    assert await withheld(USER) == {"picture-search"}
    # A shared workspace's computer goes without it whoever is asked.
    assert "picture-search" in await withheld("shared-0000")


@pytest.fixture(params=["connected", "discovery_failed"])
def management_worker(deployment, request):
    """The account inventory must agree across workers with different discovery results."""
    if request.param == "connected":
        yield deployment
    else:
        with patch("harness.core.mcp_registry.get_global_registry", return_value=SimpleNamespace(connectors={})):
            yield deployment


def _bundle(name: str):
    return SimpleNamespace(package=name, manifest={"name": name}, namespace={}, path=None)


@pytest.mark.asyncio
async def test_the_plugin_cards_leave_it_and_its_skills_out(management_worker):
    from src.server.app.plugins import list_plugins_endpoint
    from src.server.models.plugin import PluginComponentRef

    def ref(kind, name):
        return PluginComponentRef(kind=kind, name=name, key=name)

    cards = {
        "imagery": [ref("mcp", "pictures"), ref("skill", "picture-search")],
        "data": [ref("mcp", "market"), ref("skill", "pictures")],
    }
    with (
        patch("src.server.app.plugins.list_plugins", new=AsyncMock(return_value=[])),
        patch("src.server.app.plugins._components_by_plugin", new=AsyncMock(return_value={})),
        patch("src.server.app.plugins._withheld_by_plugin", new=AsyncMock(return_value={})),
        patch(
            "src.server.app.plugins.list_account_disables",
            new=AsyncMock(return_value=AccountDisables(frozenset(), frozenset())),
        ) as switches,
        patch(
            "src.server.services.plugins.bundled.bundles",
            return_value=[_bundle("data"), _bundle("imagery")],
        ),
        patch("src.server.services.plugins.bundled._components", side_effect=lambda b: cards[b.package]),
        patch(
            "src.server.services.plugins.bundled.source_icon_url",
            new=AsyncMock(return_value=None),
        ),
    ):
        admitted = await list_plugins_endpoint(USER)
        switches.return_value = AccountDisables(frozenset(), frozenset({"imagery"}))
        broken = _bundle("imagery")
        broken.readable = False
        with patch(
            "src.server.services.plugins.bundled.enforcement_owners",
            return_value=ComponentOwners(
                servers={"pictures": "imagery"}, skills={"picture-search": "imagery"},
                unreadable=frozenset({"imagery"}),
            ),
        ), patch("src.server.services.plugins.bundled.bundles", return_value=[_bundle("data"), broken]), patch.dict(
            cards, {"imagery": [ref("skill", "picture-search")]}
        ):
            degraded = await list_plugins_endpoint(USER)
        switches.return_value = AccountDisables(frozenset(), frozenset())
        management_worker.held = frozenset()
        withheld = await list_plugins_endpoint(USER)

    def shown(response):
        return {p.name: [(c.kind, c.name) for c in p.components] for p in response.plugins}

    assert shown(admitted) == {
        "data": [("mcp", "market"), ("skill", "pictures")],
        "imagery": [("mcp", "pictures"), ("skill", "picture-search")],
    }
    assert shown(degraded) == {
        "data": [("mcp", "market"), ("skill", "pictures")],
        "imagery": [],
    }
    assert not next(p for p in degraded.plugins if p.name == "imagery").enabled
    # A skill that shares the server's name is another thing, and stays.
    assert shown(withheld) == {"data": [("mcp", "market"), ("skill", "pictures")]}


def _skills():
    return [
        {"name": "picture-search", "description": "d", "tool_count": 0, "tools": [], "command": None},
        {"name": "notes", "description": "d", "tool_count": 0, "tools": [], "command": None},
    ]


@pytest.mark.asyncio
async def test_the_skills_listing_leaves_its_skills_out(management_worker):
    from src.server.app import skills as skills_api
    from src.server.services.user_skills import listing

    with (
        patch("src.server.services.user_skills.listing.list_skills", side_effect=_skills),
        patch(
            "src.server.services.user_skills.listing.get_disabled_builtin_skills",
            new=AsyncMock(return_value=frozenset()),
        ),
        patch(
            "src.server.services.user_skills.listing.get_skill_command_overrides",
            new=AsyncMock(return_value={}),
        ),
        patch(
            "src.server.services.user_skills.listing.bundle_state",
            new=AsyncMock(return_value=listing.BundleState(
                owners={}, disables=AccountDisables(frozenset(), frozenset())
            )),
        ),
        patch(
            "src.server.services.user_skills.listing.list_enabled_user_skills",
            new=AsyncMock(return_value=[]),
        ),
        patch(
            "src.server.services.user_skills.listing.list_user_skills",
            new=AsyncMock(return_value=[]),
        ),
        patch(
            "src.server.database.user_skills.workspace_skill_switches",
            new=AsyncMock(return_value=(set(), {"pictures"})),
        ),
    ):
        async def names(user_id):
            listed = await skills_api.get_skills(
                user_id, include_disabled=False, workspace_id=None, all_scopes=False
            )
            return [s.name for s in listed["skills"]]

        with patch(
            "src.server.services.plugins.bundled.enforcement_owners",
            return_value=ComponentOwners(
                servers={"pictures": "imagery"}, skills={"picture-search": "imagery"},
                unreadable=frozenset({"imagery"}),
            ),
        ):
            off = AccountDisables(frozenset(), frozenset({"imagery"}))
            degraded = await listing.offered_platform_skills(USER, off)
            assert [entry["name"] for entry in degraded] == ["notes"]

        workspace = await listing.assemble_skills(USER, True, "ws-1")
        assert [s.name for s in workspace["skills"]] == ["notes"]
        admitted = await names(USER)
        anonymous = await names(None)
        management_worker.held = frozenset()
        withheld = await names(USER)

    assert admitted == ["picture-search", "notes"]
    # No audience admits a reader with no account.
    assert anonymous == withheld == ["notes"]


@pytest.mark.asyncio
async def test_its_skills_page_answers_as_for_no_skill(management_worker, tmp_path):
    from src.server.app import skills as skills_api

    def registry(disabled_skills, withheld):
        known = {"picture-search": SimpleNamespace(hidden=False)}
        return {k: v for k, v in known.items() if k not in disabled_skills | withheld}

    (tmp_path / "SKILL.md").write_text("---\nname: picture-search\n---\n")
    with (
        patch("src.server.app.skills.get_user_skill", new=AsyncMock(return_value=None)),
        patch(
            "src.server.app.skills.get_disabled_builtin_skills",
            new=AsyncMock(return_value=frozenset()),
        ),
        patch("src.server.app.skills.build_effective_skill_registry", side_effect=registry),
        patch("src.server.app.skills.configured_skill_dirs", return_value=[]),
        patch("src.server.app.skills.resolve_skill_dir", return_value=tmp_path),
    ):
        folder = await skills_api._skill_folder(USER, "picture-search", None)
        management_worker.held = frozenset()
        with pytest.raises(HTTPException) as withheld:
            await skills_api._skill_folder(USER, "picture-search", None)
        with pytest.raises(HTTPException) as unknown:
            await skills_api._skill_folder(USER, "no-such-skill", None)

    assert "SKILL.md" in folder.files
    assert (withheld.value.status_code, withheld.value.detail) == (
        unknown.value.status_code, unknown.value.detail,
    ) == (404, "Skill not found")


@pytest.mark.asyncio
async def test_the_subagent_skill_list_leaves_its_skills_out(deployment):
    from src.server.services.subagents import context

    registry = {
        "picture-search": SimpleNamespace(hidden=False),
        "notes": SimpleNamespace(hidden=False),
    }
    with (
        patch("harness.agent.middleware.skills.get_skill_registry", return_value=registry),
        patch("harness.agent.middleware.skills.subagent_withheld_skills", return_value=frozenset()),
        patch("src.server.services.account.policy_for", AsyncMock(return_value=SimpleNamespace(allows=lambda _: True))),
        patch("src.server.database.mcp_servers.list_catalog_servers", AsyncMock(return_value=[])),
        patch("src.server.database.mcp_oauth.list_connections", AsyncMock(return_value=[])),
        patch("src.server.services.mcp_config.account_disabled_builtins", AsyncMock(return_value=frozenset())) as off,
    ):
        from src.server import runtime

        connectors = await context._connectors(USER, runtime.agent_config)
        admitted = await context._skill_names(USER, {}, [], connectors.access)
        # A second worker failed discovery. It validates the same saved preference.
        with patch("harness.core.mcp_registry.get_global_registry", return_value=SimpleNamespace(connectors={})):
            assert await context._skill_names(USER, {}, [], connectors.access) == admitted
        off.assert_awaited_once_with(USER)
        assert deployment.asked == [USER]
        deployment.held = frozenset()
        connectors = await context._connectors(USER, runtime.agent_config)
        withheld = await context._skill_names(USER, {}, [], connectors.access)
        assert deployment.asked == [USER, USER]

    assert admitted == {"picture-search", "notes"}
    assert withheld == {"notes"}


@pytest.mark.asyncio
async def test_the_vault_suggests_none_of_its_secrets(deployment):
    from src.server.app.user_vault import list_blueprints

    with (
        patch(
            "src.server.database.user_vault_secrets.get_user_secret_names",
            new=AsyncMock(return_value=set()),
        ),
        patch("src.server.database.plugins.list_plugins", new=AsyncMock(return_value=[])),
    ):
        admitted = await list_blueprints(USER)
        deployment.held = frozenset()
        withheld = await list_blueprints(USER)
        holder = await list_blueprints("shared-00000000-0000-0000-0000-000000000001")

    assert [b["name"] for b in admitted["blueprints"]] == ["PICTURES_USER_KEY"]
    assert withheld["blueprints"] == holder["blueprints"] == []
