"""A turn that may not use the sender's own data (a shared workspace's) is not
offered the skills whose work is that data, through any door: the registry,
slash commands, or the filesystem scan that finds a skill folder the
registry does not know (a stale computer's, or a pack's this deployment
does not run)."""

import types
from unittest.mock import AsyncMock

import pytest

from harness.agent.middleware.skills import SkillsMiddleware
from harness.agent.middleware.skills.registry import build_effective_skill_registry
from src.server.handlers.chat.request_prep import turn_skill_names
from src.server.services.agent_profiles import EVERY_PART
from tests.unit.packs.deployment import runs
from src.server.services.user_skills import Audience, computer_withheld_skills, skill_audience
from src.server.services.user_skills.audience import shipped_skill_needs

_FINANCE = runs("finance")
# Declared by the bundles every deployment reads, finance's own bundle adding
# portfolio-diagnosis where finance runs.
OWN_DATA = {"dashboard-page", "onboarding"} | (
    {"portfolio-diagnosis"} if _FINANCE else set()
)
# The ones the registry knows: all finance's skills, so none without it.
REGISTERED = {"portfolio-diagnosis", "dashboard-page", "onboarding"} if _FINANCE else set()


@pytest.mark.asyncio
async def test_bundles_declare_the_skills_that_need_own_data():
    # No account read: every feature counts as unknown, so none withholds.
    needs = shipped_skill_needs()
    assert computer_withheld_skills(Audience(needs, holder=True)) == OWN_DATA
    assert computer_withheld_skills(Audience(needs)) == frozenset()


def test_registry_and_slash_commands_leave_them_out():
    personal = build_effective_skill_registry()
    shared = build_effective_skill_registry(withheld=OWN_DATA)
    registered = OWN_DATA & set(personal)
    assert registered == REGISTERED
    assert set(personal) - set(shared) == registered
    # A skill that requires one still stays; only the withheld one goes.
    assert "interactive-dashboard" in shared

    assert turn_skill_names(types.SimpleNamespace(), EVERY_PART) == set(personal)
    assert turn_skill_names(types.SimpleNamespace(withheld_skills=OWN_DATA), EVERY_PART) == set(shared)


@pytest.mark.asyncio
async def test_filesystem_scan_leaves_out_an_unregistered_one():
    found = ["stale-skill", "web-scraping"]

    class Backend:
        async def als(self, path):
            return types.SimpleNamespace(
                entries=[{"path": f"{path}{n}", "is_dir": True} for n in found]
            )

    known = {
        n: {"name": n, "description": n, "path": f"/s/{n}/SKILL.md"} for n in found
    }

    async def discovered(withheld: frozenset[str]) -> list[str]:
        mw = SkillsMiddleware(
            skill_registry=build_effective_skill_registry(withheld=withheld),
            backend=Backend(),
            sources=["/s/"],
            known_skills=known,
            disabled_skills=withheld,
            inject_manifest=False,
        )
        update = await mw.abefore_agent({"messages": []}, None, config=None)
        return [s["name"] for s in update["discovered_skills"]]

    assert await discovered(frozenset()) == ["stale-skill"]
    assert await discovered(frozenset({"stale-skill"})) == []


@pytest.mark.asyncio
async def test_a_shared_workspaces_computer_is_not_given_them(monkeypatch):
    """Left on the computer, an agent that lists the skills folder finds them
    and offers them anyway."""
    from src.server.services.user_skills import materialize

    from harness.config.core import MCPConfig, MCPServerConfig

    servers = [MCPServerConfig(name=n) for n in ("firecrawl", "scrape", "monid")]
    monkeypatch.setattr(
        "src.server.runtime.agent_config", types.SimpleNamespace(mcp=MCPConfig(servers=servers))
    )
    monkeypatch.setattr(
        "src.server.services.mcp_config.account_disabled_builtins", AsyncMock(return_value=frozenset())
    )

    async def bundle(user_id, workspace_id=None):
        return materialize.UserSkillBundle(
            dir=None, skills=(), account_disabled_builtins=frozenset({"pdf"})
        )

    monkeypatch.setattr(materialize, "load_user_skill_bundle", bundle)
    # No account read: no skill is withheld for a feature here.
    monkeypatch.setattr(
        "src.server.services.user_skills.audience.owner_flags", AsyncMock(return_value=None)
    )
    holder = await materialize.sandbox_skill_sync_params("shared-0000")
    person = await materialize.sandbox_skill_sync_params("b7000000")
    assert holder["skills"].disabled == {"pdf"}
    # A holder holds no catalog role, so the admin's how-to is withheld too.
    assert holder["skills"].withheld == OWN_DATA | {"org-admin"}
    assert person["skills"].disabled == frozenset({"pdf"})


@pytest.mark.asyncio
async def test_a_shared_workspaces_computer_goes_without_a_per_user_account_bundles_skills(
    monkeypatch,
):
    """The skills shipped beside a built-in the holder goes without teach only
    that server, so the computer is not given them either."""
    from harness.config.core import MCPConfig, MCPServerConfig
    from src.server import runtime

    monkeypatch.setattr(
        "src.server.services.mcp_config.account_disabled_builtins", AsyncMock(return_value=frozenset())
    )
    firecrawl = MCPServerConfig(
        name="firecrawl",
        transport="http",
        url="https://mcp.firecrawl.dev/v2/mcp",
        auth="firecrawl_account",
    )
    monkeypatch.setattr(
        runtime, "agent_config", types.SimpleNamespace(mcp=MCPConfig(servers=[firecrawl]))
    )

    async def withheld(owner_id):
        return computer_withheld_skills(await skill_audience(owner_id, flags={}))

    assert await withheld("shared-0000") >= OWN_DATA | {"data-catalog"}
    assert "data-catalog" not in await withheld("b7000000")
