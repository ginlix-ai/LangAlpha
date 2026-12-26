"""Whether new workspaces start with a built-in server or a skill: the two
routes that choose it, and the listings that say what was chosen."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from src.server.app import mcp_builtin, skills
from src.server.models.mcp_server import EnabledInput
from src.server.models.skill import SkillNewWorkspacesInput
from src.server.services.org_catalog.delivery import CatalogDelivery

USER = "user-1"


@pytest.mark.asyncio
async def test_a_builtins_choice_is_kept_and_echoed(monkeypatch):
    keep = AsyncMock()
    monkeypatch.setattr(mcp_builtin, "_require_offered", AsyncMock())
    monkeypatch.setattr(mcp_builtin, "set_new_workspace_disable", keep)

    answer = await mcp_builtin.set_builtin_new_workspace_default(
        "market", EnabledInput(enabled=False), USER
    )

    keep.assert_awaited_once_with(USER, "server", "market", disabled=True)
    assert answer == {"name": "market", "enabled_in_new_workspaces": False}


@pytest.mark.asyncio
async def test_a_builtin_the_user_is_not_offered_is_404(monkeypatch):
    keep = AsyncMock()
    monkeypatch.setattr(
        mcp_builtin, "_require_offered", AsyncMock(side_effect=HTTPException(404, "Unknown"))
    )
    monkeypatch.setattr(mcp_builtin, "set_new_workspace_disable", keep)

    with pytest.raises(HTTPException) as refused:
        await mcp_builtin.set_builtin_new_workspace_default(
            "market", EnabledInput(enabled=False), USER
        )

    assert refused.value.status_code == 404
    keep.assert_not_awaited()


@pytest.fixture
def tiers(monkeypatch):
    """No tier holds the name, until a test says which one does."""
    keep = AsyncMock()
    monkeypatch.setattr(skills, "set_new_workspace_disable", keep)
    monkeypatch.setattr(skills, "builtin_skill", lambda name: None)
    monkeypatch.setattr(skills, "get_user_skill", AsyncMock(return_value=None))
    monkeypatch.setattr(skills, "catalog_delivery", AsyncMock(return_value=CatalogDelivery(())))
    return keep


@pytest.mark.asyncio
@pytest.mark.parametrize("tier", ["platform", "user", "org"])
async def test_a_skill_of_any_account_tier_can_be_kept_out(tiers, monkeypatch, tier):
    if tier == "platform":
        monkeypatch.setattr(skills, "builtin_skill", lambda name: object())
    elif tier == "user":
        monkeypatch.setattr(skills, "get_user_skill", AsyncMock(return_value={"name": "dcf"}))
    else:
        monkeypatch.setattr(
            skills, "catalog_delivery", AsyncMock(return_value=CatalogDelivery(({"name": "dcf"},)))
        )

    answer = await skills.set_skill_new_workspace_default(
        "dcf", SkillNewWorkspacesInput(enabled=False), USER
    )

    tiers.assert_awaited_once_with(USER, "skill", "dcf", disabled=True, own_skill=tier == "user")
    assert answer == {"name": "dcf", "enabled_in_new_workspaces": False}


@pytest.mark.asyncio
async def test_a_skill_no_account_tier_holds_is_404(tiers):
    with pytest.raises(HTTPException) as refused:
        await skills.set_skill_new_workspace_default(
            "dcf", SkillNewWorkspacesInput(enabled=False), USER
        )

    assert refused.value.status_code == 404
    tiers.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_skill_deleted_before_the_write_is_404(tiers, monkeypatch):
    monkeypatch.setattr(skills, "get_user_skill", AsyncMock(return_value={"name": "dcf"}))
    tiers.return_value = False

    with pytest.raises(HTTPException) as refused:
        await skills.set_skill_new_workspace_default(
            "dcf", SkillNewWorkspacesInput(enabled=False), USER
        )

    assert refused.value.status_code == 404
