"""The three routes that choose the workspaces a connector or a skill is on in:
what each checks before the save, and what the save's refusals answer."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from src.server.app import mcp_builtin, mcp_catalog, skills
from src.server.database.account_disables import AccountDisables
from src.server.database.workspace_selection import SavedSelection, SelectionRefused
from src.server.models.workspace_selection import WorkspaceSelectionInput
from src.server.services import workspace_selection
from src.server.services.org_catalog.delivery import CatalogDelivery
from src.server.services.user_skills.listing import BundleState

USER = "user-1"
WS = "11111111-1111-4111-8111-111111111111"
OFF = WorkspaceSelectionInput(workspaces={WS: False}, new_workspaces=False)
ON = WorkspaceSelectionInput(workspaces={WS: True})


@pytest.fixture
def save(monkeypatch):
    save = AsyncMock(return_value=SavedSelection())
    monkeypatch.setattr(workspace_selection, "save_workspace_selection", save)
    return save


async def _status(call) -> int:
    with pytest.raises(HTTPException) as refused:
        await call
    return refused.value.status_code


def test_a_choice_that_changes_nothing_is_refused():
    with pytest.raises(ValidationError):
        WorkspaceSelectionInput()
    with pytest.raises(ValidationError):
        WorkspaceSelectionInput(workspaces={"../etc": True})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("reason", "status"), [("gone", 404), ("workspace", 404), ("account_off", 409)]
)
async def test_a_refused_save_says_why(save, reason, status):
    save.side_effect = SelectionRefused(reason)
    call = workspace_selection.apply_workspace_selection(USER, "skill", "dcf", OFF, missing="x")
    assert await _status(call) == status


@pytest.mark.asyncio
async def test_only_switch_offs_are_applied_at_once(save, monkeypatch):
    """A turn already running has to lose the server now; nothing is woken for
    one that gained it."""
    from src.server.services.egress import grant_resync

    retire = AsyncMock()
    monkeypatch.setattr(grant_resync, "retire_switched_off", retire)
    other = "22222222-2222-4222-8222-222222222222"
    choice = WorkspaceSelectionInput(workspaces={WS: False, other: True})
    # Nothing moved: the same save sent again still retires.
    save.return_value = SavedSelection()
    await workspace_selection.apply_workspace_selection(USER, "server", "notes", choice, missing="x")
    retire.assert_awaited_once_with(USER, [WS])


# --- built-in ---------------------------------------------------------------


@pytest.fixture
def builtin(monkeypatch):
    monkeypatch.setattr(mcp_builtin, "_require_offered", AsyncMock())
    monkeypatch.setattr(mcp_builtin, "account_disabled_builtins", AsyncMock(return_value={"market"}))


@pytest.mark.asyncio
async def test_a_builtin_off_for_the_account_cannot_be_switched_on(save, builtin):
    assert await _status(mcp_builtin.set_builtin_workspaces("market", ON, USER)) == 409
    save.assert_not_awaited()
    await mcp_builtin.set_builtin_workspaces("market", OFF, USER)
    save.assert_awaited_once_with(
        USER, "builtin", "market", workspaces={WS: False}, new_workspaces=False, row_id=None
    )


@pytest.mark.asyncio
async def test_a_builtin_the_user_is_not_offered_is_404(save, monkeypatch):
    monkeypatch.setattr(
        mcp_builtin, "_require_offered", AsyncMock(side_effect=HTTPException(404, "Unknown"))
    )
    assert await _status(mcp_builtin.set_builtin_workspaces("market", OFF, USER)) == 404
    save.assert_not_awaited()


# --- the user's own server --------------------------------------------------


@pytest.mark.asyncio
async def test_switching_a_server_on_asks_what_its_own_switch_asks(save, monkeypatch):
    row = {"user_mcp_server_id": "row-1", "enabled": True, "plugin_id": None, "url": "https://x"}
    monkeypatch.setattr(mcp_catalog, "get_catalog_server", AsyncMock(return_value=row))
    policy = AsyncMock()
    sign_in = AsyncMock(side_effect=HTTPException(409, "sign in"))
    monkeypatch.setattr(mcp_catalog, "refuse_user_connector", policy)
    monkeypatch.setattr(mcp_catalog, "refuse_missing_sign_in", sign_in)

    assert await _status(mcp_catalog.set_server_workspaces("notes", ON, USER)) == 409
    policy.assert_awaited_once()
    save.assert_not_awaited()

    # Switching off needs neither.
    await mcp_catalog.set_server_workspaces("notes", OFF, USER)
    sign_in.assert_awaited_once()
    assert save.await_args.kwargs["row_id"] == "row-1"


# --- skills -----------------------------------------------------------------


def _bundles(*, on: bool) -> BundleState:
    disables = AccountDisables(servers=frozenset(), bundles=frozenset() if on else frozenset({"valuation"}))
    return BundleState(owners={"dcf": "valuation"}, disables=disables)


@pytest.fixture
def tiers(save, monkeypatch):
    """No tier holds the name, until a test says which one does."""
    monkeypatch.setattr(skills, "builtin_skill", lambda name: None)
    monkeypatch.setattr(skills, "get_user_skill", AsyncMock(return_value=None))
    monkeypatch.setattr(skills, "get_disabled_builtin_skills", AsyncMock(return_value=set()))
    monkeypatch.setattr(skills, "catalog_delivery", AsyncMock(return_value=CatalogDelivery(())))
    monkeypatch.setattr(skills, "bundle_state", AsyncMock(return_value=_bundles(on=True)))
    return save


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("held_by", "row_id"),
    [({"platform"}, None), ({"user"}, "skill-1"), ({"org"}, None), ({"org", "user"}, None)],
)
async def test_the_choice_is_the_skills_that_answers_to_the_name(tiers, monkeypatch, held_by, row_id):
    if "platform" in held_by:
        monkeypatch.setattr(skills, "builtin_skill", lambda name: object())
    if "user" in held_by:
        own = {"user_skill_id": "skill-1", "enabled": True, "plugin_enabled": None}
        monkeypatch.setattr(skills, "get_user_skill", AsyncMock(return_value=own))
    if "org" in held_by:
        org = CatalogDelivery(({"name": "dcf"},))
        monkeypatch.setattr(skills, "catalog_delivery", AsyncMock(return_value=org))

    await skills.set_skill_workspaces("dcf", OFF, USER)

    tiers.assert_awaited_once_with(
        USER, "skill", "dcf", workspaces={WS: False}, new_workspaces=False, row_id=row_id
    )


@pytest.mark.asyncio
async def test_a_skill_no_account_tier_holds_is_404(tiers):
    assert await _status(skills.set_skill_workspaces("dcf", OFF, USER)) == 404
    tiers.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_skill_off_for_the_account_cannot_be_switched_on(tiers, monkeypatch):
    for enabled, plugin_enabled in ((False, None), (True, False)):
        own = {"user_skill_id": "skill-1", "enabled": enabled, "plugin_enabled": plugin_enabled}
        monkeypatch.setattr(skills, "get_user_skill", AsyncMock(return_value=own))
        assert await _status(skills.set_skill_workspaces("dcf", ON, USER)) == 409
    tiers.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_platform_skill_whose_plugin_is_off_cannot_be_switched_on(tiers, monkeypatch):
    monkeypatch.setattr(skills, "builtin_skill", lambda name: object())
    monkeypatch.setattr(skills, "bundle_state", AsyncMock(return_value=_bundles(on=False)))
    assert await _status(skills.set_skill_workspaces("dcf", ON, USER)) == 409
    tiers.assert_not_awaited()
    await skills.set_skill_workspaces("dcf", OFF, USER)
    tiers.assert_awaited_once()


@pytest.mark.asyncio
async def test_deleting_a_skill_keeps_its_choices_while_the_account_cannot_be_read(monkeypatch):
    """The name may be an organization's, and what was chosen for that skill
    would not come back with the account."""
    delete = AsyncMock(return_value={"archive_key": None})
    monkeypatch.setattr(skills, "reserved_skill_names", lambda: frozenset())
    monkeypatch.setattr(skills, "_refuse_plugin_owned", AsyncMock())
    monkeypatch.setattr(skills, "delete_user_skill", delete)
    monkeypatch.setattr(skills, "drop_archive_if_unused", AsyncMock())
    monkeypatch.setattr(
        skills, "catalog_delivery", AsyncMock(return_value=CatalogDelivery(known=False))
    )
    await skills.delete_skill("dcf", USER)
    assert delete.await_args.kwargs["name_is_orgs"] is True
