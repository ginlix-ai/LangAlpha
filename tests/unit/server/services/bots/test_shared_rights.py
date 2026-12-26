"""Who may make, change and talk to a shared workspace's bots
(``services/bots/shared_rights.py``).

Anyone a workspace reaches sees its bots. Its ``bot_makers`` says who makes
them: anyone it reaches (``members``) or its managers alone (``managers``).
A bot's editors are the workspace's managers and its maker while the maker
still reaches the workspace. Every rule is checked on a viewer built the way
a request builds one, with the workspace reads mocked.
"""

from __future__ import annotations

from dataclasses import replace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.database.shared_workspaces import SharedRow
from src.server.services.account_contract import Account, Org, Team
from src.server.services.bots import shared_rights
from src.server.services.bots.shared_rights import Viewer
from src.server.services.features import Member
from src.server.services.policy import Policy
from src.server.services.shared_workspaces import access

ORG = "org-a"
HOLDER = "shared-5f193e9b-ead2-45b8-8b78-d5b8c2668cc6"
WS = "55555555-5555-4555-8555-555555555555"
ME = "user-1"
ROW = SharedRow(WS, HOLDER, ORG, everyone=True, created_by="user-0", share_out="members")


def viewer(*, admin: bool = False, teams: tuple[tuple[str, str], ...] = (), user_id: str = ME) -> Viewer:
    org = Org(ORG, "Acme", admin=admin)
    account = Account(org=org, teams=tuple(Team(t, t.upper(), role) for t, role in teams))
    return Viewer(user_id, Member(account, org, Policy()))


def bot(created_by: str | None = "user-2", workspace_id: str = WS) -> dict:
    return {"bot_id": "b-1", "user_id": HOLDER, "workspace_id": workspace_id, "created_by": created_by}


def _reads(row: SharedRow | None = ROW, role: str | None = None, active_manager: bool = True):
    """The workspace reads ``Viewer`` makes: the row, the caller's listed
    role, and whether a listed manager is active (so a member is not one)."""
    return (
        patch.object(shared_rights.shared_db, "get_shared_workspace", AsyncMock(return_value=row)),
        patch.object(shared_rights.shared_db, "get_member_role", AsyncMock(return_value=role)),
        patch.object(access, "has_active_manager", AsyncMock(return_value=active_manager)),
    )


# -- editors -------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "role", "made_by", "expected"),
    [
        # A listed manager edits every bot of the workspace.
        (ROW, "manager", "user-2", True),
        # Its maker, while the workspace still reaches them.
        (ROW, None, ME, True),
        # A plain member edits only what they made.
        (ROW, None, "user-2", False),
        # Its maker once out of the workspace: nothing.
        (replace(ROW, everyone=False), None, ME, False),
        # A workspace of another organization is none they reach.
        (replace(ROW, org_id="org-b"), "manager", ME, False),
        (None, None, ME, False),
    ],
    ids=["manager", "maker", "member", "maker-who-left", "other-org", "gone"],
)
async def test_who_edits_a_workspace_bot(row, role, made_by, expected):
    a, b, c = _reads(row, role)
    with a, b, c:
        assert await viewer().may_edit(bot(made_by)) is expected


@pytest.mark.asyncio
async def test_a_member_acting_as_manager_edits_any_bot_there():
    # No listed manager is active, so a member runs the workspace.
    a, b, c = _reads(ROW, None, active_manager=False)
    with a, b, c:
        assert await viewer().may_edit(bot("user-2")) is True


@pytest.mark.asyncio
async def test_a_team_admin_of_its_team_edits_its_bots():
    row = replace(ROW, everyone=False, team_ids=("t1",))
    a, b, c = _reads(row, None)
    with a, b, c:
        assert await viewer(teams=(("t1", "admin"),)).may_edit(bot("user-2")) is True
        assert await viewer(teams=(("t1", "member"),)).may_edit(bot("user-2")) is False


@pytest.mark.asyncio
async def test_a_bot_with_no_workspace_has_no_editor():
    found = AsyncMock()
    with patch.object(shared_rights.shared_db, "get_shared_workspace", found):
        assert await viewer().may_edit(bot(ME, workspace_id="")) is False
    found.assert_not_awaited()


@pytest.mark.asyncio
async def test_each_workspace_is_read_once_per_request():
    a, b, c = _reads(ROW, "manager")
    with a as row, b, c:
        who = viewer()
        await who.may_edit(bot())
        await who.may_edit(bot(ME))
    row.assert_awaited_once_with(WS)


# -- makers --------------------------------------------------------------------


async def _make_refusal(who: Viewer, row: SharedRow | None, role: str | None) -> tuple[int, str] | None:
    a, b, c = _reads(row, role)
    with a, b, c:
        try:
            shared = await who.require_make(WS)
        except HTTPException as e:
            return e.status_code, e.detail["type"]
    assert shared.workspace_id == WS
    return None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "role", "expected"),
    [
        (ROW, None, None),
        (replace(ROW, bot_makers="managers"), None, (403, "bot_makers_managers")),
        (replace(ROW, bot_makers="managers"), "manager", None),
        (replace(ROW, everyone=False), None, (404, "workspace_not_found")),
        (None, None, (404, "workspace_not_found")),
    ],
    ids=["members-make", "managers-only-member", "managers-only-manager", "not-reached", "gone"],
)
async def test_who_makes_a_workspace_bot(row, role, expected):
    assert await _make_refusal(viewer(), row, role) == expected


@pytest.mark.asyncio
async def test_an_org_admin_who_is_no_manager_does_not_make_where_managers_do():
    # ``bot_makers`` names the workspace's managers; an org admin sets the
    # rule, and is held to it like any member.
    found = await _make_refusal(viewer(admin=True), replace(ROW, bot_makers="managers"), None)
    assert found == (403, "bot_makers_managers")


# -- the deployment's switch ---------------------------------------------------


def _on(on: bool = True, door: bool = True):
    return (
        patch("src.server.services.bots.shared_calls.deployment_on", return_value=on),
        patch.object(shared_rights.membership, "teams_door_open", return_value=door),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("on", "door"), [(False, True), (True, False)], ids=["off", "door-shut"])
async def test_off_is_a_route_that_does_not_exist(on, door):
    member = AsyncMock()
    a, b = _on(on, door)
    with a, b, patch.object(shared_rights, "org_member", member), pytest.raises(HTTPException) as refused:
        await shared_rights.viewer_for(ME)
    assert (refused.value.status_code, refused.value.detail) == (404, "Not Found")
    member.assert_not_awaited()


@pytest.mark.asyncio
async def test_no_organization_or_feature_for_the_caller_is_a_404():
    a, b = _on()
    with (
        a, b,
        patch.object(shared_rights, "org_member", AsyncMock(return_value=None)),
        pytest.raises(HTTPException) as refused,
    ):
        await shared_rights.viewer_for(ME)
    assert refused.value.status_code == 404


@pytest.mark.asyncio
async def test_a_write_reads_the_account_fresh():
    member = AsyncMock(return_value=viewer(admin=True).member)
    a, b = _on()
    with a, b, patch.object(shared_rights, "org_member", member):
        found = await shared_rights.viewer_for(ME, recheck=True)
    member.assert_awaited_once_with(ME, "workspace_bots", recheck=True)
    assert found.org_id == ORG and found.admin


@pytest.mark.asyncio
async def test_no_one_has_workspace_bots_while_the_deployment_has_them_off():
    member = AsyncMock()
    a, b = _on(False)
    with a, b, patch.object(shared_rights, "org_member", member):
        assert await shared_rights.audience_of(ME) is None
    member.assert_not_awaited()


@pytest.mark.asyncio
async def test_who_still_hears_of_a_private_chat_is_who_still_reaches_its_workspace():
    # ``shared_access`` hands its check to ``verdict``; the member's id
    # stands in for it here.
    with (
        patch.object(access, "shared_access", MagicMock(side_effect=lambda ws, holder, m: m)),
        patch.object(
            access, "verdict", AsyncMock(side_effect=lambda m: "member" if m == "user-9" else "none")
        ),
    ):
        assert await shared_rights.still_for(bot(), ["user-9", "user-3"]) == {"user-9"}
        # A bot row with no workspace reaches no one.
        assert await shared_rights.still_for(bot(workspace_id=""), ["user-9"]) == set()
