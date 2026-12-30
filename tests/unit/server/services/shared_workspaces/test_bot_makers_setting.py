"""A shared workspace's bot settings (migration 190): who makes its bots
(``SharedRow.bot_makers``) and whether they answer calls from other
workspaces' group chats (``SharedRow.bot_outside_calls``, off by default),
and deleting a workspace bots live in.

Neither grants reach, so a manager or an admin of the workspace's
organization sets them on their own, outside the audience's revision
(``set_bot_settings``); a full edit carries them with the rest
(``save_edits``). A delete is refused while bots live in the workspace,
except the console's, which deletes them with it (``force_bots``).
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.database.shared_workspaces import SharedRow
from src.server.database.workspace import WorkspaceHasBots
from pydantic import ValidationError

from src.server.models.shared_workspace import ConsoleSettings, MemberContextView, SharingUpdate
from src.server.services.account import AccountUnknown
from src.server.services.account_contract import Account, Org, Team
from src.server.services.features import Member
from src.server.services.policy import ALLOW_ALL
from src.server.services.shared_workspaces import access, service
from src.server.services.shared_workspaces.access import SharedAccess

HOLDER = "shared-00000000-0000-4000-8000-0000000000ab"
ORG = "org-n"
ANA = "a0000000-0000-4000-8000-000000000001"
WS = "55555555-5555-4555-8555-555555555555"
ROW = SharedRow(WS, HOLDER, ORG, everyone=False, created_by=ANA, share_out="managers")
T0 = datetime(2026, 12, 17, 9, 0, tzinfo=timezone.utc)


def _shared(role: str = "manager", **row) -> SharedAccess:
    return SharedAccess(replace(ROW, **row), ANA, role)


def _account_in(
    org: Org | None, *, teams: tuple[Team, ...] = (), cached: Account | None = None
):
    """The caller's account as the auth service answers it now; ``cached`` is
    what an ask that does not recheck reads, the same when not given."""
    now = Account(org=org, features={"teams": True}, teams=teams)

    async def org_member(_user_id, feature=None, *, recheck=False):
        assert feature == "shared_workspaces"
        account = now if recheck or cached is None else cached
        if account.org is None or account.suspended:
            return None
        return Member(account, account.org, ALLOW_ALL)

    return patch.object(access.features, "org_member", org_member)


def _writes():
    return (
        patch.object(service.db, "set_bot_settings", AsyncMock(return_value=True)),
        patch("src.server.services.activity.record", MagicMock()),
        patch.object(service, "publish_workspace_changed", AsyncMock()),
    )


# -- set on its own ----------------------------------------------------------


@pytest.mark.asyncio
async def test_a_manager_sets_it_and_it_is_recorded_and_told():
    a, b, c = _writes()
    with a as wrote, b as record, c as told:
        await service.set_bot_settings(_shared(), bot_makers="managers")
    wrote.assert_awaited_once_with(WS, bot_makers="managers", bot_outside_calls=None)
    assert record.call_args.kwargs["detail"] == {"bot_makers": "managers", "was_bot_makers": "members"}
    told.assert_awaited_once_with(ORG, WS, "updated")


@pytest.mark.asyncio
async def test_an_admin_of_its_organization_sets_it_without_managing_it():
    a, b, c = _writes()
    with (
        a as wrote, b, c,
        patch.object(service, "acts_as_manager", AsyncMock(return_value=False)),
        _account_in(Org(ORG, "N", admin=True)),
    ):
        await service.set_bot_settings(_shared("member"), bot_makers="managers")
    wrote.assert_awaited_once_with(WS, bot_makers="managers", bot_outside_calls=None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "org",
    [Org(ORG, "N", admin=False), Org("org-other", "O", admin=True), None],
    ids=["member", "admin-of-another-org", "no-org"],
)
async def test_anyone_else_is_refused(org):
    a, b, c = _writes()
    with (
        a as wrote, b, c,
        patch.object(service, "acts_as_manager", AsyncMock(return_value=False)),
        _account_in(org),
        pytest.raises(HTTPException) as refused,
    ):
        await service.set_bot_settings(_shared("member"), bot_makers="managers")
    assert (refused.value.status_code, refused.value.detail["type"]) == (403, "managers_only")
    wrote.assert_not_awaited()


DESK = Team(id="team-desk", name="Desk", role="member")
ADMIN = Org(ORG, "N", admin=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "now, teams",
    [
        (Org(ORG, "N", admin=False), (DESK,)),
        (Org(ORG, "N", suspended=True, admin=True), (DESK,)),
        (ADMIN, ()),
    ],
    ids=["demoted", "suspended", "out-of-the-team-that-reaches-it"],
)
async def test_an_admins_right_lost_since_the_cached_account_changes_nothing(now, teams):
    """The team's workspace is reached through the team alone."""
    shared = replace(_shared("member", everyone=False, team_ids=(DESK.id,)), listed=False)
    cached = Account(org=ADMIN, features={"teams": True}, teams=(DESK,))
    a, b, c = _writes()
    with (
        a as wrote, b, c,
        patch.object(service, "acts_as_manager", AsyncMock(return_value=False)),
        _account_in(now, teams=teams, cached=cached),
    ):
        assert await service.may_set_bots(shared)
        with pytest.raises(HTTPException) as refused:
            await service.set_bot_settings(shared, bot_makers="managers")
    assert (refused.value.status_code, refused.value.detail["type"]) == (403, "managers_only")
    wrote.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_change_waits_while_the_admins_role_cannot_be_asked():
    a, b, c = _writes()
    with (
        a as wrote, b, c,
        patch.object(service, "acts_as_manager", AsyncMock(return_value=False)),
        patch.object(access.features, "org_member", AsyncMock(side_effect=AccountUnknown())),
        pytest.raises(HTTPException) as refused,
    ):
        await service.set_bot_settings(_shared("member"), bot_makers="managers")
    assert refused.value.status_code == 503
    wrote.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_manager_turns_outside_calls_on_and_it_is_recorded():
    a, b, c = _writes()
    with a as wrote, b as record, c as told:
        await service.set_bot_settings(_shared(), bot_outside_calls=True)
    wrote.assert_awaited_once_with(WS, bot_makers=None, bot_outside_calls=True)
    assert record.call_args.kwargs["detail"] == {
        "bot_outside_calls": True, "was_bot_outside_calls": False,
    }
    told.assert_awaited_once_with(ORG, WS, "updated")


@pytest.mark.asyncio
async def test_both_set_together_are_one_write():
    a, b, c = _writes()
    with a as wrote, b as record, c:
        await service.set_bot_settings(
            _shared(bot_outside_calls=True), bot_makers="managers", bot_outside_calls=False
        )
    wrote.assert_awaited_once_with(WS, bot_makers="managers", bot_outside_calls=False)
    assert record.call_args.kwargs["detail"] == {
        "bot_makers": "managers", "was_bot_makers": "members",
        "bot_outside_calls": False, "was_bot_outside_calls": True,
    }


@pytest.mark.asyncio
async def test_an_org_admin_turns_outside_calls_on_and_anyone_else_is_refused():
    a, b, c = _writes()
    with (
        a as wrote, b, c,
        patch.object(service, "acts_as_manager", AsyncMock(return_value=False)),
        _account_in(Org(ORG, "N", admin=True)),
    ):
        await service.set_bot_settings(_shared("member"), bot_outside_calls=True)
    wrote.assert_awaited_once_with(WS, bot_makers=None, bot_outside_calls=True)
    a, b, c = _writes()
    with (
        a as wrote, b, c,
        patch.object(service, "acts_as_manager", AsyncMock(return_value=False)),
        _account_in(Org(ORG, "N", admin=False)),
        pytest.raises(HTTPException) as refused,
    ):
        await service.set_bot_settings(_shared("member"), bot_outside_calls=True)
    assert (refused.value.status_code, refused.value.detail["type"]) == (403, "managers_only")
    wrote.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_workspace_gone_meanwhile_is_not_available():
    with (
        patch.object(service.db, "set_bot_settings", AsyncMock(return_value=False)),
        patch("src.server.services.activity.record", MagicMock()) as record,
        pytest.raises(HTTPException),
    ):
        await service.set_bot_settings(_shared(), bot_outside_calls=True)
    record.assert_not_called()


@pytest.mark.asyncio
async def test_setting_it_as_it_is_writes_and_records_nothing():
    a, b, c = _writes()
    with a as wrote, b as record, c as told:
        await service.set_bot_settings(_shared(), bot_makers="members", bot_outside_calls=False)
    wrote.assert_not_awaited()
    record.assert_not_called()
    told.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_console_sets_it_for_a_workspace_of_its_organization_alone():
    a, b, c = _writes()
    with a as wrote, b as record, c, patch.object(service.db, "get_live_in_org", AsyncMock(return_value=ROW)):
        await service.set_bot_settings_for_console(WS, ORG, "u-admin", bot_makers="managers")
    wrote.assert_awaited_once_with(WS, bot_makers="managers", bot_outside_calls=None)
    assert record.call_args.args[0] == "u-admin"
    assert record.call_args.kwargs["detail"]["from_console"] is True
    with (
        patch.object(service.db, "get_live_in_org", AsyncMock(return_value=None)),
        pytest.raises(HTTPException) as refused,
    ):
        await service.set_bot_settings_for_console(WS, "org-other", "u-admin", bot_makers="managers")
    assert refused.value.status_code == 404


@pytest.mark.asyncio
async def test_the_console_turns_outside_calls_on():
    a, b, c = _writes()
    with a as wrote, b as record, c, patch.object(service.db, "get_live_in_org", AsyncMock(return_value=ROW)):
        await service.set_bot_settings_for_console(WS, ORG, "u-admin", bot_outside_calls=True)
    wrote.assert_awaited_once_with(WS, bot_makers=None, bot_outside_calls=True)
    assert record.call_args.kwargs["detail"]["from_console"] is True


def test_the_consoles_settings_body_needs_one_and_takes_either():
    assert ConsoleSettings(bot_outside_calls=True).bot_makers is None
    assert ConsoleSettings(bot_makers="managers").bot_outside_calls is None
    with pytest.raises(ValidationError):
        ConsoleSettings()
    with pytest.raises(ValidationError):
        ConsoleSettings(bot_outside_calls="yes")


@pytest.mark.asyncio
async def test_the_console_route_passes_both_through():
    from src.server.app import shared_workspaces as routes

    with (
        patch.object(routes.service, "set_bot_settings_for_console", AsyncMock()) as set_it,
        patch.object(routes, "_console_entry_of", AsyncMock(return_value=None)),
    ):
        await routes.update_settings_for_console(
            WS, ConsoleSettings(bot_outside_calls=True), org_id=ORG, actor_id="u-admin"
        )
    set_it.assert_awaited_once_with(
        WS, ORG, "u-admin", bot_makers=None, bot_outside_calls=True
    )


def test_the_console_entry_says_whether_its_bots_answer_outside():
    from src.server.app import shared_workspaces as routes

    row = {
        "workspace_id": WS, "name": "N", "created_by": ANA, "created_at": T0, "everyone": False,
        "team_ids": [], "share_out": "managers", "members": [],
    }
    assert routes._console_entry(row).bot_outside_calls is False
    assert routes._console_entry({**row, "bot_outside_calls": True}).bot_outside_calls is True


@pytest.mark.asyncio
async def test_the_members_patch_with_only_bot_makers_needs_no_manager():
    from src.server.app import shared_workspaces as routes

    found = AsyncMock(return_value=_shared("member"))
    with (
        patch.object(routes, "_shared", found),
        patch.object(routes.service, "set_bot_settings", AsyncMock()) as set_it,
        patch.object(routes.service, "update_sharing", AsyncMock()) as full,
        patch.object(routes, "_saved_members", AsyncMock(return_value=None)),
    ):
        await routes.update_sharing(
            WS, SharingUpdate(bot_makers="managers"), SimpleNamespace(user_id=ANA, computer_id=None)
        )
        await routes.update_sharing(
            WS, SharingUpdate(bot_outside_calls=True, bot_makers="members"),
            SimpleNamespace(user_id=ANA, computer_id=None),
        )
    # Read as a member: the service decides who may set it.
    assert found.await_args.kwargs == {}
    assert [c.kwargs for c in set_it.await_args_list] == [
        {"bot_makers": "managers", "bot_outside_calls": None},
        {"bot_makers": "members", "bot_outside_calls": True},
    ]
    full.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_computer_token_cannot_set_it():
    from src.server.app import shared_workspaces as routes

    with (
        patch.object(routes.service, "set_bot_settings", AsyncMock()) as set_it,
        pytest.raises(HTTPException) as refused,
    ):
        await routes.update_sharing(
            WS, SharingUpdate(bot_outside_calls=True),
            SimpleNamespace(user_id=ANA, computer_id="computer-1"),
        )
    assert refused.value.status_code == 403
    set_it.assert_not_awaited()


def test_the_bot_settings_alone_are_their_own_change():
    assert SharingUpdate(bot_makers="managers").only_bot_settings
    assert SharingUpdate(bot_outside_calls=True).only_bot_settings
    assert SharingUpdate(bot_outside_calls=False, bot_makers="members").only_bot_settings
    assert not SharingUpdate(bot_makers="managers", member_bots=False).only_bot_settings
    assert not SharingUpdate(bot_outside_calls=True, sharing="none").only_bot_settings
    assert SharingUpdate(bot_outside_calls=False).changes_settings


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("role", "org", "can"),
    [
        ("manager", Org(ORG, "N", admin=False), True),
        ("member", Org(ORG, "N", admin=True), True),
        ("member", Org(ORG, "N", admin=False), False),
    ],
    ids=["manager", "admin-not-manager", "member"],
)
async def test_the_members_view_says_whether_the_caller_may_set_them(role, org, can):
    """The answer the save itself gives, to the same caller."""
    shared = _shared(role)
    context = MemberContextView(organization=False, workspace=False, offered=False)
    a, b, c = _writes()
    with (
        a as wrote, b, c,
        patch("src.server.services.shared_workspaces.access.has_active_manager", AsyncMock(return_value=True)),
        _account_in(org),
        patch.object(service.db, "list_members", AsyncMock(return_value=[])),
        patch.object(service.workspace_db, "get_workspace", AsyncMock(return_value={"name": "Desk"})),
        patch.object(service.member_context, "view_for", AsyncMock(return_value=context)),
        patch.object(service.drive, "views", AsyncMock(return_value=[])),
    ):
        view = await service.members_view(shared)
        try:
            await service.set_bot_settings(shared, bot_outside_calls=True)
        except HTTPException as e:
            assert e.status_code == 403
    assert view.you.can_set_bots is can
    assert wrote.await_count == int(can)


# -- the full edit ---------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_full_edit_writes_and_records_it_with_the_audience():
    record, stored = MagicMock(), AsyncMock(return_value=False)
    with (
        patch.object(service, "_commit", stored),
        patch("src.server.services.activity.record", record),
        patch.object(service, "publish_workspace_changed", AsyncMock()) as told,
        patch.object(service, "publish_members_changed", AsyncMock()),
    ):
        await service.update_sharing(_shared(), SharingUpdate(bot_makers="managers", member_bots=True))
    edits, update_audience = stored.await_args.args[1], stored.await_args.args[4]
    assert edits.bot_makers == "managers" and update_audience is True
    assert record.call_args.kwargs["detail"] == {"bot_makers": "managers", "was_bot_makers": "members"}
    told.assert_awaited_once_with(ORG, WS, "updated")


@pytest.mark.asyncio
async def test_a_full_edit_carries_outside_calls_with_the_audience():
    record, stored = MagicMock(), AsyncMock(return_value=False)
    with (
        patch.object(service, "_commit", stored),
        patch("src.server.services.activity.record", record),
        patch.object(service, "publish_workspace_changed", AsyncMock()),
        patch.object(service, "publish_members_changed", AsyncMock()),
    ):
        await service.update_sharing(_shared(), SharingUpdate(bot_outside_calls=True, member_bots=True))
    edits, update_audience = stored.await_args.args[1], stored.await_args.args[4]
    assert edits.bot_outside_calls is True and update_audience is True
    assert record.call_args.kwargs["detail"] == {
        "bot_outside_calls": True, "was_bot_outside_calls": False,
    }


# -- deleting a workspace bots live in --------------------------------------------


@pytest.fixture
def deleting():
    manager = MagicMock()
    manager.remove_computer_with_workspaces = AsyncMock()
    manager.delete_workspace = AsyncMock()
    with (
        patch.object(service.workspace_db, "get_workspace", AsyncMock(return_value={"computer_id": "c-1"})),
        patch.object(service.db, "get_shared_workspace", AsyncMock(return_value=ROW)),
        patch.object(service.workspace_manager.WorkspaceManager, "get_instance", return_value=manager),
        patch("src.server.services.activity.record", MagicMock()),
        patch.object(service, "publish_workspace_changed", AsyncMock()),
        patch.object(service, "nudge", MagicMock()),
    ):
        yield manager


@pytest.mark.asyncio
async def test_a_delete_is_refused_before_anything_stops_while_bots_live_there(deleting):
    refused = WorkspaceHasBots(["b-1"], ["Desk"])
    with (
        patch.object(service.workspace_db, "refuse_if_bots", AsyncMock(side_effect=refused)),
        pytest.raises(WorkspaceHasBots),
    ):
        await service.delete(WS, ANA)
    deleting.remove_computer_with_workspaces.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_delete_with_no_bots_there_is_checked_and_not_forced(deleting):
    with patch.object(service.workspace_db, "refuse_if_bots", AsyncMock()) as checked:
        await service.delete(WS, ANA)
    checked.assert_awaited_once_with(WS)
    assert deleting.remove_computer_with_workspaces.await_args.kwargs["force_bots"] is False


@pytest.mark.asyncio
async def test_the_consoles_delete_removes_its_bots_with_it(deleting):
    with (
        patch.object(service.db, "get_live_in_org", AsyncMock(return_value=ROW)),
        patch.object(service.workspace_db, "refuse_if_bots", AsyncMock()) as checked,
    ):
        await service.delete_for_console(WS, ORG, "u-admin")
    checked.assert_not_awaited()
    assert deleting.remove_computer_with_workspaces.await_args.kwargs["force_bots"] is True


@pytest.mark.asyncio
async def test_the_consoles_delete_of_a_workspace_with_no_computer_forces_too(deleting):
    with (
        patch.object(service.workspace_db, "get_workspace", AsyncMock(return_value={"computer_id": None})),
        patch.object(service.db, "get_live_in_org", AsyncMock(return_value=ROW)),
    ):
        await service.delete_for_console(WS, ORG, "u-admin")
    deleting.delete_workspace.assert_awaited_once_with(WS, force_bots=True)
