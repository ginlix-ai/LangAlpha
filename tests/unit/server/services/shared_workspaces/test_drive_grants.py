"""The audience and a workspace's Drive grants are independent."""

from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from src.server.database.drive.records import Space
from src.server.database.shared_workspaces import SharedRow
from src.server.models.shared_workspace import DriveGrant, SharingUpdate
from src.server.services import features
from src.server.services.account_contract import Account, Org, Team
from src.server.services.shared_workspaces import drive, service, teams
from src.server.services.shared_workspaces.access import SharedAccess

pytestmark = pytest.mark.asyncio

ORG = Org("org", "Northfield")
TEAM = Team("trading", "Trading", "member")
ALICE = features.Member(Account(org=ORG, teams=(TEAM,)), ORG, None)
SPACE = Space(
    str(uuid4()),
    "team",
    None,
    datetime.now(UTC),
    org_id=ORG.id,
    team_id=TEAM.id,
    name=TEAM.name,
    folder="team-trading",
    grantor="alice",
)
ROW = SharedRow(
    "ws",
    "shared-1",
    ORG.id,
    False,
    "alice",
    "managers",
    team_ids=("research",),
    has_drive=True,
)
ACCESS = SharedAccess(ROW, "alice", "manager")


@pytest.fixture(autouse=True)
def roster(monkeypatch):
    monkeypatch.setattr(drive.membership, "membership_epochs", AsyncMock(side_effect=lambda users: (0,) * len(users)))
    read = AsyncMock(
        return_value=teams.Roster(
            TEAM.id,
            TEAM.name,
            ORG.id,
            (teams.RosterMember("alice", "Alice", None, "member", True),),
        )
    )
    monkeypatch.setattr(teams, "read_roster", read)
    member = Account(org=ORG)
    monkeypatch.setattr(drive.account, "read_standing", AsyncMock(return_value=drive.account.Standing(member, member)))
    monkeypatch.setattr(
        drive.spaces, "workspace_grants", AsyncMock(return_value=[SPACE])
    )
    monkeypatch.setattr(service.db, "list_members", AsyncMock(return_value=[{"user_id": "alice", "role": "manager"}]))
    return read


async def test_grant_needs_current_access(monkeypatch):
    found = AsyncMock(return_value=ALICE)
    monkeypatch.setattr(features, "org_member", found)
    monkeypatch.setattr(features, "org_flags", lambda _: {"drive": True})
    monkeypatch.setattr(
        drive.spaces, "files_by_id", AsyncMock(return_value={SPACE.space_id: SPACE})
    )
    grants = [DriveGrant(space_id=SPACE.space_id, writable=False)]
    [granted] = await drive.checked("alice", ORG.id, grants)
    assert not granted.writable
    found.assert_awaited_once_with("alice", "drive", recheck=True)
    found.return_value = replace(ALICE, account=Account(org=ORG))
    with pytest.raises(HTTPException) as denied:
        await drive.checked("alice", ORG.id, grants)
    assert denied.value.status_code == 403


async def test_only_exceptions_warn_and_confirmation_is_specific(roster):
    assert not await drive.confirm([SPACE], {"alice"}, None, team_ids=("trading",))
    assert not await drive.confirm(
        [replace(SPACE, kind="org", team_id=None)], set(), None, everyone=True
    )
    with pytest.raises(HTTPException) as warning:
        await drive.confirm([SPACE], set(), None, team_ids=("research",))
    with pytest.raises(HTTPException) as multi:
        await drive.confirm([SPACE], set(), None, team_ids=("trading", "research"))
    assert multi.value.detail["type"] == "drive_warning"
    detail = warning.value.detail
    assert detail["spaces"] == [{"name": "Trading", "writable": True}]
    key = detail["confirmation"]
    assert await drive.confirm([SPACE], set(), key, team_ids=("research",))
    with pytest.raises(HTTPException):
        await drive.confirm([SPACE], set(), key, everyone=True)
    with pytest.raises(HTTPException):
        await drive.confirm(
            [replace(SPACE, read_only=True)], set(), key, team_ids=("research",)
        )
    roster.side_effect = teams.RosterUnavailable()
    with pytest.raises(HTTPException) as unknown:
        await drive.confirm([SPACE], {"alice"}, None)
    assert await drive.confirm([SPACE], {"alice"}, unknown.value.detail["confirmation"])


async def test_invite_warns_before_inserting_and_records_the_decision(monkeypatch):
    monkeypatch.setattr(
        service, "_resolve_person", AsyncMock(return_value={"user_id": "bob"})
    )
    add, record = AsyncMock(return_value=True), Mock()
    monkeypatch.setattr(service, "_commit", add)
    monkeypatch.setattr(service.activity, "record", record)
    monkeypatch.setattr(service, "publish_members_changed", AsyncMock())
    with pytest.raises(HTTPException) as warning:
        await service.add_member(ACCESS, "bob@example.org", "member")
    assert warning.value.status_code == 409
    add.assert_not_awaited()
    await service.add_member(
        ACCESS, "bob@example.org", "member", warning.value.detail["confirmation"]
    )
    add.assert_awaited_once()
    detail, refused = service.activity.clean_detail(record.call_args.kwargs["detail"])
    assert not refused
    assert detail["drive_warning_accepted"] is True
    assert detail["drive_warning_spaces"] == [f"{SPACE.space_id}:write"]


async def test_grant_survives_drift_and_can_be_removed_without_access(monkeypatch):
    monkeypatch.setattr(features, "org_member", AsyncMock(return_value=None))
    [view] = await drive.views(ACCESS, {"bob"})
    assert view.outside_team and view.grantor_has_access is False
    change = AsyncMock()
    monkeypatch.setattr(service, "_commit", change)
    monkeypatch.setattr(service, "publish_members_changed", AsyncMock())
    record = Mock()
    monkeypatch.setattr(service.activity, "record", record)
    await service.change_drive(ACCESS, UUID(SPACE.space_id), None, None)
    detail, refused = service.activity.clean_detail(record.call_args.kwargs["detail"])
    assert not refused and detail == {"disconnected": [SPACE.space_id], "drive": []}
    assert change.await_args.args[1].drive == {UUID(SPACE.space_id): None}


async def test_opening_to_everyone_warns_even_without_an_invitation(monkeypatch):
    update = AsyncMock()
    monkeypatch.setattr(service, "_commit", update)
    with pytest.raises(HTTPException) as warning:
        await service.update_sharing(ACCESS, SharingUpdate(everyone=True))
    assert warning.value.detail["type"] == "drive_warning"
    update.assert_not_awaited()


async def test_an_admin_can_grant_through_any_currently_named_team(monkeypatch):
    admin = replace(TEAM, role="admin")
    shared = replace(
        ACCESS, row=replace(ROW, team_ids=("research", TEAM.id)), role="member",
        team=Team("research", "Research", "admin"),
    )
    fresh = features.Member(Account(org=ORG, teams=(admin,)), ORG, None)
    monkeypatch.setattr(features, "org_member", AsyncMock(return_value=fresh))
    monkeypatch.setattr(features, "org_flags", lambda _: {"drive": True})
    monkeypatch.setattr(drive.spaces, "files_by_id", AsyncMock(return_value={SPACE.space_id: SPACE}))
    grant = DriveGrant(space_id=SPACE.space_id, writable=True)
    assert await drive._checked_changes(shared, [grant]) == [SPACE]


async def test_a_former_team_admin_cannot_connect_even_a_drive_they_still_hold(
    monkeypatch,
):
    former_admin = replace(
        ACCESS, role="member", team=Team("research", "Research", "admin")
    )
    monkeypatch.setattr(features, "org_member", AsyncMock(return_value=ALICE))
    monkeypatch.setattr(features, "org_flags", lambda _: {"drive": True})
    with pytest.raises(HTTPException) as denied:
        await service.change_drive(former_admin, UUID(SPACE.space_id), True, None)
    assert denied.value.detail["type"] == "shared_workspace_manager_only"


async def test_batch_cannot_demote_the_last_manager_or_submit_a_stale_revision(monkeypatch):
    from src.server.models.shared_workspace import WorkspaceEdits

    monkeypatch.setattr(service.db, "list_members", AsyncMock(return_value=[
        {"user_id": "alice", "role": "manager"}, {"user_id": "bob", "role": "member"},
    ]))
    edits = WorkspaceEdits(
        access_revision=0, everyone=False, team_ids=["research"],
        roles={"alice": "member"}, drive={SPACE.space_id: None},
    )
    with pytest.raises(HTTPException) as refused:
        await service.save_edits(ACCESS, edits)
    assert refused.value.detail["type"] == "last_manager"

    edits.access_revision = 1
    with pytest.raises(HTTPException) as stale:
        await service.save_edits(ACCESS, edits)
    assert stale.value.detail["type"] == "workspace_access_changed"

@pytest.mark.parametrize("team_id", [None, "research", "another"])
async def test_legacy_team_patch_cannot_overwrite_a_multi_team_workspace(team_id):
    shared = replace(ACCESS, row=replace(ROW, team_ids=("research", "trading")))
    with pytest.raises(HTTPException) as refused:
        await service.update_sharing(shared, SharingUpdate(team_id=team_id))
    assert refused.value.detail["type"] == "workspace_access_changed"


async def test_org_drive_needs_no_team_exemption_for_an_invitation(monkeypatch):
    org_space = replace(SPACE, kind="org", team_id=None, folder="org")
    monkeypatch.setattr(drive.spaces, "workspace_grants", AsyncMock(return_value=[org_space]))
    shared = replace(ACCESS, role="member", acting_manager=True)
    edits = service._current(ROW)
    edits.add = ["bob@example.org"]
    assert await drive.review_edits(shared, edits, {"alice", "bob"}, added=("bob",)) == ([], {}, ())
    drive.membership.membership_epochs.assert_not_awaited()
    drive.account.read_standing.assert_not_awaited()


async def test_fallback_manager_cannot_expand_a_connected_team_drives_audience():
    shared = replace(ACCESS, role="member", acting_manager=True)
    with pytest.raises(HTTPException) as refused:
        await service.update_sharing(shared, SharingUpdate(everyone=True))
    assert refused.value.status_code == 403


@pytest.mark.parametrize("everyone", [True, False])
async def test_listing_an_existing_recipient_needs_no_drive_confirmation(monkeypatch, everyone):
    row = replace(ROW, everyone=everyone, team_ids=() if everyone else ("trading",))
    monkeypatch.setattr(service, "_resolve_person", AsyncMock(return_value={"user_id": "bob"}))
    live = AsyncMock(return_value=drive.account.Standing(ALICE.account, ALICE.account))
    monkeypatch.setattr(drive.account, "read_standing", live)
    commit = AsyncMock()
    monkeypatch.setattr(service, "_commit", commit)
    monkeypatch.setattr(service.activity, "record", Mock())
    monkeypatch.setattr(service, "publish_members_changed", AsyncMock())
    await service.add_member(replace(ACCESS, row=row), "bob@example.org", "member")
    commit.assert_awaited_once()
    if everyone:
        live.assert_not_awaited()
    else:
        live.assert_awaited_once_with("bob", recheck=True, answered_only=True)


async def test_departure_after_invite_lookup_restores_drive_warning(monkeypatch):
    monkeypatch.setattr(service, "_resolve_person", AsyncMock(return_value={"user_id": "bob"}))
    monkeypatch.setattr(drive.account, "account_for", AsyncMock(return_value=ALICE.account))
    commit = AsyncMock()
    monkeypatch.setattr(service, "_commit", commit)
    shared = replace(ACCESS, row=replace(ROW, team_ids=("trading",)))
    with pytest.raises(HTTPException) as refused:
        await service.add_member(shared, "bob@example.org", "member")
    assert refused.value.detail["type"] == "drive_warning"
    commit.assert_not_awaited()


@pytest.mark.parametrize(
    "handler, mutation, body, extra",
    [
        ("save_members", "save_edits", "WorkspaceEdits", {"access_revision": 0, "everyone": False, "team_ids": []}),
        ("add_member", "add_member", "MemberAdd", {"email": "bob@example.org"}),
        ("update_sharing", "update_sharing", "SharingUpdate", {"everyone": True}),
        ("change_drive", "change_drive", "DriveChange", {"writable": True}),
        ("update_member", "set_role", "MemberUpdate", {"role": "manager"}),
    ],
)
@pytest.mark.parametrize("failure", ["lost_access", "view_unavailable"])
async def test_saved_mutations_do_not_repeat_on_reload_failure(monkeypatch, handler, mutation, body, extra, failure):
    from src.server.app import shared_workspaces as route

    saved = AsyncMock()
    monkeypatch.setattr(service, mutation, saved)
    lost = failure == "lost_access"
    reload = route.NoAccess(404) if lost else ACCESS
    monkeypatch.setattr(route, "_shared", AsyncMock(side_effect=[ACCESS, reload]))
    monkeypatch.setattr(service, "members_view", AsyncMock(side_effect=TimeoutError))
    args = {"update_member": ["bob"], "change_drive": [UUID(SPACE.space_id)]}.get(handler, [])
    response = await getattr(route, handler)(
        ROW.workspace_id, *args, getattr(route, body)(**extra), Mock(user_id=ACCESS.caller, computer_id=None)
    )
    saved.assert_awaited_once()
    assert route._shared.await_count == 2
    if lost:
        service.members_view.assert_not_awaited()
    else:
        service.members_view.assert_awaited_once_with(ACCESS)
    if lost and handler == "save_members":
        assert response is None
    else:
        assert response.status_code == 204 and not response.body


async def test_failed_write_still_fails_before_reloading(monkeypatch):
    from src.server.app import shared_workspaces as route

    monkeypatch.setattr(route, "_shared", AsyncMock(return_value=ACCESS))
    monkeypatch.setattr(service, "add_member", AsyncMock(side_effect=HTTPException(409)))
    with pytest.raises(HTTPException) as error:
        await route.add_member(
            ROW.workspace_id, route.MemberAdd(email="bob@example.org"), Mock(user_id=ACCESS.caller)
        )
    assert error.value.status_code == 409
    route._shared.assert_awaited_once()


@pytest.mark.parametrize(
    "before, after, grows, warns",
    [
        (True, False, False, False),
        (False, False, False, False),
        (True, True, False, False),
        (False, True, False, True),
        (True, False, True, True),
        (None, False, False, True),
    ],
)
async def test_drive_warning_only_for_new_access(monkeypatch, before, after, grows, warns):
    existing = [] if before is None else [replace(SPACE, read_only=not before)]
    monkeypatch.setattr(drive.spaces, "workspace_grants", AsyncMock(return_value=existing))
    grant = replace(SPACE, read_only=not after)
    monkeypatch.setattr(drive, "_checked_changes", AsyncMock(return_value=[grant]))
    edits = service._current(ROW)
    edits.drive = {UUID(SPACE.space_id): after}
    if warns:
        with pytest.raises(HTTPException) as warning:
            await drive.review_edits(ACCESS, edits, {"alice", "bob"}, added=("bob",) if grows else ())
        assert warning.value.detail["type"] == "drive_warning"
    else:
        grants, warning_detail, _ = await drive.review_edits(
            ACCESS, edits, {"alice", "bob"}, added=("bob",) if grows else ()
        )
        assert grants == [grant]
        assert warning_detail == {}

async def test_grant_rechecks_access_on_confirmed_retry(monkeypatch):
    member = AsyncMock(return_value=ALICE)
    monkeypatch.setattr(features, "org_member", member)
    monkeypatch.setattr(features, "org_flags", lambda _: {"drive": True})
    monkeypatch.setattr(drive.spaces, "files_by_id", AsyncMock(return_value={SPACE.space_id: SPACE}))
    commit = AsyncMock()
    monkeypatch.setattr(service, "_commit", commit)
    shared = replace(ACCESS, row=replace(ROW, has_drive=False))
    with pytest.raises(HTTPException) as warning:
        await service.change_drive(shared, UUID(SPACE.space_id), True, None)
    key = warning.value.detail["confirmation"]
    member.return_value = replace(ALICE, account=Account(org=ORG))
    with pytest.raises(HTTPException) as denied:
        await service.change_drive(shared, UUID(SPACE.space_id), True, key)
    assert denied.value.detail["type"] == "drive_access_required"
    commit.assert_not_awaited()


async def test_retained_drive_ignores_existing_outsiders_but_upgrade_checks_everyone(monkeypatch):
    shared = replace(ACCESS, row=replace(ROW, team_ids=()))
    edits = service._current(shared.row)
    people = {"outside", "alice"}
    assert await drive.review_edits(shared, edits, people, added=("alice",)) == ([], {}, ())
    monkeypatch.setattr(drive.spaces, "workspace_grants", AsyncMock(return_value=[replace(SPACE, read_only=True)]))
    monkeypatch.setattr(drive, "_checked_changes", AsyncMock(return_value=[SPACE]))
    edits.drive = {UUID(SPACE.space_id): True}
    with pytest.raises(HTTPException) as warning:
        await drive.review_edits(shared, edits, people, added=("alice",))
    assert warning.value.detail["type"] == "drive_warning"


async def test_retained_drive_checks_current_admin_on_any_named_team(monkeypatch):
    shared = replace(
        ACCESS, role="member", team=Team("research", "Research", "admin"),
        row=replace(ROW, team_ids=("research", TEAM.id)),
    )
    member = AsyncMock(return_value=ALICE)
    monkeypatch.setattr(features, "org_member", member)
    monkeypatch.setattr(features, "org_flags", lambda _: {"drive": True})
    with pytest.raises(HTTPException) as refused:
        await service.update_sharing(shared, SharingUpdate(everyone=True))
    assert refused.value.detail["type"] == "shared_workspace_manager_only"
    member.assert_awaited_once_with("alice", "drive", recheck=True)
    member.return_value = replace(ALICE, account=Account(org=ORG, teams=(replace(TEAM, role="admin"),)))
    with pytest.raises(HTTPException) as warning:
        await service.update_sharing(shared, SharingUpdate(everyone=True))
    assert warning.value.detail["type"] == "drive_warning"


async def test_console_promotion_rechecks_team_reach_before_skipping_confirmation(monkeypatch):
    row = replace(ROW, team_ids=("research",))
    monkeypatch.setattr(service.db, "get_live_in_org", AsyncMock(return_value=row))
    monkeypatch.setattr(service.db, "get_member_role", AsyncMock(return_value=None))
    monkeypatch.setattr(service.users_db, "names_of", AsyncMock(return_value={"bob": "Bob"}))
    monkeypatch.setattr(service.account, "active_in", AsyncMock(return_value=True))
    commit = AsyncMock()
    monkeypatch.setattr(service.db, "make_manager", commit)
    with pytest.raises(HTTPException) as refused:
        await service.make_manager_for_console("ws", ORG.id, "actor", "bob")
    drive.account.read_standing.assert_awaited_once_with("bob", recheck=True, answered_only=True)
    assert refused.value.detail["type"] == "drive_warning"
    commit.assert_not_awaited()
