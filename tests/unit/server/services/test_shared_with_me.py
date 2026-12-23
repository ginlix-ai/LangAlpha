"""What is on a person's list of files others share with them: the files its
rows offer that still open for them and that they do not have themselves."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.server.database.drive.records import DriveError
from src.server.database.shared_with_me import SharedFile
from src.server.services import shared_with_me
from src.server.services.account import AccountUnknown
from src.server.services.account_contract import Account, Org, Team

pytestmark = pytest.mark.asyncio

ME, MEI, HOLDER, TEAM_DRIVE = "me", "mei", "shared-h1", "drive-space-s9"
ACCOUNT = Account(org=Org("org-a", "Acme"), teams=(Team("t-1", "Semis", "member"),))


def _file(code: str, owner=MEI, *, workspace=None, audience="organization", team=None) -> SharedFile:
    return SharedFile(
        code=code, name=f"{code}.md", owner_id=owner, workspace_id=workspace, audience=audience,
        audience_team_id=team, updated_at=datetime(2026, 1, 1, tzinfo=timezone.utc), opened_at=None,
    )


@pytest.fixture
def world(monkeypatch):
    """The files the rows offer, and what each rule answers for them."""
    state = SimpleNamespace(
        files=[], refused=set(), private_owners=set(), drive_off=set(), inside={}, account=ACCOUNT,
    )

    async def admits_member(viewer, owner, team):
        return (owner, team) not in state.refused

    async def verdict(check):
        return state.inside.get(await check, "not")

    async def workspace_access(workspace, viewer):
        return workspace["workspace_id"]

    for name, value in {
        "account_for": AsyncMock(side_effect=lambda _: state.account),
        "admits_member": AsyncMock(side_effect=admits_member),
        "serves_public_links": AsyncMock(side_effect=lambda owner: owner not in state.private_owners),
        "drive_on": AsyncMock(side_effect=lambda owner, viewer: owner not in state.drive_off),
        "get_workspace": AsyncMock(side_effect=lambda ws: {"workspace_id": ws}),
        "workspace_access": workspace_access,
        "verdict": verdict,
        "names_of": AsyncMock(side_effect=lambda ids: {i: i.title() for i in ids}),
    }.items():
        monkeypatch.setattr(shared_with_me, name, value)
    monkeypatch.setattr(
        shared_with_me.drive, "open_spaces", AsyncMock(return_value=[SimpleNamespace(space_id="mine")])
    )

    def candidates(*_, after, limit, **__):
        past = state.files.index(after) + 1 if after else 0
        return state.files[past : past + limit]

    state.candidates = AsyncMock(side_effect=candidates)
    monkeypatch.setattr(shared_with_me.rows, "candidates", state.candidates)
    return state


async def _codes() -> list[str]:
    return [row.file.code for row in (await shared_with_me.listed(ME))[0]]


async def test_the_rows_are_asked_for_the_persons_teams_and_outside_their_drives(world):
    assert await shared_with_me.listed(ME) == ([], False)
    world.candidates.assert_awaited_once_with(
        ME, team_ids=frozenset({"t-1"}), reached_spaces=["mine"], after=None, limit=shared_with_me.LISTED + 1
    )


async def test_what_no_longer_opens_for_them_is_left_out(world):
    world.files = [
        _file("team", team="t-1"), _file("org"), _file("public", audience=None),
        _file("left-team", team="t-2"), _file("no-more-public", "ben", audience=None),
    ]
    world.refused, world.private_owners = {(MEI, "t-2")}, {"ben"}
    assert await _codes() == ["team", "org", "public"]


async def test_a_drives_file_goes_while_the_drive_is_off_and_a_workspaces_stays(world):
    world.files = [_file("drive"), _file("work", workspace="ws-1"), _file("team", TEAM_DRIVE)]
    world.drive_off = {MEI}
    assert await _codes() == ["work", "team"]


async def test_a_shared_workspaces_file_is_left_out_for_the_people_in_it(world):
    world.files = [_file("in", HOLDER, workspace="ws-in"), _file("out", HOLDER, workspace="ws-out")]
    world.inside = {"ws-in": "member"}
    assert await _codes() == ["out"]


async def test_a_file_that_cannot_be_told_about_fails_the_list_rather_than_leave_it(world):
    world.files = [_file("in", HOLDER, workspace="ws-in")]
    world.inside = {"ws-in": "unknown"}
    with pytest.raises(AccountUnknown):
        await shared_with_me.listed(ME)
    world.account = None
    with pytest.raises(AccountUnknown):
        await shared_with_me.listed(ME)


async def test_with_the_drive_unread_the_list_says_so(world):
    shared_with_me.drive.open_spaces.side_effect = DriveError("unavailable", "try again")
    with pytest.raises(DriveError):
        await shared_with_me.listed(ME)


async def test_only_a_members_link_to_one_persons_file_names_who_shared_it(world):
    world.files = [
        _file("team", team="t-1"), _file("org"), _file("public", audience=None),
        _file("shared-work", HOLDER, workspace="ws-out"), _file("team-drive", TEAM_DRIVE, team="t-1"),
    ]
    found, _ = await shared_with_me.listed(ME)
    assert {row.file.code: (row.audience_name, row.shared_by) for row in found} == {
        "team": ("Semis", "Mei"),
        "org": ("Acme", "Mei"),
        "public": (None, None),
        "shared-work": ("Acme", None),
        "team-drive": ("Semis", None),
    }
    shared_with_me.names_of.assert_awaited_once_with([MEI])


async def test_a_long_list_is_cut_and_asks_once_for_each_owner(world):
    world.files = [_file(str(n)) for n in range(shared_with_me.LISTED + 5)]
    found, truncated = await shared_with_me.listed(ME)
    assert (len(found), truncated) == (shared_with_me.LISTED, True)
    assert shared_with_me.admits_member.await_count == shared_with_me.drive_on.await_count == 1


async def test_files_past_many_that_no_longer_open_are_still_listed(world):
    """The rows know nothing of access: two pages of what does not open, then
    what does, each owner asked about once."""
    closed = [_file(f"closed-{n}", team="t-2") for n in range(2 * shared_with_me.LISTED + 2)]
    world.refused = {(MEI, "t-2")}
    world.files = [_file("first"), *closed, _file("last")]
    found, truncated = await shared_with_me.listed(ME)
    assert ([row.file.code for row in found], truncated) == (["first", "last"], False)
    assert (shared_with_me.admits_member.await_count, shared_with_me.drive_on.await_count) == (2, 1)

    # A full list is cut only where another file would be on it.
    full = [_file(str(n)) for n in range(shared_with_me.LISTED)]
    world.files = [*full, *closed]
    assert (await shared_with_me.listed(ME))[1] is False
    world.files = [*full, *closed, _file("one more")]
    found, truncated = await shared_with_me.listed(ME)
    assert (len(found), truncated) == (shared_with_me.LISTED, True)
