"""Who a Drive file's link opens for, and as what: its published page while it
is shared with them, the file in their Drive when it is not and they reach it,
and one 404 for everyone else."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from src.server.app import share_access
from src.server.database.artifacts import Artifact
from src.server.database.drive.keys import path_at, path_from
from src.server.database.drive.records import DriveError
from src.server.database.share_links import ShareLink
from src.server.services import share_audience
from src.server.services.account import AccountUnknown
from src.server.services.account_contract import Org
from src.server.services.artifacts import drive_links

pytestmark = pytest.mark.asyncio

_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)
SPACE = "drive-space-s1"
TEAMMATE, COLLEAGUE, OUTSIDER = "teammate", "colleague", "outsider"
ORG = Org("org-a", "Acme")
PLACE = share_access.DriveAt("team-research", "Coverage/a.md", "Research")


def _link(*, shared=True, audience="organization", team="t-1", owner=SPACE) -> ShareLink:
    artifact = Artifact(
        artifact_id="11111111-2222-4333-8444-555555555555", code="k3Vq9ZtR2mXa", workspace_id=None,
        path="Coverage/a.md", revision=1, keep_updated=False, latest_seq=1, shared_seq=1,
        shared_at=_AT if shared else None, created_at=_AT, created_thread_id=None,
        bound_thread_id=None, legacy_refused=None, files=("a.md",), audience=audience,
        audience_team_id=team, kind="drive_link", entry_id="e1", space_id="s1",
    )
    return ShareLink(
        code=artifact.code, workspace_id=None, path=artifact.path, port=None, title=None,
        shared_at=artifact.shared_at, files=artifact.files, kind="drive_link", artifact=artifact,
        created_at=_AT, owner_id=owner,
    )


@pytest.fixture
def world(monkeypatch):
    """A team's file: ``reaches`` are who has its Drive."""
    state = SimpleNamespace(link=_link(), reaches={TEAMMATE}, unknown=False, on=True)

    async def space_of(artifact, viewer):
        if state.unknown:
            raise DriveError("unavailable", "try again")
        return SimpleNamespace(folder="team-research", name="Research") if viewer in state.reaches else None

    async def member_of(user):
        return ORG if user in (SPACE, TEAMMATE, COLLEAGUE) else None

    monkeypatch.setattr(share_access, "get_link", AsyncMock(side_effect=lambda code: state.link))
    monkeypatch.setattr(share_access.drive_links, "space_of", space_of)
    monkeypatch.setattr(share_access.drive_links, "drive_on", AsyncMock(side_effect=lambda o, v: state.on))
    monkeypatch.setattr(share_access, "serves_public_links", AsyncMock(return_value=True))
    monkeypatch.setattr(share_audience, "teams_door_open", lambda: True)
    monkeypatch.setattr(share_audience, "member_of", member_of)
    monkeypatch.setattr(share_audience, "active_in", AsyncMock(side_effect=lambda u, o: u in (TEAMMATE, COLLEAGUE)))
    monkeypatch.setattr(
        share_audience, "account_for",
        AsyncMock(side_effect=lambda u: SimpleNamespace(team_ids={"t-1"} if u == TEAMMATE else set())),
    )
    return state


async def _resolve(viewer):
    return await share_access.resolve_link("k3Vq9ZtR2mXa", user_id=viewer)


async def _status(viewer) -> int:
    with pytest.raises(HTTPException) as refused:
        await _resolve(viewer)
    return refused.value.status_code


async def test_a_teams_link_opens_for_the_team_alone(world):
    seen = await _resolve(TEAMMATE)
    assert (seen.owner, seen.member, seen.place) == (False, True, PLACE)
    assert await _status(COLLEAGUE) == 404
    assert await _status(OUTSIDER) == 404
    assert await _status(None) == 401


async def test_opened_to_the_organization_a_member_gets_the_page_and_no_place(world):
    world.link = _link(team=None)
    seen = await _resolve(COLLEAGUE)
    assert (seen.owner, seen.member, seen.place) == (False, True, None)


async def test_not_shared_it_takes_whoever_reaches_the_file_to_it(world):
    world.link = _link(shared=False)
    seen = await _resolve(TEAMMATE)
    assert (seen.owner, seen.place) == (True, PLACE)
    assert await _status(COLLEAGUE) == 404
    assert await _status(None) == 404


async def test_in_the_trash_it_is_not_found_even_for_the_team(world):
    world.link = _link(owner=None)
    assert await _status(TEAMMATE) == 404


async def test_with_the_drive_off_no_link_opens(world):
    """Nobody could reach the file to stop one."""
    world.on, world.reaches = False, set()
    assert await _status(TEAMMATE) == 404
    world.link = _link(audience=None, team=None, owner="someone")
    assert await _status(None) == 404


@pytest.mark.parametrize("on", [True, False])
async def test_the_drive_is_on_for_the_files_person_or_the_visitors_organization(monkeypatch, on):
    asked = SimpleNamespace(features={"drive": on, "teams": True}, org=ORG)
    monkeypatch.setattr(drive_links, "account_for", AsyncMock(return_value=asked))
    monkeypatch.setattr(drive_links, "owner_flags", AsyncMock(return_value={"drive": on}))
    assert await drive_links.drive_on(SPACE, TEAMMATE) is on
    drive_links.account_for.assert_awaited_once_with(TEAMMATE)
    assert await drive_links.drive_on("someone", None) is on
    drive_links.owner_flags.assert_awaited_once_with("someone")


async def test_whether_the_drive_is_on_is_never_guessed(monkeypatch):
    monkeypatch.setattr(drive_links, "account_for", AsyncMock(return_value=None))
    monkeypatch.setattr(drive_links, "owner_flags", AsyncMock(return_value=None))
    for owner in (SPACE, "someone"):
        with pytest.raises(AccountUnknown):
            await drive_links.drive_on(owner, TEAMMATE)


async def test_a_reach_that_cannot_be_told_is_not_a_refusal(world):
    world.unknown = True
    # Shared with them anyway: the page, without the way to the Drive.
    assert (await _resolve(TEAMMATE)).place is None
    world.link = _link(shared=False)
    assert await _status(TEAMMATE) == 503


async def test_an_unreadable_account_takes_the_teams_off_an_answer_but_never_grants_one(monkeypatch):
    """A record's answer goes out after its write landed, so it may not fail
    for the teams it offers beside it; choosing one still waits."""
    monkeypatch.setattr(share_audience, "teams_door_open", lambda: True)
    monkeypatch.setattr(share_audience, "org_member", AsyncMock(side_effect=AccountUnknown()))
    assert await share_audience.teams_offered("owner", "caller") == []
    with pytest.raises(AccountUnknown):
        await share_audience.require_team_audience("owner", "caller", "t-1")


@pytest.mark.parametrize(
    ("now", "at"),
    [
        ("Site/pages/index.html", ["Site/pages/index.html", "Site/pages/d.json", "Site/assets/a.css"]),
        ("Old/2026/views/home.html", ["Old/2026/views/home.html", "Old/2026/views/d.json", "Old/2026/assets/a.css"]),
        # Above the Drive's top folder: a path that names no file.
        ("index.html", ["index.html", "d.json", "../assets/a.css"]),
    ],
)
async def test_a_links_files_are_kept_as_its_page_names_them(now, at):
    page = "pages/index.html"
    kept = [path_from(page, p) for p in (page, "pages/d.json", "assets/a.css")]
    assert [path_at(now, p) for p in kept] == at
