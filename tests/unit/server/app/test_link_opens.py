"""What the app is told of a pasted link before it opens: what it is, who it
opens to, and where the caller has the file or conversation themselves. The
read hands out no grant and starts no app."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from src.server.app import link_opens, public
from src.server.app.share_access import DriveAt, LinkAccess, WorkspaceAt
from src.server.services.account import AccountUnknown
from src.server.services.account_contract import Account, Org, Team

pytestmark = pytest.mark.asyncio

CODE, CALLER = "k3Vq9ZtR2mXa", "caller"
ACCOUNT = Account(org=Org("org-a", "Acme"), teams=(Team("t-1", "Semis", "member"),))


def _link(kind="file", *, shared=True, audience="organization", team=None, workspace="ws-1", owner=None):
    return SimpleNamespace(
        kind=kind, shared=shared, workspace_id=workspace, owner_id=owner, path="results/q3.md",
        display_title="q3.md",
        artifact=None if kind == "app" else SimpleNamespace(
            audience=audience, audience_team_id=team, space_id="s1", artifact_id="art-1", shared_seq=2,
        ),
    )


@pytest.fixture
def world(monkeypatch):
    state = SimpleNamespace(access=None, workspace={"user_id": "mei", "name": "Earnings"}, inside=False)
    monkeypatch.setattr(link_opens, "resolve_link", AsyncMock(side_effect=lambda *_, **__: state.access))
    monkeypatch.setattr(link_opens, "get_workspace", AsyncMock(side_effect=lambda _: state.workspace))
    monkeypatch.setattr(link_opens, "names_of", AsyncMock(side_effect=lambda ids: {i: i.title() for i in ids}))
    monkeypatch.setattr(link_opens, "account_for", AsyncMock(return_value=ACCOUNT))
    monkeypatch.setattr(
        link_opens, "get_version", AsyncMock(return_value=SimpleNamespace(entry_path="results/q3.md"))
    )

    async def verdict(check):
        check.close()
        return "member" if state.inside else "not"

    monkeypatch.setattr(link_opens, "verdict", verdict)
    return state


async def _ask() -> dict:
    return (await link_opens.link_opens(CODE, CALLER)).model_dump()


async def test_a_colleagues_private_file_is_named_with_who_shared_it(world):
    world.access = LinkAccess(_link(), owner=False, member=True)
    assert await _ask() == {
        "kind": "file", "name": "q3.md", "audience": "organization", "audience_name": "Acme",
        "shared_by": "Mei", "place": None,
    }
    world.access = LinkAccess(_link(team="t-1"), owner=False, member=True)
    seen = await _ask()
    assert (seen["audience"], seen["audience_name"]) == ("team", "Semis")


async def test_a_file_renamed_since_has_the_name_its_visitors_see(world):
    link = _link("drive_link", workspace=None, owner="drive-space-s1", team="t-1")
    link_opens.get_version.return_value = SimpleNamespace(entry_path="Q3/Q3 review.md")
    world.access = LinkAccess(link, owner=False, member=True)
    assert (await _ask())["name"] == "Q3 review.md"
    world.access = LinkAccess(link, owner=False, member=True, place=DriveAt("team-semis", "a.md", "Semis"))
    assert (await _ask())["name"] == link.display_title


async def test_a_public_link_names_nobody(world):
    world.access = LinkAccess(_link(audience=None), owner=False)
    seen = await _ask()
    assert (seen["audience"], seen["audience_name"], seen["shared_by"]) == ("public", None, None)


@pytest.mark.parametrize("shared", [True, False])
async def test_a_drive_file_the_caller_has_opens_in_its_drive(world, shared):
    link = _link("drive_link", shared=shared, workspace=None, owner="drive-space-s1", team="t-1")
    world.access = LinkAccess(link, owner=not shared, member=shared, place=DriveAt("team-semis", "a.md", "Semis"))
    seen = await _ask()
    assert seen["place"] == {"kind": "drive", "space": "team-semis", "path": "a.md", "name": "Semis"}
    assert seen["audience"] == ("team" if shared else None)


@pytest.mark.parametrize(
    "access",
    [
        {"owner": True},
        {"owner": False, "member": True, "place": WorkspaceAt("ws-1", "results/q3.md", "Earnings")},
    ],
)
async def test_a_workspace_file_the_caller_has_opens_in_its_workspace(world, access):
    world.workspace["user_id"] = "shared-h1"
    world.access = LinkAccess(_link(), **access)
    seen = await _ask()
    assert seen["place"] == {
        "kind": "workspace", "workspace_id": "ws-1", "path": "results/q3.md", "name": "Earnings",
    }
    # Several people's: no one of them is named.
    assert seen["shared_by"] is None


async def test_an_app_is_only_described(world):
    world.access = LinkAccess(_link("app", shared=False), owner=True)
    assert (await _ask())["place"] is None


async def test_an_unreadable_account_leaves_out_a_name_and_nothing_else(world, monkeypatch):
    monkeypatch.setattr(link_opens, "account_for", AsyncMock(side_effect=AccountUnknown()))
    world.access = LinkAccess(_link(), owner=False, member=True)
    seen = await _ask()
    assert (seen["name"], seen["audience_name"]) == ("q3.md", None)


@pytest.mark.parametrize(
    ("owner", "inside", "opens"), [(CALLER, False, True), ("shared-h1", True, True), ("mei", False, False)]
)
async def test_a_conversation_opens_as_itself_for_whoever_is_in_it(world, monkeypatch, owner, inside, opens):
    world.inside = inside
    thread = {"conversation_thread_id": "th-1", "owner_id": owner, "title": "Q3", "share_permissions": {}}
    monkeypatch.setattr(public, "get_thread_by_share_token", AsyncMock(return_value=thread))
    monkeypatch.setattr(public, "serves_public_links", AsyncMock(return_value=True))
    seen = await _ask()
    assert (seen["kind"], seen["name"], seen["audience"]) == ("thread", "Q3", "public")
    assert seen["place"] == ({"kind": "thread", "thread_id": "th-1"} if opens else None)


async def test_a_link_that_does_not_open_for_the_caller_is_not_found(world, monkeypatch):
    monkeypatch.setattr(public, "get_thread_by_share_token", AsyncMock(return_value=None))
    with pytest.raises(HTTPException) as refused:
        await _ask()
    assert refused.value.status_code == 404
