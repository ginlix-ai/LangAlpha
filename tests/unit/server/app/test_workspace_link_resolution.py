"""A link to a shared workspace's file, for the people in the workspace: the
published page with the way to the live file while the link opens to them, the
file itself while it does not. Everyone else is answered as for any file."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException

from src.server.app import public, share_access
from src.server.database.artifacts import Artifact, Version
from src.server.database.share_links import ShareLink
from src.server.services import member_grants, share_audience
from src.server.services.account import AccountUnknown
from src.server.services.shared_workspaces import access

pytestmark = pytest.mark.asyncio

_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)
CODE, WS_ID, HOLDER = "k3Vq9ZtR2mXa", "ws-fake-0001", "shared-h1"
INSIDE, COLLEAGUE, OUTSIDER = "inside", "colleague", "outsider"
PLACE = {"id": WS_ID, "path": "results/q3.md"}


def _link(*, shared=True, kind="file") -> ShareLink:
    shared_at = _AT if shared else None
    artifact = Artifact(
        artifact_id="11111111-2222-4333-8444-555555555555", code=CODE, workspace_id=WS_ID,
        path=PLACE["path"], revision=1, keep_updated=False, latest_seq=1, shared_seq=1,
        shared_at=shared_at, created_at=_AT, created_thread_id=None, bound_thread_id=None,
        legacy_refused=None, files=("results/q3.md",), audience="organization", kind="file",
    )
    return ShareLink(
        code=CODE, workspace_id=WS_ID, path=artifact.path, port=None if kind == "file" else 8080,
        title=None, shared_at=shared_at, files=artifact.files, kind=kind,
        artifact=artifact if kind == "file" else None, created_at=_AT,
    )


@pytest.fixture
def world(monkeypatch):
    """``admits`` are who the link opens to; ``INSIDE`` alone is in the workspace."""
    state = SimpleNamespace(link=_link(), admits={INSIDE, COLLEAGUE}, unknown=False, owner=HOLDER)

    async def shared_access(workspace_id, holder_id, caller, **_):
        if state.unknown:
            raise AccountUnknown()
        if caller != INSIDE:
            raise access.NoAccess(status_code=404, detail="Workspace not found")
        return access.Access(holder_id, MagicMock())

    monkeypatch.setattr(access, "shared_access", shared_access)
    monkeypatch.setattr(share_access, "get_link", AsyncMock(side_effect=lambda code: state.link))
    monkeypatch.setattr(
        share_access, "db_get_workspace",
        AsyncMock(side_effect=lambda _: {"workspace_id": WS_ID, "user_id": state.owner}),
    )
    monkeypatch.setattr(
        share_access, "admits_member", AsyncMock(side_effect=lambda viewer, *_: viewer in state.admits)
    )
    monkeypatch.setattr(share_audience, "teams_door_open", lambda: True)
    monkeypatch.setattr(member_grants._FILE, "_key", b"f" * 32)
    version = Version(
        seq=1, entry_path="q3.md", origin="owner", title=None, label=None, byte_len=1, published_at=_AT
    )
    monkeypatch.setattr(public, "artifacts_db", SimpleNamespace(get_version=AsyncMock(return_value=version)))
    monkeypatch.setattr(public, "artifact_base", lambda: None)
    return state


async def _answer(viewer) -> dict:
    found = await share_access.resolve_link(CODE, user_id=viewer)
    return await public._file_metadata(found, viewer)


async def _status(viewer) -> int:
    with pytest.raises(HTTPException) as refused:
        await share_access.resolve_link(CODE, user_id=viewer)
    return refused.value.status_code


async def test_shared_it_is_the_page_and_only_the_people_inside_get_the_way_to_the_file(world):
    inside, colleague = await _answer(INSIDE), await _answer(COLLEAGUE)
    assert (inside["access"], inside["workspace"]) == ("public", PLACE)
    assert colleague["access"] == "public" and "workspace" not in colleague
    assert await _status(OUTSIDER) == 404
    assert await _status(None) == 401


async def test_not_shared_it_takes_the_people_inside_to_the_file(world):
    world.link = _link(shared=False)
    assert await _answer(INSIDE) == {"kind": "workspace", "name": "q3.md", "workspace": PLACE}
    assert await _status(COLLEAGUE) == 404
    assert await _status(None) == 404


async def test_open_to_a_team_they_are_not_in_it_still_takes_them_to_the_file(world):
    world.admits = {COLLEAGUE}
    assert (await _answer(INSIDE))["kind"] == "workspace"


async def test_an_unreadable_account_is_not_a_refusal(world):
    world.unknown = True
    assert "workspace" not in await _answer(INSIDE)
    world.link = _link(shared=False)
    assert await _status(INSIDE) == 503


async def test_an_app_link_stays_its_owners_alone(world):
    world.link = _link(shared=False, kind="app")
    assert await _status(INSIDE) == 404


async def test_a_persons_own_workspace_says_nothing_of_itself(world):
    world.owner = "someone"
    assert "workspace" not in await _answer(COLLEAGUE)
    world.link = _link(shared=False)
    assert await _status(COLLEAGUE) == 404
