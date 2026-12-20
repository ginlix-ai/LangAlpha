"""The signed Mac's file API deliberately has no command or destructive routes."""

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from langgraph.store.memory import InMemoryStore

from src.server import runtime
from src.server.app import finder
from src.server.database import workspace
from src.server.database.drive import writes
from src.server.services import account
from src.server.services.drive import service as drive
from src.server.services.finder import leases
from src.server.services.livefs.tokens import LivefsIdentity
from tests.conftest import create_test_app
from tests.unit.server.services.drive.conftest import entry, personal, team

USER = "owner"
MAC = "c0ffee00-0000-4000-8000-00000000000a"
WORKSPACE = "00000000-0000-4000-8000-00000000aaaa"
NOTES = "user/memory/notes.md"
pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def client(monkeypatch):
    monkeypatch.setattr("src.server.services.features.read_feature_overrides", AsyncMock(return_value={}))
    monkeypatch.setattr(runtime, "store", InMemoryStore(), raising=False)
    monkeypatch.setattr(
        leases,
        "authenticate",
        AsyncMock(return_value=LivefsIdentity(MAC, USER, "/home/workspace")),
    )
    app = create_test_app(finder.router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test/api/v1/livefs/finder/"
    ) as c:
        yield c


async def test_metadata_only_and_no_command_or_delete_routes(client, monkeypatch):
    assert (
        await client.put(
            "write",
            params={"path": NOTES},
            content=b"private",
            headers={"If-None-Match": "*"},
        )
    ).status_code == 200
    user = await client.get("list?path=user")
    assert "profile" in {row["name"] for row in user.json()["entries"]}
    assert (await client.get("list?path=user/agents")).status_code == 404
    listing = await client.get("list?path=user/memory")
    assert listing.json()["entries"][0]["name"] == "notes.md"
    assert "content" not in listing.json()["entries"][0]
    assert (await client.get("read", params={"path": NOTES})).text == "private"
    assert (
        await client.put(
            "write", params={"path": NOTES}, headers={"X-Livefs-Call": "call0000test"}
        )
    ).status_code == 403
    assert (await client.post("delete", params={"path": NOTES})).status_code == 404
    monkeypatch.setattr(
        workspace,
        "get_live_workspace_folders_for_computer",
        AsyncMock(
            return_value=[
                dict(user_id=USER, workspace_id=WORKSPACE, dir_name=None),
                dict(user_id=USER, workspace_id="staged", dir_name="a/b"),
                dict(user_id="other", workspace_id="foreign", dir_name="Other"),
            ]
        ),
    )
    assert (await client.get("workspaces")).json() == {
        "entries": [{"id": WORKSPACE, "name": "Home"}]
    }
    direct = await client.get("list?path=workspaces")
    assert [item["name"] for item in direct.json()["entries"]] == [WORKSPACE]


async def test_opt_out_blocks_an_existing_lease(client, monkeypatch):
    prefs = {"finder_sync": False}
    monkeypatch.setattr(
        "src.server.services.features.read_feature_overrides", AsyncMock(return_value=prefs)
    )
    assert (await client.get("list")).status_code == 403


async def test_preference_outage_is_retryable_and_does_not_authorize_an_existing_lease(client, monkeypatch):
    from psycopg import OperationalError

    read = AsyncMock(side_effect=[OperationalError("unavailable"), {"finder_sync": False}])
    monkeypatch.setattr("src.server.services.features.read_feature_overrides", read)
    response = await client.get("list")
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "2"
    assert (await client.get("list")).status_code == 403


async def test_policy_applies_to_an_existing_lease(client, monkeypatch):
    current = AsyncMock(return_value=SimpleNamespace(features={"finder_sync": False}))
    monkeypatch.setattr(account, "account_for", current)
    assert (await client.get("list")).status_code == 403
    current.return_value = None
    assert (await client.get("list")).status_code == 503


async def test_stable_spaces_and_read_only_knowledge(client, monkeypatch):
    group = team()
    kb = replace(group, purpose="knowledge", folder="kb-team-alpha", space_id=MAC)
    spaces = {"personal": personal(), group.space_id: group, kb.space_id: kb}
    monkeypatch.setattr(
        drive, "open_spaces", AsyncMock(return_value=list(spaces.values()))
    )
    opened = AsyncMock(side_effect=lambda user, ref: spaces[ref])
    monkeypatch.setattr(drive, "open", opened)
    mkdir = AsyncMock(return_value=entry(kind="folder"))
    monkeypatch.setattr(drive, "mkdir", mkdir)
    monkeypatch.setattr(
        drive, "list_dir", AsyncMock(return_value=[entry(path="note.md")])
    )
    monkeypatch.setattr(
        drive, "limits", AsyncMock(return_value=SimpleNamespace(max_request_bytes=1024))
    )
    assert (await client.get("drive/spaces")).json() == {
        "spaces": [
            {
                "ref": ref,
                "name": s.folder,
                "read_only": not s.writable,
                "max_bytes": 1024,
            }
            for ref, s in spaces.items()
        ]
    }
    assert (await client.get(f"drive/children?space={group.space_id}")).json()[
        "writable"
    ]
    opened.assert_awaited_with(USER, group.space_id)
    assert (await client.get("drive/children?space=personal&path=team")).status_code == 428
    assert (await client.get("drive/children?space=personal&parent_id=x")).status_code == 400
    assert (await client.get("drive/children?space=personal&path=team&parent_id=x")).status_code == 200
    drive.list_dir.assert_awaited_with(spaces["personal"], "team", expected_parent_id="x")
    assert (
        await client.post(f"drive/mkdir?space={group.space_id}&path=new")
    ).status_code == 200
    denied = await client.post(f"drive/mkdir?space={kb.space_id}&path=new")
    assert denied.status_code == 403 and denied.json()["detail"]["type"] == "read_only"
    mkdir.assert_awaited_once_with(group, "new", expected_parent_id=None)
    for method, route in [("POST", "mkdir"), ("PUT", "write")]:
        response = await client.request(
            method, f"drive/{route}?space=personal&path=team/new",
            headers={"If-None-Match": "*"},
        )
        assert response.status_code == 428
    mkdir.assert_awaited_once()
    assert (await client.get(f"drive/children?space={group.folder}")).status_code == 403
    assert (
        await client.get("drive/content?space=org&space=personal&sha256=x")
    ).status_code == 403
    assert (
        await client.post("drive/move?space=personal&from=a&to=b")
    ).status_code == 404
    assert (await client.get("drive/manifest?space=personal")).status_code == 404
    assert (
        await client.put(
            "drive/write?space=personal&path=x", headers={"If-Match": '"tag"'}
        )
    ).status_code == 428


async def test_move_lookup_checks_space_and_reports_missing_ids_explicitly(client, monkeypatch):
    group = team()
    opened = AsyncMock(return_value=group)
    paths = AsyncMock(return_value={MAC: "B/nested/x"})
    monkeypatch.setattr(drive, "open", opened)
    monkeypatch.setattr(drive.reads, "live_paths", paths)
    route = f"drive/locations?space={group.space_id}&ids="
    result = await client.get(route + f"{MAC},{WORKSPACE}")
    assert result.json() == {"paths": {MAC: "B/nested/x", WORKSPACE: None}}
    assert result.headers["cache-control"] == "no-store"
    opened.assert_awaited_once_with(USER, group.space_id)
    paths.assert_awaited_once_with(group.space_id, [MAC, WORKSPACE])
    assert (await client.get(route + MAC + "&space=personal")).status_code == 403
    assert (await client.get(route + ",".join([MAC] * 65))).status_code == 400
    opened.side_effect = drive.DriveError("not_found", "Space unavailable")
    assert (await client.get(route + MAC)).status_code == 404
    paths.assert_awaited_once()


async def test_identical_replacement_at_a_reused_path_cannot_receive_a_pending_edit():
    other = entry(entry_id="replacement")
    tx = SimpleNamespace(live=AsyncMock(return_value=other), retain=AsyncMock())
    with pytest.raises(drive.DriveError) as caught:
        await writes.Tx.save(
            tx,
            other.path,
            None,
            None,
            expected_entry_id="original",
            if_match=other.sha256,
        )
    assert caught.value.code == "changed"
    tx.retain.assert_not_awaited()


async def test_workspace_names_recheck_the_generated_suffix(client, monkeypatch):
    from src.server.services.finder import tree

    name = "X (shared)"
    row = f"{name} ({WORKSPACE})"
    monkeypatch.setattr(
        workspace,
        "get_live_workspace_folders_for_computer",
        AsyncMock(return_value=[
            dict(user_id=USER, workspace_id="first", dir_name=name),
            dict(user_id=USER, workspace_id="second", dir_name=row.upper()),
            dict(user_id=USER, workspace_id="third", dir_name=f"{row} 2"),
        ]),
    )
    monkeypatch.setattr(
        tree, "caller_seat", AsyncMock(return_value=SimpleNamespace(org_id="org", team_ids=[]))
    )
    monkeypatch.setattr(
        tree.shared_workspaces, "transcript_folders", AsyncMock(return_value=[(WORKSPACE, "X")])
    )
    names = [item["name"] for item in (await client.get("workspaces")).json()["entries"]]
    assert names[-1] == f"{row} 3"
    assert len({name.casefold() for name in names}) == len(names)
    assert all(len(name.encode()) <= 255 for name in names)
