"""Saving a copy of a shared file: what its visitors see, for whoever its link
opens to, into a Drive or a running workspace of the caller's."""

from __future__ import annotations

import subprocess
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from src.server.app import link_copies
from src.server.app.share_access import LinkAccess, WorkspaceAt
from harness.core.sandbox.runtime import SandboxTransientError
from src.server.database.artifacts import StoredVersionFile, Version
from src.server.database.blob_keys import BlobError
from src.server.services import workspace_files
from src.server.services.artifacts import saved_copy
from src.server.services.drive.service import DriveError
from tests.conftest import create_test_app

pytestmark = pytest.mark.asyncio

USER = "test-user-123"  # who create_test_app authenticates as
URL = "/api/v1/share-links/k3Vq9ZtR2mXa/copy"
TO_DRIVE = {"to": {"kind": "drive", "folder": "Saved"}}
TO_WORKSPACE = {"to": {"kind": "workspace", "workspace_id": "ws-mine"}}
PAGE = {"Q3/note.md": b"![c](img/c.png)", "Q3/img/c.png": b"png"}


def _version(entry: str) -> Version:
    return Version(
        seq=2, entry_path=entry, origin="owner", title=None, label=None, byte_len=1,
        published_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )


@pytest.fixture
def world(monkeypatch):
    """A published Drive file, by the version its visitors see."""
    link = SimpleNamespace(
        kind="drive_link", workspace_id=None, code="k3Vq9ZtR2mXa",
        artifact=SimpleNamespace(artifact_id="art-1"),
    )
    state = SimpleNamespace(access=LinkAccess(link, owner=False), files=dict(PAGE), entry="Q3/note.md", reads=0, writable=True)

    async def files_of(artifact):
        state.reads += 1
        return {
            p: StoredVersionFile("owner", "0" * 64, len(b or b""), "text/plain", b)
            for p, b in state.files.items()
        }

    monkeypatch.setattr(link_copies, "resolve_link", AsyncMock(side_effect=lambda *_, **__: state.access))
    monkeypatch.setattr(
        link_copies, "latest_shared_version",
        AsyncMock(side_effect=lambda artifact: (artifact, _version(state.entry))),
    )
    monkeypatch.setattr(link_copies, "shared_version_files", files_of)
    monkeypatch.setattr(
        link_copies.drive, "open",
        AsyncMock(side_effect=lambda *_: SimpleNamespace(
            folder="team-semis", name="Semis", purpose="files", writable=state.writable,
        )),
    )
    state.added = AsyncMock(return_value="Saved/note (2)")
    monkeypatch.setattr(link_copies.from_link, "add_files", state.added)
    return state


@pytest_asyncio.fixture
async def client():
    app = create_test_app(link_copies.router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


async def test_a_link_that_opens_no_file_copies_nothing(world, client, monkeypatch):
    # A conversation's token.
    world.access = None
    assert (await client.post(URL, json=TO_DRIVE)).status_code == 404
    # Stopped or updated between the two reads.
    world.access = LinkAccess(SimpleNamespace(kind="drive_link", artifact="artifact"), owner=False)
    world.files = {}
    assert (await client.post(URL, json=TO_DRIVE)).status_code == 404
    refused = HTTPException(status_code=404, detail="Shared thread not found")
    monkeypatch.setattr(link_copies, "resolve_link", AsyncMock(side_effect=refused))
    assert (await client.post(URL, json=TO_DRIVE)).status_code == 404
    link_copies.resolve_link.assert_awaited_once_with("k3Vq9ZtR2mXa", user_id=USER)
    world.added.assert_not_awaited()


async def test_what_is_published_to_others_is_not_copied_by_who_only_reaches_the_file(world, client):
    # In the workspace or the Drive, and outside the link's team: the file itself is theirs to open.
    link = world.access.link
    world.access = LinkAccess(link, owner=True, place=WorkspaceAt("ws-1", "Q3/note.md", "Research"))
    assert (await client.post(URL, json=TO_DRIVE)).status_code == 404
    world.access = LinkAccess(link, owner=False, place=WorkspaceAt("ws-1", "Q3/note.md", "Research"))
    assert (await client.post(URL, json=TO_DRIVE)).status_code == 200


async def test_a_page_goes_into_a_folder_of_the_callers_drive(world, client):
    resp = await client.post(URL, json=TO_DRIVE)
    assert resp.json() == {
        "kind": "drive", "space": "team-semis", "path": "Saved/note (2)/note.md", "name": "Semis",
    }
    link_copies.drive.open.assert_awaited_once_with(USER, "personal")
    (_, dst, files), options = world.added.await_args
    assert (dst, options["folder"], options["actor"].user_id) == ("Saved/note", True, USER)
    assert {f.path: f.data for f in files} == {"note.md": PAGE["Q3/note.md"], "img/c.png": b"png"}


async def test_one_file_goes_in_as_itself(world, client):
    world.files, world.added.return_value = {"Q3/note.md": b"# hi"}, "Saved/note.md"
    assert (await client.post(URL, json=TO_DRIVE)).json()["path"] == "Saved/note.md"
    (_, dst, _), options = world.added.await_args
    assert (dst, options["folder"]) == ("Saved/note.md", False)


async def test_a_workspaces_document_is_read_by_where_it_was_on_its_computer(world, client, monkeypatch):
    world.access = LinkAccess(SimpleNamespace(kind="file", workspace_id="ws-1", code="c", artifact="a"), owner=False)
    world.files["Q3/note.md"] = b"![c](/home/u/Research/Q3/img/c.png)"
    row = {"workspace_id": "ws-1", "computer_root_dir": "/home/u", "dir_name": "Research"}
    monkeypatch.setattr(link_copies, "get_workspace", AsyncMock(return_value=row))
    assert (await client.post(URL, json=TO_DRIVE)).status_code == 200
    (_, _, files), _ = world.added.await_args
    assert next(f.data for f in files if f.path == "note.md") == b"![c](img/c.png)"
    # On no computer: what it names from the workspace's top still holds.
    world.files["Q3/note.md"] = b"![c](Q3/img/c.png)"
    link_copies.get_workspace.return_value = {"workspace_id": "ws-1", "computer_root_dir": "/home/u"}
    assert (await client.post(URL, json=TO_DRIVE)).status_code == 200
    (_, _, files), _ = world.added.await_args
    assert next(f.data for f in files if f.path == "note.md") == b"![c](img/c.png)"


async def test_a_drive_not_the_callers_and_a_store_that_is_down_say_so(world, client, monkeypatch, caplog):
    opened = link_copies.drive.open.side_effect
    link_copies.drive.open.side_effect = DriveError("not_found", "No such space")
    assert (await client.post(URL, json=TO_DRIVE)).status_code == 404
    link_copies.drive.open.side_effect = opened
    world.files["Q3/img/c.png"] = None
    monkeypatch.setattr(saved_copy, "fetch_blob", AsyncMock(side_effect=BlobError("blobs/owner/0")))
    resp = await client.post(URL, json=TO_DRIVE)
    assert (resp.status_code, resp.json()["detail"]) == (503, "File unavailable")
    # The code opens the file, so a log says which by the artifact's own id.
    assert "art-1" in caplog.text and "k3Vq9ZtR2mXa" not in caplog.text


# --- into a workspace ---------------------------------------------------------


class Sandbox:
    """A computer whose commands run in a shell here."""

    def __init__(self) -> None:
        self.clearing_fails = False
        self.failing: str | None = None
        self.waited = False
        self.init_error: Exception | None = None

    async def _exec_call(self, command: str, timeout: int, *, retry_policy):
        if self.clearing_fails and command.startswith("rm "):
            raise SandboxTransientError("connection lost")
        done = subprocess.run(["sh", "-c", command], capture_output=True, text=True, timeout=timeout)
        return SimpleNamespace(stdout=done.stdout, exit_code=done.returncode)

    async def wait_ready(self) -> None:
        self.waited = True
        if self.init_error:
            raise self.init_error

    async def acreate_directories(self, paths) -> None:
        for path in paths:
            Path(path).mkdir(parents=True, exist_ok=True)

    async def aupload_file_bytes(self, path: str, data: bytes) -> bool:
        if self.failing and path.endswith(self.failing):
            return False
        Path(path).write_bytes(data)
        return True


@pytest.fixture
def computer(world, monkeypatch, tmp_path):
    """The caller's running workspace, in a folder with a space in its name."""
    folder = tmp_path / "My research"
    folder.mkdir()
    row = {
        "workspace_id": "ws-mine", "user_id": USER, "name": "Earnings", "status": "running",
        "computer_root_dir": str(tmp_path), "dir_name": folder.name,
    }
    state = SimpleNamespace(row=row, folder=folder, sandbox=Sandbox(), acquired=0)

    @asynccontextmanager
    async def acquire(workspace_id, user_id, cause):
        state.acquired += 1
        yield state.sandbox, state.row

    monkeypatch.setattr(workspace_files, "db_get_workspace", AsyncMock(side_effect=lambda _: state.row))
    monkeypatch.setattr(link_copies, "acquire_sandbox_to_change", acquire)
    monkeypatch.setattr(link_copies, "acquire_sandbox", AsyncMock(side_effect=lambda *_: (state.sandbox, state.row)))
    monkeypatch.setattr(link_copies, "is_storage_enabled", lambda: False)
    state.followed = []
    monkeypatch.setattr(link_copies, "keep_updated_after_change", lambda **kw: state.followed.append(kw))
    return state


def _files(folder: Path) -> dict[str, bytes]:
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


async def test_a_page_goes_into_a_new_folder_of_the_workspace_each_time(world, computer, client):
    paths = [(await client.post(URL, json=TO_WORKSPACE)).json() for _ in range(2)]
    assert paths[0] == {
        "kind": "workspace", "workspace_id": "ws-mine", "path": "note/note.md", "name": "Earnings",
    }
    assert paths[1]["path"] == "note (2)/note.md"
    # A workspace reads a document's files from its own top folder.
    assert _files(computer.folder) == {
        "note/note.md": b"![c](note/img/c.png)", "note/img/c.png": b"png",
        "note (2)/note.md": b"![c](note%20%282%29/img/c.png)", "note (2)/img/c.png": b"png",
    }
    assert computer.followed == [{"workspace_id": "ws-mine", "user_id": USER}] * 2


async def test_one_file_never_takes_the_place_of_another(world, computer, client):
    world.files = {"Q3/note.md": b"theirs"}
    (computer.folder / "note.md").write_bytes(b"mine")
    # A link to nothing is a name taken too.
    (computer.folder / "note (2).md").symlink_to(computer.folder / "gone")
    assert (await client.post(URL, json=TO_WORKSPACE)).json()["path"] == "note (3).md"
    assert (computer.folder / "note.md").read_bytes() == b"mine"
    assert (computer.folder / "note (3).md").read_bytes() == b"theirs"


@pytest.mark.parametrize("status", ["stopped", "stopping"])
async def test_a_computer_that_is_not_running_is_not_woken(world, computer, client, status):
    computer.row["status"] = status
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 409
    assert computer.acquired == 0


async def test_a_computer_on_its_way_up_is_waited_for(world, computer, client):
    computer.row["status"] = "starting"
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 200
    assert computer.sandbox.waited and _files(computer.folder)
    computer.sandbox.init_error = SandboxTransientError("Sandbox is still starting")
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 503


async def test_someone_elses_workspace_takes_nothing(world, computer, client):
    computer.row["user_id"] = "someone"
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 403
    assert computer.acquired == 0 and _files(computer.folder) == {}


async def test_a_place_that_takes_no_copy_is_refused_before_a_byte_is_read_or_held(
    world, computer, client, monkeypatch
):
    held = []

    @asynccontextmanager
    async def holding(size):
        held.append(size)
        yield

    async def wait_ready():
        assert held == []

    monkeypatch.setattr(link_copies.drive, "holding", holding)
    computer.row["status"] = "stopped"
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 409
    computer.row["status"], computer.sandbox.init_error = "starting", SandboxTransientError("starting")
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 503
    world.writable = False
    refused = await client.post(URL, json=TO_DRIVE)
    assert (refused.status_code, refused.json()["detail"]["type"]) == (403, "read_only")
    link_copies.drive.open.side_effect = DriveError("not_found", "No such space")
    assert (await client.post(URL, json=TO_DRIVE)).status_code == 404
    assert (world.reads, held) == (0, [])
    # One on its way up is waited for with nothing held yet.
    computer.sandbox.init_error = None
    monkeypatch.setattr(computer.sandbox, "wait_ready", wait_ready)
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 200
    assert (world.reads, held) == (1, [1])


async def test_a_copy_that_fails_part_way_is_cleared_away(world, computer, client):
    (computer.folder / "note").mkdir()
    (computer.folder / "note" / "kept.md").write_bytes(b"mine")
    computer.sandbox.failing = "c.png"
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 500
    assert [p.name for p in computer.folder.iterdir()] == ["note"]
    assert _files(computer.folder) == {"note/kept.md": b"mine"}
    assert computer.followed == []


async def test_a_copy_that_cannot_be_cleared_away_still_says_why_it_failed(world, computer, client):
    computer.sandbox.failing, computer.sandbox.clearing_fails = "c.png", True
    resp = await client.post(URL, json=TO_WORKSPACE)
    assert (resp.status_code, resp.json()["detail"]) == (500, "The copy could not be saved")


async def test_a_link_that_stops_opening_while_a_computer_starts_copies_nothing(
    world, computer, client, monkeypatch
):
    async def wait_ready():
        world.access = None

    computer.row["status"] = "starting"
    monkeypatch.setattr(computer.sandbox, "wait_ready", wait_ready)
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 404
    assert (world.reads, _files(computer.folder)) == (0, {})


async def test_a_file_the_next_backup_would_drop_is_refused_first(world, computer, client, monkeypatch):
    monkeypatch.setattr(link_copies, "scan_cap_bytes", lambda sandbox, *, blobs_on: 4)
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 413
    assert list(computer.folder.iterdir()) == []
    # As it is written: a document's references may be longer in the copy.
    monkeypatch.setattr(link_copies, "scan_cap_bytes", lambda sandbox, *, blobs_on: len(PAGE["Q3/note.md"]))
    assert (await client.post(URL, json=TO_WORKSPACE)).status_code == 413
    assert list(computer.folder.iterdir()) == []
