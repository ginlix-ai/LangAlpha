"""Copies of the files an agent names: which are the Drive's, whose Drive a
workspace's turn reads, the limits across both, and who may open one later."""

from __future__ import annotations

from contextlib import asynccontextmanager
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from harness.core.paths import WorkspaceLayout
from harness.core.sandbox.runtime import SandboxGoneError, SandboxTransientError
from src.server.database.drive.records import DriveError
from src.server.services import file_copies
from src.server.services.drive import service as drive
from src.server.services.file_copies import FileCopy, NotRead, ReadFile, ReadMode

ME, WS = "u1", "w1"
LAYOUT = WorkspaceLayout("/home/workspace", "apple")


@pytest.mark.parametrize(
    ("path", "at"),
    [
        (".agents/drive/personal/notes/a.md", ("personal", "notes/a.md")),
        ("/home/workspace/.agents/drive/org/a.md", ("org", "a.md")),
        ("/home/workspace/apple/.agents/drive/personal/a.md", ("personal", "a.md")),
        ("./x/../.agents/drive/personal/a.md", ("personal", "a.md")),
        (".agents/drive/personal", None),
        (".agents/drivers/personal/a.md", None),
        (".agents/drive/../secrets.md", None),
        ("out/model.xlsx", None),
    ],
)
def test_a_path_names_the_drive_as_the_file_tools_spell_it(path, at):
    assert file_copies._drive_path(path, LAYOUT) == at


def _file(path: str, content: bytes) -> ReadFile:
    return ReadFile(path, path.rsplit("/", 1)[-1], "text/plain", content)


@pytest.fixture
def workspace(monkeypatch):
    row = {"workspace_id": WS, "user_id": ME}
    seen = SimpleNamespace(row=row, drive=AsyncMock(), read=AsyncMock())
    seen.drive.side_effect = lambda _w, path, *_a, **_k: FileCopy(_file(path, b"12345"), False)
    seen.read.side_effect = lambda _w, _u, paths, _m, **_k: [_file(p, b"123") for p in paths]
    monkeypatch.setattr(
        file_copies, "reached_workspace_on_computer", AsyncMock(return_value=(row, None))
    )
    monkeypatch.setattr(file_copies, "owner_layout", lambda _row: LAYOUT)
    monkeypatch.setattr(file_copies, "_drive_copy", seen.drive)
    monkeypatch.setattr(file_copies, "read_workspace", seen.read)
    return seen


@pytest.mark.asyncio
async def test_files_come_back_in_the_order_asked_under_one_total(workspace):
    paths = ["b.csv", ".agents/drive/personal/a.md", "c.csv"]
    got = await file_copies.copies_for(ME, WS, paths, each_max=100, total_max=20)
    assert [c.file.name for c in got] == ["b.csv", "a.md", "c.csv"]
    # What the Drive's files took is no longer there for the workspace's.
    assert workspace.read.await_args.kwargs == {"each_max": 100, "total_max": 15}
    assert workspace.drive.await_args.kwargs == {"each_max": 20}


@pytest.mark.asyncio
async def test_a_shared_workspace_reads_what_it_was_granted_never_the_persons_drive(workspace):
    from src.server.database.shared_workspaces import new_holder_id

    holder = new_holder_id()
    workspace.row["user_id"] = holder
    got = await file_copies.copies_for(
        ME, WS, [".agents/drive/org/a.md", "b.csv"], each_max=100, total_max=100
    )
    assert workspace.drive.await_args.args[0]["user_id"] == holder
    assert got[1].shared


@pytest.mark.asyncio
async def test_a_computer_that_does_not_answer_is_said_of_the_file(workspace):
    workspace.read.side_effect = HTTPException(status_code=503)
    with pytest.raises(NotRead) as e:
        await file_copies.copies_for(ME, WS, ["b.csv"], each_max=100, total_max=100)
    assert (e.value.path, e.value.why) == ("b.csv", "unavailable")


@pytest.mark.asyncio
async def test_a_team_file_opens_while_the_person_reaches_its_space():
    with patch.object(drive, "open", AsyncMock()) as opened:
        assert await file_copies.still_reaches(ME, space_id="s1")
        opened.side_effect = DriveError("not_found", "No such space")
        assert not await file_copies.still_reaches(ME, space_id="s1")
        # An account that cannot be read now has not lost its access.
        opened.side_effect = DriveError("unavailable", "later")
        with pytest.raises(HTTPException) as e:
            await file_copies.still_reaches(ME, space_id="s1")
        assert e.value.status_code == 503


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "refused", "stood", "opens"),
    [
        ({"user_id": "h"}, None, "active", True),
        ({"user_id": "h"}, 404, "gone", False),
        (None, None, "deleted", True),
        # Removed before the deletion, which gives nothing back.
        (None, None, "gone", False),
    ],
)
async def test_a_shared_workspaces_file_outlives_it_for_who_still_reached_it(
    monkeypatch, row, refused, stood, opens
):
    monkeypatch.setattr(file_copies, "standing", AsyncMock(return_value=stood))
    monkeypatch.setattr(file_copies, "get_workspace", AsyncMock(return_value=row))
    monkeypatch.setattr(
        file_copies, "workspace_access",
        AsyncMock(side_effect=HTTPException(status_code=refused) if refused else None),
    )
    assert await file_copies.still_reaches(ME, workspace_id=WS) is opens


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("workspace", "refused", "granted", "opens"),
    [
        (True, None, True, True),
        (True, None, False, False),
        (True, 404, True, False),
        # A team's file never outlives the workspace that reached it.
        (False, None, True, False),
    ],
)
async def test_a_team_file_a_workspace_reached_opens_by_its_grant(
    monkeypatch, workspace, refused, granted, opens
):
    row = {"workspace_id": WS, "user_id": "holder"} if workspace else None

    async def reach(who, _space):
        if who != "holder" or not granted:
            raise DriveError("not_found", "No such space")

    monkeypatch.setattr(drive, "open", reach)
    monkeypatch.setattr(file_copies, "get_workspace", AsyncMock(return_value=row))
    monkeypatch.setattr(
        file_copies, "workspace_access",
        AsyncMock(side_effect=HTTPException(status_code=refused) if refused else None),
    )
    assert await file_copies.still_reaches(ME, space_id="s1", workspace_id=WS) is opens


@pytest.mark.asyncio
@pytest.mark.parametrize("writable", [True, False])
async def test_a_copy_says_which_grant_reached_it_and_if_its_version_holds(monkeypatch, writable):
    from src.server.database.shared_workspaces import new_holder_id
    from src.server.services.drive import content_bytes

    space = SimpleNamespace(space_id="s1", folder="team-a", kind="team", writable=writable)
    entry = SimpleNamespace(path="a.md", name="a.md", entry_id="e1", head_seq=3, is_memo=True)
    monkeypatch.setattr(drive, "open", AsyncMock(return_value=space))
    monkeypatch.setattr(
        drive, "kept_content", AsyncMock(return_value=(entry, SimpleNamespace(size=3)))
    )
    monkeypatch.setattr(content_bytes, "read_range", AsyncMock(return_value=b"abc"))
    for owner, through in ((ME, None), (new_holder_id(), WS)):
        row = {"workspace_id": WS, "user_id": owner}
        copy = await file_copies._drive_copy(row, "p", "team-a", "a.md", each_max=10)
        assert copy.shared
        assert (copy.drive.memo, copy.drive.workspace_id) == (writable, through)


@pytest.mark.asyncio
async def test_deleted_is_said_only_of_a_space_the_person_can_see(monkeypatch):
    space = object()
    monkeypatch.setattr(drive, "open", AsyncMock(return_value=space))
    stat = AsyncMock(return_value=SimpleNamespace(path="b/a.md", head_seq=5))
    monkeypatch.setattr(drive, "stat", stat)
    now = await file_copies.drive_now(ME, "s1", "e1")
    assert (now.path, now.seq) == ("b/a.md", 5)

    stat.side_effect = DriveError("not_found", "gone")
    gone = await file_copies.drive_now(ME, "s1", "e1")
    assert (gone.path, gone.seq) == (None, None)

    monkeypatch.setattr(drive, "open", AsyncMock(side_effect=DriveError("not_found", "no space")))
    assert await file_copies.drive_now(ME, "s1", "e1") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [
    SandboxGoneError("gone"), SandboxTransientError("later"), HTTPException(503, "not ready"),
])
async def test_a_workspace_that_cannot_be_reached_is_a_file_not_read(workspace, monkeypatch, failure):
    """Never the end of the turn that asked: it has other calls to answer."""
    monkeypatch.setattr(file_copies, "reached_workspace_on_computer", AsyncMock(side_effect=failure))
    with pytest.raises(NotRead) as e:
        await file_copies.copies_for(ME, WS, ["a.csv"], each_max=10, total_max=20)
    assert (e.value.path, e.value.why) == ("a.csv", "unavailable")


@pytest.mark.asyncio
async def test_files_that_grew_after_they_were_listed_are_held_to_the_total(monkeypatch):
    """Each still fits alone, so only the sum says it."""
    gate = SimpleNamespace(hidden=AsyncMock(return_value=set()))
    reader = SimpleNamespace(
        work_dir="/w", previous_dirs=(),
        files=SimpleNamespace(
            stat=AsyncMock(side_effect=lambda paths: {p: (p, 4) for p in paths}),
            read=AsyncMock(return_value=b"12345678"),
        ),
    )

    @asynccontextmanager
    async def opened(*_):
        yield reader

    monkeypatch.setattr(file_copies, "snapshot_reader", opened)
    monkeypatch.setattr(file_copies.ThreadFolderGate, "of", lambda *_: gate)
    monkeypatch.setattr(file_copies, "_redacted", AsyncMock(side_effect=lambda content, *_: content))
    read = partial(file_copies.read_workspace, {"user_id": ME}, ME, ["a.csv", "b.csv"], ReadMode.OWNER, each_max=10)
    assert len(await read(total_max=16)) == 2
    with pytest.raises(NotRead) as caught:
        await read(total_max=15)
    assert (caught.value.path, caught.value.why) == ("b.csv", "too_large")
