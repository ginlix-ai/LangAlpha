"""The mount's move between two spaces: both reached as the caller, one
``move_between``, and an answer a computer's mount shows the move from at
once. A space the caller does not reach is refused."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.server.app import drive_mount
from src.server.database.drive import copies
from src.server.services.drive import service as drive
from src.server.services.drive.service import DriveError
from src.server.services.livefs.tokens import LivefsIdentity
from tests.unit.server.services.drive.conftest import entry, personal, team

MINE, THEIRS = personal(), team()


@pytest.fixture
def mount(monkeypatch):
    app = FastAPI()
    app.include_router(drive_mount.router)
    identity = LivefsIdentity(computer_id="c", user_id="u", root_dir="/root")
    app.dependency_overrides[drive_mount._caller] = lambda: identity

    async def reach(user_id, ref):
        assert user_id == "u", "reached as the caller"
        found = {"personal": MINE, "team-alpha": THEIRS}.get(ref)
        if found is None:
            raise DriveError("not_found", "No such space")
        return found

    opened = AsyncMock(side_effect=reach)
    monkeypatch.setattr(drive, "open", opened)
    monkeypatch.setattr(drive, "folder_shown", AsyncMock(return_value=None))
    monkeypatch.setattr(drive, "cursor", AsyncMock(side_effect=lambda sp: 5 if sp is MINE else 9))
    monkeypatch.setattr(drive_mount.outcomes, "call_context", AsyncMock(return_value=None))
    record = AsyncMock()
    monkeypatch.setattr(drive_mount.outcomes, "record", record)
    return TestClient(app), opened, record


def _moved(kind: str = "file") -> copies.Moved:
    """What the service answers: the top it made, with one file under a
    folder, and what ended in the source at its change 6."""
    if kind == "file":
        top = entry(entry_id="n1", space_id=THEIRS.space_id, path="docs/a.md", changed_seq=9)
        return copies.Moved([top], [], "trash-1", ["a"], 6)
    top = entry(entry_id="n1", space_id=THEIRS.space_id, path="docs/proj", kind="folder",
                changed_seq=9, sha256=None, size=None, is_text=None)
    under = entry(entry_id="n2", space_id=THEIRS.space_id, path="docs/proj/a.md", changed_seq=9)
    return copies.Moved([top, under], [], "trash-1", ["a2", "a"], 6)


def test_a_move_to_another_space_reaches_both_and_answers_both_sides(mount, monkeypatch):
    client, opened, record = mount
    moved = AsyncMock(return_value=_moved())
    monkeypatch.setattr(drive, "move_between", moved)
    answer = client.post(
        "/api/v1/livefs/drive/move-between?space=personal&from=a.md&to=docs/a.md&to_space=team-alpha"
    )
    assert answer.status_code == 200
    assert {c.args for c in opened.await_args_list} == {("u", "personal"), ("u", "team-alpha")}
    (call,) = moved.await_args_list
    assert call.args == (MINE, "a.md", THEIRS, "docs/a.md")
    body = answer.json()
    assert (body["entry"]["id"], body["entry"]["path"], body["entry"]["seq"]) == ("n1", "docs/a.md", 9)
    # What ended in the source, at the change it ended at there.
    assert {k: v for k, v in body.items() if k != "entry"} == {
        "entries": [], "removed": ["a"], "cursor": 6,
    }
    # Answered from the move itself, with nothing read after it.
    drive.cursor.assert_not_awaited()
    (filed,) = record.await_args_list
    outcome = filed.args[2]
    assert outcome["ok"] is True and "report" not in outcome
    assert outcome["path"].endswith("team-alpha/docs/a.md") and outcome["from"].endswith("personal/a.md")


def test_a_folder_moved_answers_everything_under_it(mount, monkeypatch):
    client, _, _ = mount
    monkeypatch.setattr(drive, "move_between", AsyncMock(return_value=_moved("folder")))
    body = client.post(
        "/api/v1/livefs/drive/move-between?space=personal&from=proj&to=docs/proj&to_space=team-alpha"
    ).json()
    assert body["entry"]["path"] == "docs/proj"
    assert [(w["id"], w["path"]) for w in body["entries"]] == [("n2", "docs/proj/a.md")]
    assert body["removed"] == ["a2", "a"], "a folder after what it held"


@pytest.mark.parametrize(
    "query",
    [
        "space=personal&from=a.md&to=a.md&to_space=team-gone",
        "space=team-gone&from=a.md&to=a.md&to_space=personal",
    ],
    ids=["destination", "source"],
)
def test_a_space_the_caller_does_not_reach_is_not_found(mount, monkeypatch, query):
    client, _, record = mount
    moved = AsyncMock()
    monkeypatch.setattr(drive, "move_between", moved)
    answer = client.post(f"/api/v1/livefs/drive/move-between?{query}")
    assert answer.status_code == 404 and answer.json()["code"] == "not_found"
    moved.assert_not_awaited()
    assert record.await_args.args[2]["code"] == "not_found"
