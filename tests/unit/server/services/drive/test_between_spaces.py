"""A copy, and a move between two spaces, above the database: the passes the
service runs a copy's transaction in around the store's copies, and what the
routes send it. The copy itself is held against PostgreSQL in
``tests/integration/test_drive_copies_db.py``."""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, call, patch

import pytest

from src.server.database.drive import copies, writes
from src.server.database.drive.records import Actor, DriveError
from src.server.dependencies.principal import Principal
from src.server.services.drive import service as drive
from tests.unit.server.services.drive.conftest import entry, personal, team

pytestmark = pytest.mark.asyncio

SERVICE = "src.server.services.drive.service"
USER = "user-1"
MINE = personal(USER)
ALPHA = team()
BETA = team("t2", "Beta", space_id="33333333-3333-4333-8333-333333333333")
ELSEWHERE = team("t3", "Gamma", space_id="44444444-4444-4444-8444-444444444444", org_id="o2")
ME = Actor(kind="person", user_id=USER, via="app")
DECK = copies.Blob(USER, "d" * 64, 9)
CHART = copies.Blob(USER, "c" * 64, 5)


class _Tx:
    def __init__(self) -> None:
        self.trial = False
        self.changed = True
        self.heads: list = []


class _Runs:
    """Stands in for the lock and the copy inside it: each pass is recorded
    with what it was given and whether it committed, and answers the next of
    ``answers`` (the blobs the destination lacks, or an error)."""

    def __init__(self, monkeypatch, *answers, store: bool = True) -> None:
        self.answers = list(answers)
        self.passes: list[dict] = []
        self.held = AsyncMock()
        self.announced = AsyncMock()
        monkeypatch.setattr(drive, "is_storage_enabled", lambda: store)
        monkeypatch.setattr(drive, "limits", AsyncMock(return_value=None))
        monkeypatch.setattr(drive.writes, "locked_all", self._locked)
        monkeypatch.setattr(drive.copies, "copy", self._lands("copy"))
        monkeypatch.setattr(drive.copies, "move", self._lands("move"))
        monkeypatch.setattr(drive._bytes, "hold_copies", self.held)
        monkeypatch.setattr(drive.feed, "announce", self.announced)

    @asynccontextmanager
    async def _locked(self, spaces, *, pooled):
        txs = {space_id: _Tx() for space_id in spaces}
        self.passes.append({"spaces": list(spaces), "pooled": pooled})
        yield txs
        rolled_back = any(tx.trial for tx in txs.values())
        self.passes[-1]["committed"] = not rolled_back
        if rolled_back:
            raise writes.Trial()

    def _lands(self, what: str):
        async def land(src, dst, path, to, actor, *, owner, **options):
            self.passes[-1].update(what=what, owner=owner, one_tx=src is dst, **options)
            answer = self.answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            made = [entry(path=to)]
            if what == "move":
                return copies.Moved(made, answer, "trash-1", ["old"], 7)
            return copies.Landed(made, answer)

        return land


async def test_the_store_copies_what_the_destination_lacks_before_the_move_commits(monkeypatch):
    runs = _Runs(monkeypatch, [DECK], [DECK])
    moved = await drive.move_between(MINE, "deck.pdf", ALPHA, "decks/deck.pdf", actor=ME)
    assert (moved.entry.path, moved.trash_id) == ("decks/deck.pdf", "trash-1")
    # Rolled back while the bytes are missing, committed once they are held.
    assert [p["committed"] for p in runs.passes] == [False, True]
    runs.held.assert_awaited_once_with(ALPHA.bytes_owner, [DECK])
    assert all(p["owner"] == ALPHA.bytes_owner and p["what"] == "move" for p in runs.passes)
    # Only the pass that committed is announced, in both spaces.
    assert runs.announced.await_args_list == [call(MINE.space_id), call(ALPHA.space_id)]


async def test_a_refusal_copies_nothing(monkeypatch):
    runs = _Runs(monkeypatch, DriveError("over_quota", "full"))
    with pytest.raises(DriveError) as refused:
        await drive.move_between(MINE, "deck.pdf", ALPHA, "deck.pdf", actor=ME)
    assert refused.value.code == "over_quota"
    runs.held.assert_not_awaited()
    runs.announced.assert_not_awaited()


async def test_bytes_the_source_gained_meanwhile_are_copied_and_the_move_run_again(monkeypatch):
    runs = _Runs(monkeypatch, [DECK], [DECK, CHART], [DECK, CHART])
    await drive.move_between(MINE, "desk", ALPHA, "desk", actor=ME)
    assert [p["committed"] for p in runs.passes] == [False, False, True]
    assert [c.args[1] for c in runs.held.await_args_list] == [[DECK], [CHART]]


async def test_a_source_that_keeps_changing_is_answered_as_busy(monkeypatch):
    gained = [copies.Blob(USER, str(n) * 64, 1) for n in range(4)]
    runs = _Runs(monkeypatch, *(gained[: n + 1] for n in range(4)))
    with pytest.raises(drive.DriveBusy):
        await drive.move_between(MINE, "desk", ALPHA, "desk", actor=ME)
    assert [p["committed"] for p in runs.passes] == [False] * 4
    # Nothing is copied for a pass that will not come.
    assert runs.held.await_count == 3


@pytest.mark.parametrize(
    ("to", "store"),
    [(MINE, True), (ALPHA, False)],
    ids=["inside one space", "the database holds the bytes"],
)
async def test_a_copy_with_no_bytes_to_move_in_the_store_runs_once(monkeypatch, to, store):
    runs = _Runs(monkeypatch, [], store=store)
    copied = await drive.copy(MINE, "a.md", to, "b.md", actor=ME, keep_both=True)
    assert copied.path == "b.md"
    (only,) = runs.passes
    assert (only["what"], only["keep_both"], only["committed"]) == ("copy", True, True)
    # One space is one lock, and the copy reads and writes through it.
    assert only["one_tx"] is (to is MINE)
    assert only["spaces"] == list(dict.fromkeys([MINE.space_id, to.space_id]))
    runs.held.assert_not_awaited()


@pytest.mark.parametrize(
    ("space", "to", "store", "pooled"),
    [
        (ALPHA, BETA, True, True),
        (ALPHA, BETA, False, False),
        (MINE, ALPHA, True, False),
        (ALPHA, MINE, True, False),
        (ALPHA, ELSEWHERE, True, False),
    ],
    ids=["two teams", "no store", "from personal", "to personal", "another organization"],
)
async def test_only_two_spaces_on_one_allowance_share_the_room_a_move_frees(
    monkeypatch, space, to, store, pooled
):
    runs = _Runs(monkeypatch, [])
    monkeypatch.setattr(drive, "is_storage_enabled", lambda: store)
    await drive.move_between(space, "a.md", to, "a.md", actor=ME)
    # The source is checked first: what it lost is room in the destination.
    assert [(p["spaces"], p["pooled"]) for p in runs.passes] == [
        ([space.space_id, to.space_id], pooled)
    ]


async def test_a_move_between_spaces_names_two():
    with pytest.raises(DriveError) as refused:
        await drive.move_between(MINE, "a.md", MINE, "b.md", actor=ME)
    assert refused.value.code == "invalid_path"


def _reaching():
    """``reach`` answering the spaces by the refs the routes name them by."""
    by_ref = {"personal": MINE, ALPHA.folder: ALPHA, ALPHA.space_id: ALPHA}

    async def reach(user_id, ref):
        if ref not in by_ref:
            raise DriveError("not_found", "No such space")
        return by_ref[ref]

    return patch(f"{SERVICE}.reach", reach)


async def test_a_move_to_another_space_has_a_route_of_its_own(drive_client):
    """So a server without that route refuses it. Named as a field of
    ``move`` it would be ignored there, and the entry renamed inside its own
    space; ``move`` here reads no such field either."""
    landed = copies.Moved([entry(path="memos/a.md")], [], "trash-1", ["old"], 7)
    with (
        _reaching(),
        patch(f"{SERVICE}.move_between", AsyncMock(return_value=landed)) as between,
        patch(f"{SERVICE}.move", AsyncMock(return_value=entry(path="b.md"))) as inside,
    ):
        async with drive_client(Principal(USER, "session")) as c:
            moved = await c.post(
                "/api/v1/drive/personal/move-between",
                json={"from": "a.md", "to": "memos/a.md", "to_space": ALPHA.folder},
            )
            unnamed = await c.post(
                "/api/v1/drive/personal/move-between", json={"from": "a.md", "to": "b.md"}
            )
            plain = await c.post(
                "/api/v1/drive/personal/move",
                json={"from": "a.md", "to": "b.md", "to_space": ALPHA.folder},
            )
    assert (moved.status_code, moved.json()["path"], moved.json()["trash_id"]) == (
        200, "memos/a.md", "trash-1",
    )
    (sent,) = between.await_args_list
    assert sent.args == (MINE, "a.md", ALPHA, "memos/a.md")
    assert (sent.kwargs["actor"].kind, sent.kwargs["actor"].via) == ("person", "app")
    assert unnamed.status_code == 422
    assert (plain.status_code, "trash_id" in plain.json()) == (200, False)
    assert [call.args for call in inside.await_args_list] == [(MINE, "a.md", "b.md")]


async def test_the_copy_route_sends_where_and_whether_to_keep_both(drive_client):
    with (
        _reaching(),
        patch(f"{SERVICE}.copy", AsyncMock(return_value=entry(path="a (2).md"))) as copy,
    ):
        async with drive_client(Principal(USER, "session")) as c:
            beside = await c.post(
                "/api/v1/drive/personal/copy", json={"from": "a.md", "to": "a.md", "keep_both": True}
            )
            across = await c.post(
                "/api/v1/drive/personal/copy",
                json={"from": "a.md", "to": "a.md", "to_space": ALPHA.folder},
            )
    assert (beside.status_code, beside.json()["path"]) == (200, "a (2).md")
    assert across.status_code == 200
    first, second = copy.await_args_list
    assert (first.args, first.kwargs["keep_both"]) == ((MINE, "a.md", MINE, "a.md"), True)
    assert (second.args, second.kwargs["keep_both"]) == ((MINE, "a.md", ALPHA, "a.md"), False)


@pytest.mark.parametrize("route", ["move-between", "copy"])
async def test_a_space_the_caller_does_not_reach_is_not_found(drive_client, route):
    with (
        _reaching(),
        patch(f"{SERVICE}.move_between", AsyncMock()) as between,
        patch(f"{SERVICE}.copy", AsyncMock()) as copy,
    ):
        async with drive_client(Principal(USER, "session")) as c:
            resp = await c.post(
                f"/api/v1/drive/personal/{route}",
                json={"from": "a.md", "to": "a.md", "to_space": "team-other"},
            )
    assert (resp.status_code, resp.json()["detail"]["type"]) == (404, "not_found")
    between.assert_not_awaited()
    copy.assert_not_awaited()
