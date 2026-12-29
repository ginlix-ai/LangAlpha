"""Several new files in one change, as a saved copy of a shared page is: all
of them or none, beside what has the name, and refused for room before a byte
is stored."""

# The ``space`` fixture comes from drive_helpers; each test takes it by name.
# ruff: noqa: F811

from __future__ import annotations

import dataclasses

import pytest

from src.server.database.drive import reads
from src.server.database.drive.records import DriveError
from src.server.services.drive import content_bytes, extract, from_link
from src.server.services.drive import service as drive
from src.server.services.drive.from_link import NewFile
from tests.integration.drive_helpers import counts_of, marked_from_link, person_of, save_text, space  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

PNG = b"\x89PNG\r\n\x1a\n\x00\x00"
PAGE = [
    NewFile("Q3/page.html", b"<img src=img/c.png>"),
    NewFile("Q3/img/c.png", PNG),
    NewFile("shared/s.css", b"a{}"),
]


@pytest.fixture(autouse=True)
def store(monkeypatch) -> list[bytes]:
    """The database holds the bytes, unless a test turns the ``stored`` store
    on; no reader starts on a saved file."""
    sent: list[bytes] = []

    async def store_blob(user_id, sha, data):
        sent.append(data)

    for module in (drive, content_bytes):
        monkeypatch.setattr(module, "is_storage_enabled", lambda: False)
    monkeypatch.setattr(content_bytes, "store_blob", store_blob)
    monkeypatch.setattr(extract, "after_write", lambda space, entry: None)
    return sent


@pytest.fixture
def stored(store, monkeypatch) -> list[bytes]:
    for module in (drive, content_bytes):
        monkeypatch.setattr(module, "is_storage_enabled", lambda: True)
    return store


async def _add(space, dst: str, files: list[NewFile], *, folder: bool) -> str:
    return await from_link.add_files(space, dst, files, actor=person_of(space), folder=folder)


async def _paths(space, kind: str = "file") -> set[str]:
    return {e.path for e in await reads.subtree(space.space_id, "") if e.kind == kind}


async def test_two_names_a_drive_takes_for_one_are_refused_unless_they_are_the_same_file(space, store):
    both = [NewFile("Chart.png", PNG), NewFile("chart.png", PNG + b"2")]
    with pytest.raises(DriveError, match="Chart.png and chart.png"):
        await _add(space, "page", both, folder=True)
    assert await _paths(space) == set()
    await _add(space, "page", [NewFile("Chart.png", PNG), NewFile("chart.png", PNG)], folder=True)
    assert await _paths(space) == {"page/Chart.png"}


async def _room_for(monkeypatch, room: int) -> None:
    limits = drive.limits

    async def tight(space, held=None):
        return dataclasses.replace(await limits(space, held), max_space_bytes=room)

    monkeypatch.setattr(drive, "limits", tight)


async def test_a_pages_files_land_in_a_folder_of_their_own_each_time(space, db_conn):
    assert await _add(space, "Saved/page", PAGE, folder=True) == "Saved/page"
    assert await _add(space, "saved/PAGE", PAGE, folder=True) == "Saved/PAGE (2)"
    assert await _paths(space) == {
        f"Saved/{top}/{f.path}" for top in ("page", "PAGE (2)") for f in PAGE
    }
    entry, found = await drive.content(space, "Saved/page/Q3/img/c.png")
    assert await content_bytes.read_range(found, 0, found.size) == PNG
    assert (entry.modified_by.kind, entry.modified_by.user_id) == ("person", space.user_id)
    kept, counted = await counts_of(db_conn, space.space_id)
    assert kept == counted


async def test_all_a_copy_makes_is_marked_and_nothing_else(space):
    await save_text(space, "Saved/mine.md", "mine")
    await _add(space, "Saved/new/page", PAGE, folder=True)
    await _add(space, "one/note.md", [NewFile("note.md", b"theirs")], folder=False)
    page = "Saved/new/page"
    assert await marked_from_link(space) == {
        page, f"{page}/Q3", f"{page}/Q3/page.html", f"{page}/Q3/img", f"{page}/Q3/img/c.png",
        f"{page}/shared", f"{page}/shared/s.css", "one/note.md",
    }


async def test_one_file_goes_in_as_itself_beside_the_one_there(space):
    await save_text(space, "note.md", "mine")
    assert await _add(space, "note.md", [NewFile("note.md", b"theirs")], folder=False) == "note (2).md"
    assert await _add(space, "note.md", [NewFile("note.md", b"theirs")], folder=False) == "note (3).md"
    assert (await reads.live_entry(space.space_id, path="note.md")).sha256 == "sha-mine"


async def test_a_file_that_cannot_land_leaves_none_of_them(space, db_conn):
    """The last has another of them where its folder should be."""
    files = [NewFile("a.md", b"a"), NewFile("b", b"b"), NewFile("b/c.md", b"c")]
    with pytest.raises(DriveError) as refused:
        await _add(space, "new/page", files, folder=True)
    assert refused.value.code == "not_folder"
    assert refused.value.details == {"blocked_by": "new/page/b"}
    assert await _paths(space) == set() and await _paths(space, "folder") == set()
    kept, counted = await counts_of(db_conn, space.space_id)
    assert kept == counted and kept["entry_count"] == 0


async def test_what_does_not_fit_is_refused_before_any_byte_is_stored(space, stored, monkeypatch):
    await _room_for(monkeypatch, sum(len(f.data) for f in PAGE) - 1)
    with pytest.raises(DriveError) as refused:
        await _add(space, "page", PAGE, folder=True)
    assert refused.value.code == "over_quota"
    assert stored == [] and await _paths(space) == set()


async def test_only_what_is_not_text_goes_to_the_store_and_once(space, stored):
    await _add(space, "page", [*PAGE, NewFile("again.png", PNG)], folder=True)
    assert stored == [PNG]
    _, image = await drive.content(space, "page/again.png")
    _, page = await drive.content(space, "page/Q3/page.html")
    assert (image.blob_user_id, page.blob_user_id) == (space.bytes_owner, None)


async def test_a_store_that_fails_leaves_none_of_them(space, stored, monkeypatch):
    async def down(user_id, sha, data):
        raise content_bytes.BlobError("down")

    monkeypatch.setattr(content_bytes, "store_blob", down)
    with pytest.raises(DriveError) as refused:
        await _add(space, "page", PAGE, folder=True)
    assert refused.value.code == "unavailable"
    assert await _paths(space) == set()


async def test_a_read_only_space_takes_none(space):
    with pytest.raises(DriveError) as refused:
        await _add(dataclasses.replace(space, purpose="knowledge"), "page", PAGE, folder=True)
    assert refused.value.code == "read_only"
    assert await _paths(space) == set()


@pytest.mark.parametrize("names", [("a.csv", "b.txt"), ("b.txt", "a.csv"), ("b.csv", "a.txt"), ("a.txt", "b.csv")])
async def test_a_text_file_is_kept_as_text_beside_a_data_file_of_the_same_bytes(space, stored, names):
    top = await _add(space, "Copy", [NewFile(n, b"x,1\n") for n in names], folder=True)
    found = await reads.texts(space.space_id, None, None, 10, 1 << 20)
    assert [(e.path, data) for e, data in found if e.path.endswith(".txt")] == [
        (f"{top}/{n}", b"x,1\n") for n in names if n.endswith(".txt")
    ]
