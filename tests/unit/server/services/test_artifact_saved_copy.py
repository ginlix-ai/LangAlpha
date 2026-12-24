"""A published version as the files a person saves: one file as itself, several
in a folder named for the published one, each where it was beside the others,
and the Markdown among them naming the rest from where the copy lands."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from src.server.database.artifacts import StoredVersionFile, Version
from src.server.database.blob_keys import BlobError
from src.server.services.artifacts import saved_copy
from src.server.services.artifacts.manifest import resolve_ref
from src.server.services.artifacts.references import markdown_refs
from src.server.services.artifacts.saved_copy import (
    SavedCopy,
    copy_of,
    names_in_drive,
    names_in_workspace,
)

pytestmark = pytest.mark.asyncio

_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)
WORK_DIR = "/home/u/Research"
WORKSPACE, DRIVE = names_in_workspace(WORK_DIR, ("Old name",)), names_in_drive(0)


async def _copy(entry: str, files: dict[str, bytes], names=DRIVE, *, title=None) -> SavedCopy:
    version = Version(
        seq=1, entry_path=entry, origin="owner", title=title, label=None, byte_len=1,
        published_at=_AT,
    )
    held = {p: StoredVersionFile("owner", "0" * 64, len(b), "text/plain", b) for p, b in files.items()}
    return await copy_of(version, held, names)


def _named_by(copy: SavedCopy, document: str, top: str | None) -> list[str | None]:
    """The files of the copy ``document`` names, read as the place it landed
    in reads it: a Drive from the document's folder, a workspace from its top."""
    [text] = [f.data.decode() for f in copy.spelled(top) if f.path == document]
    if top is None:
        return [resolve_ref(ref, document, "/") for ref in markdown_refs(text)]
    found = [resolve_ref(ref, "", "/elsewhere") or "" for ref in markdown_refs(text)]
    return [path.removeprefix(f"{top}/") if path.startswith(f"{top}/") else None for path in found]


async def test_one_file_is_saved_as_itself():
    text = b"![gone](missing.png)"
    copy = await _copy("results/q3/note.md", {"results/q3/note.md": text}, WORKSPACE)
    assert (copy.name, copy.entry, copy.folder) == ("note.md", "note.md", False)
    assert [(f.path, f.data) for f in copy.spelled("note.md")] == [("note.md", text)]


@pytest.mark.parametrize(
    ("files", "entry", "paths"),
    [
        (["r/q3/page.html", "r/q3/img/c.png"], "page.html", {"page.html", "img/c.png"}),
        # The stylesheet is in a folder beside the page's.
        (["r/q3/page.html", "r/css/s.css"], "q3/page.html", {"q3/page.html", "css/s.css"}),
        # Folders whose names only start alike hold nothing in common.
        (["ab/page.html", "abc/s.css"], "ab/page.html", {"ab/page.html", "abc/s.css"}),
        (["page.html", "img/c.png"], "page.html", {"page.html", "img/c.png"}),
    ],
)
async def test_several_go_in_a_folder_under_what_they_have_in_common(files, entry, paths):
    copy = await _copy(files[0], {p: p.encode() for p in files})
    assert (copy.name, copy.entry, copy.folder) == ("page", entry, True)
    assert {f.path for f in copy.files} == paths
    assert all(f.data.decode().endswith(f.path) for f in copy.files)


@pytest.mark.parametrize(
    ("files", "paths"),
    [
        # Out of its folder and back in by name: the folder has to be there.
        (
            {"work/report/index.html": b'<img src="../report/logo.png">', "work/report/logo.png": b"png"},
            {"report/index.html", "report/logo.png"},
        ),
        # What a page loads climbs as well as it does.
        (
            {"a/b/c/p.html": b"", "a/b/c/css/s.css": b"x{} y{src:url(../../../b/c/i.png)}", "a/b/c/i.png": b""},
            {"b/c/p.html", "b/c/css/s.css", "b/c/i.png"},
        ),
        # A script's fetch climbs from the page it runs in, not from its own folder.
        (
            {"w/r/p.html": b"", "w/r/js/a.js": b'fetch("../r/d.json")', "w/r/d.json": b"{}"},
            {"r/p.html", "r/js/a.js", "r/d.json"},
        ),
        # Never out of the folder they share.
        ({"r/p.html": b"", "r/css/s.css": b"url(../i.png)", "r/i.png": b""}, {"p.html", "css/s.css", "i.png"}),
        # A slash escaped as HTML or a JSON string may.
        (
            {"w/r/p.html": b'<img src="..&#47;r/i.png">', "w/r/i.png": b""},
            {"r/p.html", "r/i.png"},
        ),
        (
            {"w/r/p.html": b"", "w/r/d.json": b'["..\\/r\\/i.png"]', "w/r/i.png": b""},
            {"r/p.html", "r/d.json", "r/i.png"},
        ),
        # Dots and slashes as a URL escapes them, and a backslash, a slash to a browser.
        *(
            ({"w/r/p.html": page, "w/r/i.png": b""}, {"r/p.html", "r/i.png"})
            for page in (
                b'<img src="%2e%2E/r/i.png">',
                b'<img src="&#46;.&sol;r/i.png">',
                b'<img src="..&#x02f;r/i.png">',
                b'<img src="..&#47r/i.png">',
                b'<img src="..\\r\\i.png">',
                b"<img src=..\\r\\i.png>",
            )
        ),
        # Text that ends in dots climbs nowhere.
        ({"w/r/p.html": b"log('Loading...\\n')", "w/r/i.png": b""}, {"p.html", "i.png"}),
        # Past the version's top.
        ({"r/q/p.html": b"../../../../x", "r/q/i.png": b""}, {"r/q/p.html", "r/q/i.png"}),
        # Markdown is respelled, and bytes that read as a climb are none.
        ({"r/q/n.md": b"![a](../q/i.png)", "r/q/i.png": b"\x00../../"}, {"n.md", "i.png"}),
    ],
)
async def test_a_folder_a_page_climbs_back_into_stays(files, paths):
    copy = await _copy(next(iter(files)), files)
    assert {f.path for f in copy.files} == paths
    assert copy.entry in paths


@pytest.mark.parametrize(
    ("entry", "title", "name"),
    [
        ("site/index.html", " Q3: rates /\n credit ", "Q3: rates credit"),
        ("site/index.html", None, "index"),
        ("site/index.html", " ../ ", "index"),
        ("site/index.html", "x" * 200, "x" * 80),
        ("site/q3.html", "Another title", "q3"),
    ],
)
async def test_a_page_every_site_calls_the_same_goes_by_its_title(entry, title, name):
    assert (await _copy(entry, {entry: b"", "site/a.css": b""}, title=title)).name == name


@pytest.mark.parametrize("top", [None, "note", "note (2)"])
async def test_a_workspaces_markdown_names_its_files_wherever_it_lands(top):
    text = (
        "![a](results/img/c%201.png) ![b](/home/u/Research/results/img/c%201.png)\n"
        "![old](</home/u/Old name/results/img/c 1.png>) ![d][data]\n\n[data]: results/data/d.csv\n"
    )
    files = {
        "results/doc/note.md": text.encode(), "results/img/c 1.png": b"c", "results/data/d.csv": b"d",
    }
    copy = await _copy("results/doc/note.md", files, WORKSPACE)
    assert _named_by(copy, "doc/note.md", top) == ["img/c 1.png"] * 3 + ["data/d.csv"]


@pytest.mark.parametrize("top", [None, "note (2)"])
async def test_a_drives_markdown_names_its_files_wherever_it_lands(top):
    """Published from ``Reports/Q3``, which its version's paths leave out."""
    text = "![a](img/c.png) ![b](../Q3/img/c.png) ![c](</Reports/Q3/img/c.png>)"
    copy = await _copy("note.md", {"note.md": text.encode(), "img/c.png": b"c"}, names_in_drive(2))
    assert _named_by(copy, "note.md", top) == ["img/c.png"] * 3


@pytest.mark.parametrize("top", [None, "note (2).md"])
async def test_a_document_saved_alone_names_its_own_sections_whatever_it_is_called(top):
    text = b"[a](Q3/note.md#costs) [b](#costs) [c](Q3/note.md) [d](Q3/other.md#costs)"
    copy = await _copy("Q3/note.md", {"Q3/note.md": text}, WORKSPACE)
    assert copy.spelled(top)[0].data == b"[a](#costs) [b](#costs) [c](Q3/note.md) [d](Q3/other.md#costs)"


async def test_no_read_is_left_running_once_one_has_failed(monkeypatch):
    ended = []

    async def fetch(user_id, sha256):
        if sha256[0] == "a":
            raise BlobError("gone")
        await asyncio.sleep(0.01)
        ended.append(sha256[0])
        return b""

    monkeypatch.setattr(saved_copy, "fetch_blob", fetch)
    version = Version(seq=1, entry_path="a.md", origin="owner", title=None, label=None, byte_len=6, published_at=_AT)
    with pytest.raises(BlobError):
        await copy_of(version, {f"{n}.md": StoredVersionFile("owner", n * 64, 6, "text/markdown", None) for n in "ab"}, DRIVE)
    assert ended == ["b"]


async def test_what_the_copy_does_not_hold_and_what_is_not_markdown_stay_as_written():
    text = b"![a](img/none.png) [b](https://example.com/img/c.png)"
    files = {"note.md": text, "img/c.png": b"![a](img/c.png)", "cn.md": "![中文](img/c.png)".encode("gbk")}
    copy = await _copy("note.md", files, WORKSPACE)
    assert {f.path: f.data for f in copy.spelled("note")} == files


async def test_bytes_in_the_store_are_read_from_whose_they_are(monkeypatch):
    fetch = AsyncMock(return_value=b"stored")
    monkeypatch.setattr(saved_copy, "fetch_blob", fetch)
    version = Version(
        seq=1, entry_path="c.png", origin="owner", title=None, label=None, byte_len=6, published_at=_AT
    )
    copy = await copy_of(
        version, {"c.png": StoredVersionFile("owner", "a" * 64, 6, "image/png", None)}, DRIVE
    )
    assert [(f.data, f.content_type) for f in copy.files] == [(b"stored", "image/png")]
    fetch.assert_awaited_once_with("owner", "a" * 64)
