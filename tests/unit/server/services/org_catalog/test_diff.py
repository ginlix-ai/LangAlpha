"""Reading a version's folder: a version that has never been live (the
draft, or one discarded or passed over) stays with the item's maintainers
and the organization's admins, as on the item's page."""

from __future__ import annotations

import base64
import io
import zipfile
from unittest.mock import AsyncMock

import pytest

from src.server.services.org_catalog import diff, views
from src.server.services.org_catalog.errors import CatalogRefusal
from tests.unit.server.services.org_catalog._support import item, viewer


#: v1 went live; v2 was a draft that was discarded; v3 is the draft.
VERSIONS = [
    {"version": 3, "went_live_at": None},
    {"version": 2, "went_live_at": None},
    {"version": 1, "went_live_at": "2026-12-01"},
]


@pytest.fixture
def stored(monkeypatch):
    def setup(*, maintainer: bool, raw: bytes = b"PK-zip", live: int | None = 1):
        row = item(item_id="item-1", name="dcf", live_version=live, draft_version=3, maintainer=maintainer)
        monkeypatch.setattr(diff, "visible_item", AsyncMock(return_value=(row, maintainer)))
        monkeypatch.setattr(views.db, "list_versions", AsyncMock(return_value=VERSIONS))
        archive = AsyncMock(return_value=raw)
        monkeypatch.setattr(diff, "version_archive", archive)
        return archive
    return setup


@pytest.mark.asyncio
async def test_a_member_downloads_the_live_version_as_its_zip(stored):
    archive = stored(maintainer=False)
    assert await diff.archive(viewer(user_id="member"), "item-1", 1) == ("dcf", b"PK-zip")
    archive.assert_awaited_once_with("item-1", 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("version", [3, 2], ids=["draft", "discarded-draft"])
async def test_a_version_never_live_is_no_version_to_a_member_who_does_not_maintain_it(stored, version):
    archive = stored(maintainer=False)
    with pytest.raises(CatalogRefusal) as refused:
        await diff.archive(viewer(user_id="member"), "item-1", version)
    assert (refused.value.status, refused.value.kind) == (404, "no_version")
    archive.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("version", [3, 2], ids=["draft", "discarded-draft"])
async def test_a_maintainer_downloads_a_version_never_live(stored, version):
    stored(maintainer=True)
    assert (await diff.archive(viewer(user_id="m-1"), "item-1", version))[1] == b"PK-zip"


@pytest.mark.asyncio
async def test_a_diff_to_a_version_never_live_is_no_version_to_a_member(stored):
    stored(maintainer=False)
    with pytest.raises(CatalogRefusal) as refused:
        await diff.diff(viewer(user_id="member"), "item-1", 1, 2)
    assert refused.value.kind == "no_version"


@pytest.mark.asyncio
async def test_with_nothing_live_a_members_diff_ends_at_the_newest_version_they_may_read(stored):
    stored(maintainer=False, live=None, raw=_zip({"SKILL.md": b"x"}))
    assert (await diff.diff(viewer(user_id="member"), "item-1", 1, None)).to_version == 1


def _zip(files: dict[str, bytes]) -> bytes:
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as zf:
        for path, data in files.items():
            zf.writestr(f"dcf/{path}", data)
    return out.getvalue()


@pytest.mark.asyncio
async def test_a_versions_files_carry_their_bytes(stored):
    stored(maintainer=False, raw=_zip({"SKILL.md": b"---\nname: dcf\n---\n", "run.py": b"\x00\x01"}))

    listed = await diff.files(viewer(user_id="member"), "item-1", 1)

    by_path = {f.path: f for f in listed.files}
    assert base64.b64decode(by_path["run.py"].content) == b"\x00\x01"
    assert by_path["run.py"].bytes == 2


def test_changed_paths_sorts_each_kind_and_skips_what_is_the_same():
    old = {"b.md": b"1", "a.md": b"1", "gone.md": b"x"}
    new = {"b.md": b"2", "a.md": b"1", "new.md": b"y", "c.md": b"z"}

    paths = diff.changed_paths(old, new)

    assert (paths.added, paths.changed, paths.removed) == (["c.md", "new.md"], ["b.md"], ["gone.md"])


def test_compare_diffs_text_and_marks_binary():
    changes, truncated = diff.compare(
        {"a.md": b"one\n", "bin": b"\x00"}, {"a.md": b"two\n", "bin": b"\x00\x01"}, a="v1", b="v2"
    )

    by_path = {c["path"]: c for c in changes}
    assert by_path["a.md"]["change"] == "changed" and "+two" in by_path["a.md"]["diff"]
    assert by_path["bin"]["binary"] is True and by_path["bin"]["diff"] is None
    assert truncated is False


def test_a_last_line_without_a_newline_is_marked_and_not_glued_to_the_next():
    changes, _ = diff.compare({"a.md": b"one\ntwo"}, {"a.md": b"one\nthree"}, a="v1", b="v2")

    assert changes[0]["diff"].splitlines()[3:] == [
        " one", "-two", "\\ No newline at end of file", "+three", "\\ No newline at end of file",
    ]


def test_only_a_newline_ends_a_line():
    assert diff._lines("a\rb\nc\x0cd") == ["a\rb\n", "c\x0cd"]


@pytest.fixture
def spy(monkeypatch):
    calls = []
    real = diff.difflib.unified_diff
    monkeypatch.setattr(diff.difflib, "unified_diff", lambda *a, **k: calls.append(1) or real(*a, **k))
    return calls


def test_a_file_over_the_size_bound_gets_no_diff_and_is_not_diffed(spy):
    big = b"x\n" * (diff.DIFF_FILE_MAX_LINES + 1)

    changes, truncated = diff.compare({"big.md": big}, {"big.md": big + b"y\n"}, a="v1", b="v2")

    assert changes == [{"path": "big.md", "change": "changed", "diff": None, "binary": False}]
    assert truncated is True and spy == []


def test_once_the_budget_is_spent_later_files_are_not_diffed(spy, monkeypatch):
    monkeypatch.setattr(diff, "DIFF_CAP_BYTES", 100)
    old = {"a.md": b"x\n" * 200, "b.md": b"1\n"}
    new = {"a.md": b"y\n" * 200, "b.md": b"2\n"}

    changes, truncated = diff.compare(old, new, a="v1", b="v2")

    assert [c["diff"] for c in changes] == [None, None] and truncated is True
    assert len(spy) == 1
