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
from src.server.services.org_catalog.diff import File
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


@pytest.mark.asyncio
async def test_a_versions_files_say_which_are_executable(stored):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as zf:
        for path, mode in (("SKILL.md", 0o644), ("run.sh", 0o755)):
            info = zipfile.ZipInfo(f"dcf/{path}")
            info.external_attr = (0o100000 | mode) << 16
            zf.writestr(info, b"x")
    stored(maintainer=False, raw=out.getvalue())

    listed = await diff.files(viewer(user_id="member"), "item-1", 1)

    assert {f.path: f.executable for f in listed.files} == {"SKILL.md": False, "run.sh": True}


def _compare(old: dict, new: dict, **kw):
    return diff.compare(
        {p: File(d) if isinstance(d, bytes) else d for p, d in old.items()},
        {p: File(d) if isinstance(d, bytes) else d for p, d in new.items()},
        **{"a": "v1", "b": "v2", **kw},
    )


def test_compare_lists_each_kind_in_path_order_and_skips_what_is_the_same():
    old = {"b.md": b"1", "a.md": b"1", "gone.md": b"x"}
    new = {"b.md": b"2", "a.md": b"1", "new.md": b"y", "c.md": b"z"}

    changes, _ = _compare(old, new)

    assert [(c["path"], c["change"]) for c in changes] == [
        ("b.md", "changed"), ("c.md", "added"), ("gone.md", "removed"), ("new.md", "added"),
    ]


def test_compare_diffs_text_and_marks_binary():
    changes, truncated = _compare(
        {"a.md": b"one\n", "bin": b"\x00"}, {"a.md": b"two\n", "bin": b"\x00\x01"}
    )

    by_path = {c["path"]: c for c in changes}
    assert by_path["a.md"]["change"] == "changed" and "+two" in by_path["a.md"]["diff"]
    assert by_path["bin"]["omitted"] == "binary" and by_path["bin"]["diff"] is None
    assert "binary" not in by_path["bin"]
    assert truncated is False


@pytest.mark.parametrize(
    ("before", "after", "change", "text", "mode"),
    [
        # The same bytes, the bit turned on: a change the text cannot show.
        (File(b"echo\n", False), File(b"echo\n", True), "changed", "", "+x"),
        (File(b"echo\n", True), File(b"echo\n", False), "changed", "", "-x"),
        # A binary file whose bit alone moved has nothing to omit either.
        (File(b"\0", False), File(b"\0", True), "changed", "", "+x"),
        (None, File(b"echo\n", True), "added", None, "+x"),
        (File(b"echo\n", True), None, "removed", None, None),
        (File(b"a\n", True), File(b"b\n", True), "changed", None, None),
    ],
    ids=["on", "off", "binary-on", "added", "removed", "text-only"],
)
def test_the_executable_bit_is_part_of_what_changed(before, after, change, text, mode):
    changes, _ = _compare(
        {} if before is None else {"run.sh": before}, {} if after is None else {"run.sh": after}
    )

    (entry,) = changes
    assert (entry["change"], entry["mode"]) == (change, mode)
    if text is not None:
        assert (entry["diff"], entry["omitted"]) == (text, None)


def test_the_same_file_with_the_same_bit_is_no_change():
    assert _compare({"run.sh": File(b"x", True)}, {"run.sh": File(b"x", True)}) == ([], False)


@pytest.mark.asyncio
async def test_a_diff_between_versions_shows_a_script_made_executable(stored, monkeypatch):
    def archive_of(mode: int) -> bytes:
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w") as zf:
            info = zipfile.ZipInfo("dcf/run.sh")
            info.external_attr = (0o100000 | mode) << 16
            zf.writestr(info, b"echo\n")
        return out.getvalue()

    stored(maintainer=True)
    by_version = {1: archive_of(0o644), 3: archive_of(0o755)}
    monkeypatch.setattr(diff, "version_archive", AsyncMock(side_effect=lambda _, v: by_version[v]))

    out = await diff.diff(viewer(user_id="m-1"), "item-1", 1, 3)

    assert [f.model_dump() for f in out.files] == [
        {"path": "run.sh", "change": "changed", "diff": "", "omitted": None, "mode": "+x"}
    ]


def test_a_last_line_without_a_newline_is_marked_and_not_glued_to_the_next():
    changes, _ = _compare({"a.md": b"one\ntwo"}, {"a.md": b"one\nthree"})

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

    changes, truncated = _compare({"big.md": big}, {"big.md": big + b"y\n"})

    assert changes == [
        {"path": "big.md", "change": "changed", "diff": None, "omitted": "too_large", "mode": None}
    ]
    assert truncated is False and spy == []


def test_a_file_over_the_cap_costs_only_itself(spy):
    old = {"a.md": b"x\n" * 200, "b.md": b"1\n", "c.bin": b"\0"}
    new = {"a.md": b"y\n" * 200, "b.md": b"2\n", "c.bin": b"\0\1"}

    changes, truncated = _compare(old, new, cap=100)

    assert [(c["path"], c["omitted"]) for c in changes] == [
        ("a.md", "cap"), ("b.md", None), ("c.bin", "binary"),
    ]
    assert changes[1]["diff"].endswith("-1\n+2\n") and truncated is True
    assert len(spy) == 2


def test_a_too_large_file_does_not_hide_the_files_after_it():
    big = b"x\n" * (diff.DIFF_FILE_MAX_LINES + 1)
    changes, truncated = _compare(
        {"a.md": big, "b.md": b"1\n"}, {"a.md": big + b"y\n", "b.md": b"2\n"}
    )

    assert [c["omitted"] for c in changes] == ["too_large", None] and truncated is False
    assert changes[1]["diff"]
