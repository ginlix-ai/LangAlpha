"""The server adopts what a delivery set aside on a computer: an account
skill ``<name>-edited``, created once, with what cannot be one kept as a
leftover.

The computer half runs the real sandbox script against temp dirs (the
fixture of ``test_skill_kept_edits``); the database half is a dict.
"""

from __future__ import annotations

import asyncio
import io
import os
import zipfile
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from harness.core.sandbox import skill_sync
from src.server.database.user_skills import SkillCapReached, SkillNameTaken, SkillSyncLockBusy
from src.server.services.org_catalog.delivery import CatalogDelivery
from src.server.services.user_skills import kept_edits
from src.server.services.user_skills.validate import (
    archive_entries,
    renamed_archive,
    validate_skill_archive,
)
from tests.unit.core.sandbox.test_skill_kept_edits import _aside, _install, box  # noqa: F401

_MD = (
    b"---\nname: brief\ndescription: Write the brief.\ncommand: brief\n---\n"
    b"Run .agents/skills/brief/scripts/run.sh\n"
)
V1 = {"SKILL.md": _MD, "scripts/run.sh": b"#!/bin/sh\necho v1\n", "notes.md": b"one"}
V2 = {"SKILL.md": _MD, "scripts/run.sh": b"#!/bin/sh\necho v2\n", "notes.md": b"two"}


class _Db:
    def __init__(self) -> None:
        self.rows: list[dict] = []
        self.calls: list[dict] = []
        self.fail: BaseException | None = None
        #: Runs before a create, as a concurrent write would land.
        self.before = None

    async def upsert(self, user_id, name, **kw):
        self.calls.append({"name": name, **kw})
        if self.before is not None:
            before, self.before = self.before, None
            before(name, kw)
        if self.fail is not None:
            raise self.fail
        if any(r["name"] == name and r["workspace_id"] is None for r in self.rows):
            raise SkillNameTaken(name)
        row = {
            "name": name,
            "workspace_id": kw["workspace_id"],
            "content_hash": kw["content_hash"],
            "archive_blob": kw["archive_blob"],
        }
        self.rows.append(row)
        return row, None

    async def list_all(self, user_id):
        return [dict(r) for r in self.rows]


@pytest.fixture
def db(monkeypatch):
    db = _Db()
    lock = {"busy": False}

    @asynccontextmanager
    async def _lock(lock_id):
        assert lock_id == "kept-edits:u-1"
        if lock["busy"]:
            raise SkillSyncLockBusy(lock_id)
        yield

    async def _none(*a, **k):
        return None

    async def _overrides(user_id):
        return {}

    async def _catalog(user_id):
        return CatalogDelivery()

    db.lock = lock
    monkeypatch.setattr(kept_edits, "workspace_skill_sync_lock", _lock)
    monkeypatch.setattr(kept_edits, "list_all_user_skills", db.list_all)
    monkeypatch.setattr(kept_edits, "upsert_user_skill", db.upsert)
    monkeypatch.setattr(kept_edits, "reserved_skill_names", lambda: frozenset({"pdf-edited"}))
    monkeypatch.setattr(kept_edits, "catalog_delivery", _catalog)
    monkeypatch.setattr(kept_edits, "get_skill_command_overrides", _overrides)
    monkeypatch.setattr(kept_edits, "upload_seed", _none)
    monkeypatch.setattr(kept_edits, "drop_archive_if_unused", _none)
    monkeypatch.setattr(kept_edits.skill_archive_storage, "is_configured", lambda: False)
    return db


def _set_aside(box, name="brief"):  # noqa: F811
    version = {rel: data.replace(b"brief", name.encode()) for rel, data in V1.items()}
    _install(box, version, name=name)
    (box.shared / name / "notes.md").write_bytes(b"my edit")
    _install(box, {**version, "notes.md": b"two"}, name=name)
    assert _aside(box)


def _adopt(box):  # noqa: F811
    return asyncio.run(kept_edits.adopt_kept_edits(box.sandbox, "u-1"))


def _files(blob: bytes) -> dict[str, tuple[bytes, bool]]:
    return {rel: (data, x) for rel, data, x in archive_entries(blob)}


def test_an_edit_becomes_an_account_skill_and_its_folder_goes(box, db):  # noqa: F811
    _set_aside(box)
    stats = _adopt(box)

    assert stats.adopted == ["brief-edited"] and not stats.leftovers
    (call,) = db.calls
    assert call["workspace_id"] is None and call["overwrite"] is False
    # Any code on the computer can write a folder where these go: the skill
    # reaches no workspace until its owner turns it on.
    assert call["enabled"] is False
    files = _files(db.rows[0]["archive_blob"])
    assert files["notes.md"] == (b"my edit", False)
    assert files["scripts/run.sh"][1] is True
    md = files["SKILL.md"][0].decode()
    assert md.startswith("---\nname: brief-edited\n")
    assert "Run .agents/skills/brief-edited/scripts/run.sh" in md
    assert not _aside(box)
    # The delivery itself is untouched.
    assert (box.shared / "brief/notes.md").read_bytes() == b"two"


def test_a_taken_name_moves_on(box, db):  # noqa: F811
    db.rows.append({"name": "brief-edited", "workspace_id": "ws-1", "content_hash": "other"})
    _set_aside(box)
    assert _adopt(box).adopted == ["brief-edited-2"]


def test_a_reserved_name_moves_on(box, db):  # noqa: F811
    _set_aside(box, "pdf")
    assert _adopt(box).adopted == ["pdf-edited-2"]


def test_a_crash_after_the_create_adopts_once(box, db, monkeypatch):  # noqa: F811
    _set_aside(box)
    real = kept_edits.skill_sync.settle_kept_edits
    crashes = [RuntimeError("worker died")]

    async def settle(*a, **k):
        if crashes:
            raise crashes.pop()
        return await real(*a, **k)

    monkeypatch.setattr(kept_edits.skill_sync, "settle_kept_edits", settle)
    assert _adopt(box) is None
    assert len(db.rows) == 1
    assert _aside(box)[0].startswith(".adopting-")

    stats = _adopt(box)
    assert stats.duplicates == 1 and not stats.adopted
    assert len(db.rows) == 1 and not _aside(box)


def test_a_crash_between_claim_and_create_is_taken_up_again(box, db):  # noqa: F811
    _set_aside(box)
    asyncio.run(skill_sync.claim_kept_edits(box.sandbox))
    assert _aside(box)[0].startswith(".adopting-")
    assert _adopt(box).adopted == ["brief-edited"]
    assert not _aside(box)


def test_what_is_no_skill_is_kept_as_a_leftover(box, db):  # noqa: F811
    _set_aside(box)
    (aside,) = _aside(box)
    os.unlink(box.shared / aside / "SKILL.md")
    stats = _adopt(box)
    assert not db.rows
    (moved,) = stats.leftovers
    assert Path(moved).parent == box.leftovers
    assert Path(moved).name.startswith("kept-skill-brief-")
    assert (Path(moved) / "notes.md").read_bytes() == b"my edit"
    assert not _aside(box)


def test_a_folder_with_no_skill_name_is_a_leftover(box, db):  # noqa: F811
    (box.shared / ".kept-junk").mkdir()
    (box.shared / ".kept-junk/notes.md").write_bytes(b"x")
    stats = _adopt(box)
    assert [Path(p).name for p in stats.leftovers] == ["kept-skill-junk"]


def test_an_account_at_its_cap_keeps_a_leftover(box, db):  # noqa: F811
    db.fail = SkillCapReached("full", limit="count")
    _set_aside(box)
    stats = _adopt(box)
    assert len(stats.leftovers) == 1 and not db.rows and not _aside(box)


def test_a_transient_failure_stays_claimed(box, db):  # noqa: F811
    db.fail = RuntimeError("db away")
    _set_aside(box)
    stats = _adopt(box)
    assert stats.deferred == 1 and not stats.leftovers
    assert _aside(box)[0].startswith(".adopting-")


def test_a_busy_lock_claims_nothing(box, db):  # noqa: F811
    db.lock["busy"] = True
    _set_aside(box)
    assert _adopt(box) is None
    assert _aside(box)[0].startswith(".kept-")


def _hash_as(box, name):  # noqa: F811
    """The content hash of the set-aside edit renamed to ``name``."""
    (aside,) = _aside(box)
    raw, _ = asyncio.run(
        skill_sync.download_tree(
            box.sandbox, aside, max_files=100, max_file_bytes=1 << 20,
            max_total_bytes=1 << 20, upload=True,
        )
    )
    return validate_skill_archive(renamed_archive(raw, old="brief", new=name), upload=True).content_hash


def test_an_edit_adopted_at_a_later_name_is_not_adopted_again(box, db):  # noqa: F811
    """``brief-edited`` freed after an earlier run took ``-edited-2``."""
    _set_aside(box)
    db.rows.append({"name": "brief-edited-2", "workspace_id": None, "content_hash": _hash_as(box, "brief-edited-2")})
    stats = _adopt(box)
    assert stats.duplicates == 1 and not stats.adopted
    assert not db.calls and not _aside(box)


def test_a_workspace_copy_adopts_nothing_but_blocks_its_name(box, db):  # noqa: F811
    _set_aside(box)
    db.rows.append({"name": "brief-edited", "workspace_id": "ws-1", "content_hash": _hash_as(box, "brief-edited")})
    assert _adopt(box).adopted == ["brief-edited-2"]


def test_a_name_lost_to_the_same_edit_is_a_duplicate(box, db):  # noqa: F811
    """Another worker adopted it between the read and the create."""
    _set_aside(box)

    def won(name, kw):
        db.rows.append({"name": name, "workspace_id": None, "content_hash": kw["content_hash"]})

    db.before = won
    stats = _adopt(box)
    assert stats.duplicates == 1 and not stats.adopted
    assert [r["name"] for r in db.rows] == ["brief-edited"] and not _aside(box)


def test_a_name_lost_to_other_content_moves_on(box, db):  # noqa: F811
    _set_aside(box)
    db.before = lambda name, kw: db.rows.append(
        {"name": name, "workspace_id": None, "content_hash": "other"}
    )
    assert _adopt(box).adopted == ["brief-edited-2"]


def test_a_link_beside_an_edit_is_left_out_not_a_leftover(box, db):  # noqa: F811
    """The computer's edit check reads past links; so does the adoption."""
    _install(box, V1)
    (box.shared / "brief/notes.md").write_bytes(b"my edit")
    (box.shared / "brief/notes-link.md").symlink_to("notes.md")
    (box.shared / "brief/etc").symlink_to("/etc")
    _install(box, V2)
    assert _aside(box)
    stats = _adopt(box)
    assert stats.adopted == ["brief-edited"] and not stats.leftovers
    files = _files(db.rows[0]["archive_blob"])
    assert files["notes.md"] == (b"my edit", False)
    assert not any(rel.startswith(("notes-link", "etc")) for rel in files)
    assert not _aside(box)


def test_a_match_overwritten_since_the_read_is_no_duplicate(box, db, monkeypatch):  # noqa: F811
    """An upload over ``brief-edited`` lands after the adoption read it as
    holding this edit: the folder is not deleted on that row's word."""
    _set_aside(box)
    db.rows.append({"name": "brief-edited", "workspace_id": None, "content_hash": _hash_as(box, "brief-edited")})
    real = db.list_all
    reads: list[int] = []

    async def list_all(user_id):
        rows = await real(user_id)
        if not reads:
            db.rows[0]["content_hash"] = "uploaded"
        reads.append(1)
        return rows

    monkeypatch.setattr(kept_edits, "list_all_user_skills", list_all)
    stats = _adopt(box)
    assert stats.adopted == ["brief-edited-2"] and not stats.duplicates
    assert not _aside(box)


@pytest.mark.parametrize("code", ["missing", None])
def test_a_folder_not_downloaded_is_never_removed(box, db, monkeypatch, code):  # noqa: F811
    """``missing`` is only ever a folder confirmed absent; whatever said so,
    nothing is removed on its word."""
    _set_aside(box)

    async def fail(sandbox, folder, **kw):
        raise skill_sync.SkillSyncError("stat failed", code=code)

    monkeypatch.setattr(kept_edits, "download_folder", fail)
    stats = _adopt(box)
    assert not stats.adopted and not stats.duplicates and not db.rows
    assert _aside(box)[0].startswith(".adopting-")


def test_each_folder_is_settled_as_it_is_adopted(box, db, monkeypatch):  # noqa: F811
    """A run cut short by its timeout leaves the next one only the rest."""
    _set_aside(box, "brief")
    _set_aside(box, "memo")
    real = kept_edits.download_folder

    async def slow_second(sandbox, folder, **kw):
        if "memo" in folder:
            await asyncio.sleep(5)
        return await real(sandbox, folder, **kw)

    monkeypatch.setattr(kept_edits, "download_folder", slow_second)
    monkeypatch.setattr(kept_edits, "ADOPT_TIMEOUT_SECONDS", 0.5)
    assert _adopt(box) is None
    assert [r["name"] for r in db.rows] == ["brief-edited"]
    (left,) = _aside(box)
    assert left.startswith(".adopting-memo-")


class TestBeforeTeardown:
    def _run(self, box):  # noqa: F811
        asyncio.run(kept_edits.adopt_before_teardown(box.sandbox, "u-1"))

    def test_nothing_set_aside_adopts_nothing(self, box, db, monkeypatch):  # noqa: F811
        async def never(*a, **k):
            raise AssertionError("no adoption to run")

        monkeypatch.setattr(kept_edits, "adopt_kept_edits", never)
        self._run(box)

    def test_an_edit_is_adopted_first(self, box, db):  # noqa: F811
        _set_aside(box)
        self._run(box)
        assert [r["name"] for r in db.rows] == ["brief-edited"] and not _aside(box)

    def test_an_edit_left_on_the_computer_refuses(self, box, db):  # noqa: F811
        db.lock["busy"] = True
        _set_aside(box)
        with pytest.raises(kept_edits.KeptEditsPending):
            self._run(box)
        assert _aside(box)

    def test_a_tier_that_cannot_be_listed_refuses(self, box, db):  # noqa: F811
        """A zero lets the sandbox be destroyed, so an unreadable tier is
        never read as zero."""
        _set_aside(box)
        mode = box.shared.stat().st_mode
        box.shared.chmod(0o300)
        try:
            with pytest.raises(kept_edits.KeptEditsPending):
                self._run(box)
        finally:
            box.shared.chmod(mode)
        assert _aside(box)

    def test_a_count_that_cannot_be_read_refuses(self, box, db, monkeypatch):  # noqa: F811
        async def unreadable(sandbox):
            raise skill_sync.SkillSyncError("exec failed")

        monkeypatch.setattr(skill_sync, "count_kept_edits", unreadable)
        with pytest.raises(kept_edits.KeptEditsPending):
            self._run(box)


def test_the_name_is_cut_to_fit():
    name = "a" * 64
    first, second = kept_edits.candidate_names(name)[:2]
    assert first == "a" * 57 + "-edited" and len(second) == 64
    assert second.endswith("-edited-2")


def test_a_rename_touches_text_only():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("brief/SKILL.md", "---\r\ndescription: d\r\nname: brief\r\n---\r\n")
        zf.writestr("brief/ref.md", "see .agents/skills/brief/ref.md and brief")
        zf.writestr("brief/blob.bin", b"\xff.agents/skills/brief/")
    out = _files(renamed_archive(buf.getvalue(), old="brief", new="brief-edited"))
    assert out["SKILL.md"][0] == b"---\r\ndescription: d\r\nname: brief-edited\r\n---\r\n"
    assert out["ref.md"][0] == b"see .agents/skills/brief-edited/ref.md and brief"
    assert out["blob.bin"][0] == b"\xff.agents/skills/brief/"
