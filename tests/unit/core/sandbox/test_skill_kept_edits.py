"""A delivered skill keeps its scripts' executable bit, the organization's
arrive read-only, and an edit to one a delivery replaces or removes is set
aside in the shared tier for the server to adopt.

The sandbox script runs for real: the command the host builds is executed by
a subprocess against temp dirs, so the flock, the ledger and the JSON
contract are under test, not only the decisions.
"""

from __future__ import annotations

import asyncio
import errno
import hashlib
import io
import json
import os
import stat
import subprocess
import time
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from harness.core.paths import SandboxLayout
from harness.core.sandbox import SkillDelivery, _skill_sync_script, skill_delivery, skill_sync
from src.server.services.user_skills.validate import (
    _canonical_zip,
    archive_entries,
    safe_extract_archive,
    validate_skill_archive,
    zip_entry,
)
from tests.unit.sandbox_call_fakes import FakeSandboxCalls

_ENTRY = {"owner": "platform", "sourceType": "platform"}
_ROOT = os.geteuid() == 0


class _ShellRuntime:
    async def upload_file(self, content: bytes, dest_path: str):
        path = Path(dest_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)

    async def exec(self, command: str, *args, env=None, **kwargs):
        proc = subprocess.run(
            command,
            shell=True,
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, **(env or {})},
        )
        return SimpleNamespace(stdout=proc.stdout, stderr=proc.stderr, exit_code=proc.returncode)


class _FakeSandbox(FakeSandboxCalls):
    def __init__(self, working_dir: str) -> None:
        self.working_dir = working_dir
        self._work_dir = working_dir
        self.layout = SandboxLayout(working_dir)
        self.runtime = _ShellRuntime()

    async def _runtime_call(self, fn, *args, retry_policy=None, **kwargs):
        return await fn(*args, **kwargs)

    async def adownload_file_bytes_capped(self, path, cap):
        return Path(path).read_bytes()


@pytest.fixture
def box(tmp_path):
    layout = SandboxLayout(str(tmp_path))
    shared = Path(layout.skills)
    ws = Path(layout.for_workspace("acme-ab12").skills)
    shared.mkdir(parents=True)
    ws.mkdir(parents=True)
    yield SimpleNamespace(
        sandbox=_FakeSandbox(str(tmp_path)),
        shared=shared,
        ws=ws,
        leftovers=Path(layout.join(SandboxLayout.LEFTOVERS_DIR)),
    )
    # A test that leaves a read-only tree must not leave pytest unable to
    # clean its temp dir.
    for d, dirs, _ in os.walk(tmp_path):
        for name in dirs:
            p = os.path.join(d, name)
            if not os.path.islink(p):
                os.chmod(p, 0o755)


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.lstat().st_mode)


def _zip(entries: dict[str, tuple[bytes, int]], *, system: int = 3) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, (data, mode) in entries.items():
            info = zipfile.ZipInfo(name)
            info.create_system = system
            info.external_attr = (0o100000 | mode) << 16
            zf.writestr(info, data)
    return buf.getvalue()


_MD = b"---\nname: brief\ndescription: Write the brief.\n---\nRun scripts/run.sh\n"


def _install(
    box,
    version: dict[str, bytes],
    *,
    readonly=(),
    name="brief",
    baselines=None,
    incoming=None,
    staging=None,
    stage=True,
):
    """Deliver ``version`` (relpath to bytes; ``*.sh`` executable) at ``name``
    the way the asset sync does: staged, then the install script."""
    staging = staging or f"{box.shared}/.staging/sync-{os.urandom(4).hex()}"
    for rel, data in version.items() if stage else ():
        p = Path(staging) / name / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        if rel.endswith(".sh"):
            p.chmod(0o755)
    return asyncio.run(
        skill_sync.install_staged_skills(
            box.sandbox,
            staging,
            [name],
            {name: dict(_ENTRY, name=name)},
            readonly=readonly,
            baselines=baselines,
            incoming=incoming,
        )
    )


def _prune(box, names=("brief",), baselines=None):
    return asyncio.run(
        skill_sync.prune_delivered_skills(box.sandbox, list(names), baselines=baselines)
    )


def _ledger(box) -> dict:
    return json.loads((box.shared / "skills-lock.json").read_text())["skills"]


def _aside(box) -> list[str]:
    return sorted(p for p in os.listdir(box.shared) if p.startswith((".kept-", ".adopting-")))


def _litter(box) -> list[str]:
    return sorted(p for p in os.listdir(box.shared) if p.startswith((".trash-", ".keeping-")))


V1 = {"SKILL.md": _MD, "scripts/run.sh": b"#!/bin/sh\necho v1\n", "notes.md": b"one"}
V2 = {"SKILL.md": _MD, "scripts/run.sh": b"#!/bin/sh\necho v2\n", "notes.md": b"two"}


def _baseline(version: dict[str, bytes]) -> dict:
    """What a manifest says it delivered, as the host passes it."""
    return {
        "files": {rel: hashlib.sha256(data).hexdigest() for rel, data in version.items()},
        "executable": [rel for rel in version if rel.endswith(".sh")],
    }


# --------------------------------------------------------------------------
# The executable bit, end to end
# --------------------------------------------------------------------------


class TestExecutableBit:
    def test_a_skill_without_executables_zips_to_the_bytes_it_always_did(self):
        files = {"SKILL.md": _MD, "scripts/run.py": b"print(1)\n"}
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for rel in sorted(files):
                info = zipfile.ZipInfo(f"brief/{rel}", date_time=(1980, 1, 1, 0, 0, 0))
                info.external_attr = (0o100000 | 0o644) << 16
                info.compress_type = zipfile.ZIP_DEFLATED
                info.create_system = 3
                zf.writestr(info, files[rel])
        before = buf.getvalue()

        assert _canonical_zip("brief", files) == before
        upload = _zip({"SKILL.md": (_MD, 0o644), "scripts/run.py": (b"print(1)\n", 0o600)})
        assert validate_skill_archive(upload, upload=True).canonical_zip == before

    def test_the_bit_survives_upload_extraction_install_and_pull_up(self, box, tmp_path):
        upload = _zip({
            "brief/SKILL.md": (_MD, 0o644),
            "brief/scripts/run.sh": (b"#!/bin/sh\necho hi\n", 0o775),
            "brief/notes.md": (b"n", 0o664),
        })
        validated = validate_skill_archive(upload, upload=True)
        entries = {rel: x for rel, _, x in archive_entries(validated.canonical_zip)}
        assert entries == {"SKILL.md": False, "notes.md": False, "scripts/run.sh": True}

        # The host cache view the sync uploads from.
        view = tmp_path / "view"
        safe_extract_archive(validated.canonical_zip, view)
        assert _mode(view / "brief/scripts/run.sh") & 0o111
        assert not _mode(view / "brief/notes.md") & 0o111

        # The asset sync's upload and install, into the shared tier.
        skills = SkillDelivery(dir=str(view))
        manifest = asyncio.run(
            skill_delivery._compute_skills_module(box.sandbox, [str(view)], skills)
        )
        assert manifest["executable"] == ["brief/scripts/run.sh"]
        # The upload reads the modes from the manifest, not the disk again.
        (view / "brief/notes.md").chmod(0o755)
        asyncio.run(
            skill_delivery._upload_skills(
                box.sandbox, [str(view)], manifest=manifest,
                existing_lock={"other": _ENTRY}, skills=skills,
            )
        )
        assert _mode(box.shared / "brief/scripts/run.sh") == 0o755
        assert _mode(box.shared / "brief/notes.md") == 0o644
        ledger = _ledger(box)
        tree = asyncio.run(skill_sync.report(box.sandbox))["brief"]["treeHash"]
        assert ledger["brief"]["deliveredTreeHash"] == tree

        # Pulled back up, the folder zips to the same canonical archive.
        raw, _ = asyncio.run(
            skill_sync.download_tree(
                box.sandbox, "brief", max_files=64, max_file_bytes=1 << 20,
                max_total_bytes=8 << 20,
            )
        )
        assert validate_skill_archive(raw).content_hash == validated.content_hash

    def test_a_workspace_push_down_stages_the_bit(self, box):
        staged = Path(asyncio.run(
            skill_sync.stage_skill_files(
                box.sandbox,
                [("SKILL.md", _MD, False), ("scripts/run.sh", b"x", True)],
                base=str(box.ws),
            )
        ))
        assert _mode(staged / "scripts/run.sh") == 0o755
        assert _mode(staged / "SKILL.md") == 0o644

    def test_a_chmod_alone_is_an_edit(self, box):
        _install(box, V1)
        before = asyncio.run(skill_sync.report(box.sandbox))["brief"]["treeHash"]
        (box.shared / "brief/notes.md").chmod(0o755)
        after = asyncio.run(skill_sync.report(box.sandbox))["brief"]["treeHash"]
        assert after != before
        # And the delivery keeps it, as any edit.
        _install(box, V2)
        assert len(_aside(box)) == 1
        assert _mode(box.shared / _aside(box)[0] / "notes.md") == 0o755

    def test_a_tree_without_executables_hashes_as_it_always_did(self):
        # The line format before the marker: rel NUL sha.
        assert _skill_sync_script.tree_line("a/b.md", "ff", False) == "a/b.md\x00ff"
        assert _skill_sync_script.tree_line("run.sh", "ff", True) == "run.sh\x00ff\x00x"

    def test_a_fat_zip_s_mode_bits_are_no_executable_bit(self):
        """Windows tools fill the high attribute word with 0777 on every file."""
        upload = _zip(
            {"brief/SKILL.md": (_MD, 0o777), "brief/notes.md": (b"n", 0o777)}, system=0
        )
        canonical = validate_skill_archive(upload, upload=True).canonical_zip
        assert {rel: x for rel, _, x in archive_entries(canonical)} == {
            "SKILL.md": False,
            "notes.md": False,
        }

    def test_one_zip_entry_shape_reads_back(self):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr(zip_entry("brief/SKILL.md", executable=False), _MD)
            zf.writestr(zip_entry("brief/run.sh", executable=True), b"x")
        assert {rel: x for rel, _, x in archive_entries(buf.getvalue())} == {
            "SKILL.md": False,
            "run.sh": True,
        }


# --------------------------------------------------------------------------
# The organization's skills arrive read-only
# --------------------------------------------------------------------------


class TestReadOnly:
    def test_files_dirs_and_scripts_land_read_only(self, box):
        _install(box, V1, readonly=["brief"])
        skill = box.shared / "brief"
        assert _mode(skill) == 0o555
        assert _mode(skill / "scripts") == 0o555
        assert _mode(skill / "SKILL.md") == 0o444
        assert _mode(skill / "scripts/run.sh") == 0o555

    @pytest.mark.skipif(_ROOT, reason="root writes through any mode")
    def test_a_write_fails_at_once(self, box):
        _install(box, V1, readonly=["brief"])
        with pytest.raises(PermissionError):
            (box.shared / "brief/notes.md").write_text("edit")
        with pytest.raises(PermissionError):
            (box.shared / "brief/new.md").write_text("new")

    def test_the_next_delivery_replaces_and_removes_it_leaving_no_trash(self, box):
        _install(box, V1, readonly=["brief"])
        _install(box, V2, readonly=["brief"])
        assert (box.shared / "brief/notes.md").read_bytes() == b"two"
        assert not _litter(box) and not _aside(box)

        assert _prune(box) == (["brief"], [])
        assert not (box.shared / "brief").exists()
        assert not _litter(box) and not _aside(box)

    def test_a_stale_read_only_trash_dir_is_swept(self, box):
        trash = box.shared / ".trash-brief-old"
        (trash / "scripts").mkdir(parents=True)
        (trash / "scripts/run.sh").write_bytes(b"x")
        (trash / "scripts").chmod(0o555)
        trash.chmod(0o555)
        old = time.time() - 7200
        os.utime(trash, (old, old))
        asyncio.run(skill_sync.report(box.sandbox))
        assert not trash.exists()

    @pytest.mark.skipif(_ROOT, reason="root deletes through any mode")
    def test_remove_path_raises_when_anything_survives(self, tmp_path):
        parent = tmp_path / "locked"
        (parent / "victim").mkdir(parents=True)
        (parent / "victim/f").write_bytes(b"x")
        parent.chmod(0o555)
        try:
            with pytest.raises(OSError):
                _skill_sync_script.remove_path(str(parent / "victim"))
        finally:
            parent.chmod(0o755)


# --------------------------------------------------------------------------
# An edit is never lost: the computer sets it aside
# --------------------------------------------------------------------------


def _edit(box, name="brief", data=b"my edit"):
    (box.shared / name / "notes.md").write_bytes(data)


class TestSetAside:
    def test_an_undrifted_skill_is_replaced_and_nothing_kept(self, box):
        _install(box, V1)
        _install(box, V2)
        assert (box.shared / "brief/notes.md").read_bytes() == b"two"
        assert not _aside(box) and not _litter(box)

    def test_an_edit_is_set_aside_whole_before_the_install(self, box):
        _install(box, V1)
        _edit(box)
        _, skipped = _install(box, V2)
        assert skipped == []
        (aside,) = _aside(box)
        assert aside.startswith(".kept-brief-")
        kept = box.shared / aside
        assert (kept / "notes.md").read_bytes() == b"my edit"
        assert _mode(kept / "scripts/run.sh") == 0o755
        assert (box.shared / "brief/notes.md").read_bytes() == b"two"
        # Hidden, so no tier reads it as a skill.
        assert aside not in asyncio.run(skill_sync.report(box.sandbox))

    def test_an_edit_equal_to_the_new_delivery_is_not_kept(self, box):
        _install(box, V1)
        _edit(box, data=b"two")
        (box.shared / "brief/scripts/run.sh").write_bytes(b"#!/bin/sh\necho v2\n")
        _install(box, V2)
        assert not _aside(box)
        assert (box.shared / "brief/notes.md").read_bytes() == b"two"

    def test_what_a_run_leaves_behind_is_no_edit(self, box):
        _install(box, V1)
        skill = box.shared / "brief"
        for rel in ("node_modules/x/index.js", ".venv/bin/python", "scripts/__pycache__/a.pyc"):
            (skill / rel).parent.mkdir(parents=True, exist_ok=True)
            (skill / rel).write_bytes(b"x")
        (skill / "node_modules/.bin").mkdir()
        (skill / "node_modules/.bin/tool").symlink_to("../x/index.js")
        (skill / ".DS_Store").write_bytes(b"d")
        _install(box, V2)
        assert not _aside(box)

    def test_with_no_baseline_an_edit_is_kept(self, box):
        _install(box, V1)
        ledger = json.loads((box.shared / "skills-lock.json").read_text())
        ledger["skills"]["brief"].pop("deliveredTreeHash")
        (box.shared / "skills-lock.json").write_text(json.dumps(ledger))
        # Unedited, but nothing says so: content that cannot be verified is
        # never destroyed.
        _install(box, V2)
        assert len(_aside(box)) == 1

    def test_with_no_baseline_a_folder_equal_to_the_delivery_is_not_kept(self, box):
        _install(box, V2)
        ledger = json.loads((box.shared / "skills-lock.json").read_text())
        ledger["skills"]["brief"].pop("deliveredTreeHash")
        (box.shared / "skills-lock.json").write_text(json.dumps(ledger))
        _install(box, V2)
        assert not _aside(box)

    def test_the_manifest_baseline_stands_in_for_the_ledger_s(self, box):
        _install(box, V1)
        ledger = json.loads((box.shared / "skills-lock.json").read_text())
        ledger["skills"]["brief"].pop("deliveredTreeHash")
        (box.shared / "skills-lock.json").write_text(json.dumps(ledger))
        _install(box, V2, baselines={"brief": _baseline(V1)})
        assert not _aside(box)
        # The install recorded what it delivered, for the next one.
        assert _ledger(box)["brief"]["deliveredTreeHash"]

        _edit(box)
        _install(box, V1, baselines={"brief": _baseline(V2)})
        assert len(_aside(box)) == 1

    def test_an_edited_read_only_skill_is_set_aside_and_removable(self, box):
        _install(box, V1, readonly=["brief"])
        (box.shared / "brief").chmod(0o755)
        (box.shared / "brief/notes.md").chmod(0o644)
        _edit(box)
        _install(box, V2, readonly=["brief"])
        (aside,) = _aside(box)
        assert (box.shared / aside / "notes.md").read_bytes() == b"my edit"
        (claimed,) = asyncio.run(skill_sync.claim_kept_edits(box.sandbox))
        settled = asyncio.run(skill_sync.settle_kept_edits(box.sandbox, remove=[claimed.dir]))
        assert settled.removed == [claimed.dir] and not settled.failed
        assert not _aside(box)

    def test_an_unclaimable_folder_blocks_no_delivery(self, box):
        """A ``.kept-`` folder whose name carries no skill is no obstacle."""
        (box.shared / ".kept-junk").mkdir()
        _install(box, V1)
        _edit(box)
        _install(box, V2)
        assert (box.shared / "brief/notes.md").read_bytes() == b"two"
        assert len(_aside(box)) == 2

    def test_the_scan_counts_what_is_aside(self, box):
        _install(box, V1)
        _edit(box)
        _install(box, V2)
        tier = asyncio.run(
            skill_sync.scan(box.sandbox, base=str(box.ws), shared=str(box.shared))
        )
        assert tier.kept == 1
        assert asyncio.run(skill_sync.scan(box.sandbox, base=str(box.ws), shared=None)).kept == 0


class TestReplay:
    """A retried install exec whose first attempt swapped the folder and lost
    its reply: an edit made in between is not what was delivered."""

    def test_the_host_s_record_is_what_a_replay_records(self, box):
        staging = f"{box.shared}/.staging/sync-replay"
        _install(box, V1, staging=staging, incoming={"brief": _baseline(V1)})
        delivered = _ledger(box)["brief"]["deliveredTreeHash"]
        # The record the host sends hashes as the computer hashed the delivery.
        assert delivered == _skill_sync_script.record_hash(_baseline(V1))

        _edit(box)
        _install(box, V1, staging=staging, stage=False, incoming={"brief": _baseline(V1)})
        assert _ledger(box)["brief"]["deliveredTreeHash"] == delivered

        _install(box, V2)
        (aside,) = _aside(box)
        assert (box.shared / aside / "notes.md").read_bytes() == b"my edit"

    def test_with_no_record_the_ledger_keeps_the_first_attempt_s(self, box):
        staging = f"{box.shared}/.staging/sync-replay"
        _install(box, V1, staging=staging)
        delivered = _ledger(box)["brief"]["deliveredTreeHash"]
        _edit(box)
        _install(box, V1, staging=staging, stage=False)
        assert _ledger(box)["brief"]["deliveredTreeHash"] == delivered
        _install(box, V2)
        assert len(_aside(box)) == 1

    def test_the_upload_sends_the_manifest_s_record(self):
        module = {
            "files": {"brief/SKILL.md": "a", "brief/run.sh": "b", "memo/SKILL.md": "c"},
            "executable": ["brief/run.sh"],
        }
        assert skill_delivery._skill_records(module) == {
            "brief": {"files": {"SKILL.md": "a", "run.sh": "b"}, "executable": ["run.sh"]},
            "memo": {"files": {"SKILL.md": "c"}, "executable": []},
        }

    def test_malformed_modes_give_no_baseline_and_never_raise(self):
        """The computer's manifest is any code's to write; a sync that raised
        on it would never write it again."""
        files = {"brief/SKILL.md": "a"}
        for executable in ([[]], [{}], "brief/run.sh", None):
            remote = {"modules": {"skills": {"files": files, "executable": executable}}}
            assert skill_delivery._manifest_baselines(remote, {}) == {}
        legacy = {"modules": {"skills": {"files": files}}}
        assert skill_delivery._manifest_baselines(legacy, {}) == {
            "brief": {"files": {"SKILL.md": "a"}, "executable": []}
        }


class TestDownload:
    def _download(self, box, capsys, name):
        _skill_sync_script.configure({
            "mode": "download", "base": str(box.shared), "name": name, "upload": True,
            "out": str(box.shared / ".staging/out.zip"),
            "maxFiles": 100, "maxFileBytes": 1 << 20, "maxTotalBytes": 1 << 20,
        })
        with pytest.raises(SystemExit):
            _skill_sync_script.run_download()
        return json.loads(capsys.readouterr().out)

    def test_only_an_absent_folder_is_missing(self, box, capsys):
        assert self._download(box, capsys, ".adopting-brief-x")["code"] == "missing"

    def test_a_folder_that_will_not_stat_is_not_missing(self, box, capsys, monkeypatch):
        """A caller deletes what holds a missing folder; one it cannot see
        is the computer failing to answer."""
        (box.shared / ".adopting-brief-x").mkdir()
        real_stat = os.stat

        def refuse(path, *a, **k):
            if str(path).endswith(".adopting-brief-x"):
                raise PermissionError(13, "Permission denied", path)
            return real_stat(path, *a, **k)

        monkeypatch.setattr(os, "stat", refuse)
        out = self._download(box, capsys, ".adopting-brief-x")
        assert "code" not in out and "unreadable" in out["error"]


class TestPrune:
    def test_an_edit_to_a_removed_skill_is_set_aside_and_its_entry_dropped(self, box):
        _install(box, V1)
        _edit(box)
        assert _prune(box) == (["brief"], [])
        assert not (box.shared / "brief").exists()
        (aside,) = _aside(box)
        assert (box.shared / aside / "notes.md").read_bytes() == b"my edit"
        assert "brief" not in _ledger(box)

    def test_a_removed_skill_s_entry_goes_with_it(self, box):
        _install(box, V1)
        assert _prune(box) == (["brief"], [])
        assert "brief" not in _ledger(box)
        assert not _aside(box) and not _litter(box)

    def test_an_entry_whose_folder_is_gone_is_dropped(self, box):
        _install(box, V1)
        (box.shared / "brief/scripts/run.sh").unlink()
        (box.shared / "brief/scripts").rmdir()
        for p in (box.shared / "brief").iterdir():
            p.unlink()
        (box.shared / "brief").rmdir()
        _prune(box)
        assert "brief" not in _ledger(box)

    def test_a_folder_that_cannot_go_is_held_with_its_entry(self, box, monkeypatch, capsys):
        """Run in process, so the rename can refuse as a busy mount would."""
        _install(box, V1)
        real_rename = os.rename

        def refuse(src, dst):
            if os.path.basename(src) == "brief":
                raise PermissionError(1, "Operation not permitted", src)
            return real_rename(src, dst)

        monkeypatch.setattr(os, "rename", refuse)
        _skill_sync_script.configure({"mode": "prune", "base": str(box.shared), "names": ["brief"]})
        _skill_sync_script.run_prune()
        out = json.loads(capsys.readouterr().out)
        assert (out["removed"], out["held"]) == ([], ["brief"])
        assert (box.shared / "brief/notes.md").read_bytes() == b"one"
        assert "brief" in _ledger(box)

    @pytest.mark.parametrize("edited", [True, False], ids=["edited", "unedited"])
    def test_a_folder_that_cannot_be_renamed_is_copied_whole_then_deleted(
        self, box, monkeypatch, capsys, edited
    ):
        """A folder in a read-only overlay layer refuses a rename (EXDEV)."""
        import errno

        _install(box, V1)
        if edited:
            _edit(box)
        real_rename = os.rename

        def exdev(src, dst):
            if os.path.basename(src) == "brief":
                raise OSError(errno.EXDEV, "Invalid cross-device link", src)
            return real_rename(src, dst)

        monkeypatch.setattr(os, "rename", exdev)
        _skill_sync_script.configure({"mode": "prune", "base": str(box.shared), "names": ["brief"]})
        _skill_sync_script.run_prune()
        out = json.loads(capsys.readouterr().out)
        assert (out["removed"], out["held"]) == (["brief"], [])
        assert not (box.shared / "brief").exists()
        assert not _litter(box)
        if edited:
            (aside,) = _aside(box)
            assert (box.shared / aside / "notes.md").read_bytes() == b"my edit"
            assert _mode(box.shared / aside / "scripts/run.sh") == 0o755
        else:
            assert not _aside(box)

    def test_a_held_prune_leaves_the_delivery_outstanding(self, box, monkeypatch):
        """The sync stamps a held name, so its next run prunes again."""
        stamped: dict = {"modules": {"skills": {"version": "v1"}}}
        skill_delivery.stamp_undelivered(stamped, {"brief"})
        mod = stamped["modules"]["skills"]
        assert mod["collisions"] == ["brief"] and mod["version"] != "v1"
        assert mod["base_version"] == "v1"

        async def held(*a, **k):
            return ["brief"]

        async def no_lock():
            return {"brief": dict(_ENTRY)}

        monkeypatch.setattr(box.sandbox, "_download_skills_lock", no_lock, raising=False)
        monkeypatch.setattr(box.sandbox, "_prune_remote_skills", held, raising=False)
        undelivered = asyncio.run(
            skill_delivery.deliver_skills(
                box.sandbox, [], module={}, remote_manifest=None, skills=SkillDelivery()
            )
        )
        assert undelivered == {"brief"}


class TestClaimAndSettle:
    def test_a_claim_survives_a_crash_and_is_taken_up_again(self, box):
        _install(box, V1)
        _edit(box)
        _install(box, V2)
        (first,) = asyncio.run(skill_sync.claim_kept_edits(box.sandbox))
        assert first.dir.startswith(".adopting-brief-") and first.name == "brief"
        # The adoption died before it created the skill or settled.
        (again,) = asyncio.run(skill_sync.claim_kept_edits(box.sandbox))
        assert again == first

    def test_a_leftover_moves_to_the_leftovers_folder(self, box):
        (box.shared / ".kept-junk").mkdir()
        (box.shared / ".kept-junk/notes.md").write_bytes(b"x")
        (claimed,) = asyncio.run(skill_sync.claim_kept_edits(box.sandbox))
        assert claimed.name == ""
        settled = asyncio.run(
            skill_sync.settle_kept_edits(box.sandbox, leftover={claimed.dir: "kept-skill-junk"})
        )
        assert settled.moved == {claimed.dir: str(box.leftovers / "kept-skill-junk")}
        assert (box.leftovers / "kept-skill-junk/notes.md").read_bytes() == b"x"
        assert not _aside(box)

    def test_settle_touches_only_set_aside_folders(self, box):
        _install(box, V1)
        settled = asyncio.run(
            skill_sync.settle_kept_edits(box.sandbox, remove=["brief", "../x"], leftover={"brief": "y"})
        )
        assert settled == skill_sync.Settled([], {}, [])
        assert (box.shared / "brief/SKILL.md").exists()


# --------------------------------------------------------------------------
# Run in process, so a test can step between the script's own calls
# --------------------------------------------------------------------------


def _here(capsys, args: dict) -> dict:
    _skill_sync_script.configure(args)
    try:
        _skill_sync_script.MODES[args["mode"]]()
    except SystemExit:
        pass
    return json.loads(capsys.readouterr().out.strip().splitlines()[-1])


def _install_here(box, capsys, version, staging, *, stage=True):
    for rel, data in version.items() if stage else ():
        p = Path(staging) / "brief" / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    return _here(capsys, {
        "mode": "install", "base": str(box.shared), "staging": staging, "names": ["brief"],
        "entries": {"brief": dict(_ENTRY, name="brief")}, "incoming": {"brief": _baseline(version)},
    })


class TestLateEdit:
    """A write by path that lands after the edit check read the folder and
    before the folder left its name goes with it; it is kept, not deleted."""

    @pytest.fixture
    def late(self, box, monkeypatch):
        real = _skill_sync_script.must_keep

        def check_then_write(name, entry, incoming, *path):
            kept = real(name, entry, incoming, *path)
            if not path:
                _edit(box)
            return kept

        monkeypatch.setattr(_skill_sync_script, "must_keep", check_then_write)

    def test_an_install_keeps_it(self, box, capsys, late):
        _install(box, V1)
        out = _install_here(box, capsys, V2, f"{box.shared}/.staging/sync-late")
        assert out["skipped"] == [] and out["kept"] == 1
        (aside,) = _aside(box)
        assert (box.shared / aside / "notes.md").read_bytes() == b"my edit"
        assert (box.shared / "brief/notes.md").read_bytes() == b"two"
        assert not _litter(box)

    def test_a_prune_keeps_it(self, box, capsys, late):
        _install(box, V1)
        out = _here(capsys, {"mode": "prune", "base": str(box.shared), "names": ["brief"]})
        assert out["removed"] == ["brief"] and out["kept"] == 1
        (aside,) = _aside(box)
        assert (box.shared / aside / "notes.md").read_bytes() == b"my edit"
        assert not _litter(box)


class TestUnkeptRetry:
    def test_a_retry_decides_an_unkept_edit_again(self, box, capsys, monkeypatch):
        """The first attempt could not set the edit aside and its reply was
        lost: the retry must not read the name as swapped."""
        _install(box, V1)
        _edit(box)
        staging = f"{box.shared}/.staging/sync-retry"
        real = _skill_sync_script.set_aside

        def disk_full(name, tag):
            raise OSError(errno.ENOSPC, "No space left on device")

        monkeypatch.setattr(_skill_sync_script, "set_aside", disk_full)
        assert _install_here(box, capsys, V2, staging)["skipped"] == ["brief"]
        assert _install_here(box, capsys, V2, staging, stage=False)["skipped"] == ["brief"]
        assert (box.shared / "brief/notes.md").read_bytes() == b"my edit"

        monkeypatch.setattr(_skill_sync_script, "set_aside", real)
        assert _install_here(box, capsys, V2, staging, stage=False)["skipped"] == []
        assert (box.shared / "brief/notes.md").read_bytes() == b"two"
        (aside,) = _aside(box)
        assert (box.shared / aside / "notes.md").read_bytes() == b"my edit"
        assert not Path(staging).exists()


class TestSettleAcrossFilesystems:
    @pytest.fixture
    def claimed(self, box, monkeypatch):
        (box.shared / ".kept-junk-1").mkdir()
        (box.shared / ".kept-junk-1/notes.md").write_bytes(b"x")
        (claimed,) = asyncio.run(skill_sync.claim_kept_edits(box.sandbox))
        real_rename = os.rename

        def exdev(src, dst):
            if os.path.basename(src) == claimed.dir:
                raise OSError(errno.EXDEV, "Invalid cross-device link", src)
            return real_rename(src, dst)

        monkeypatch.setattr(os, "rename", exdev)
        return claimed

    def _settle(self, box, capsys, claimed):
        return _here(capsys, {
            "mode": "settle", "base": str(box.shared), "leftover": {claimed.dir: "kept-skill-junk-1"},
            "leftovers": str(box.leftovers),
        })

    def test_a_copy_whose_source_would_not_go_is_finished_next_time(
        self, box, capsys, monkeypatch, claimed
    ):
        real_remove = _skill_sync_script.remove_path
        refusals = [PermissionError(errno.EACCES, "Permission denied")]

        def remove_once_refused(p):
            if refusals and os.path.basename(p) == claimed.dir:
                raise refusals.pop()
            return real_remove(p)

        monkeypatch.setattr(_skill_sync_script, "remove_path", remove_once_refused)
        assert self._settle(box, capsys, claimed)["failed"] == [claimed.dir]
        assert _aside(box) == [claimed.dir]

        out = self._settle(box, capsys, claimed)
        assert out["failed"] == [] and claimed.dir in out["moved"]
        assert not _aside(box)
        assert (box.leftovers / "kept-skill-junk-1/notes.md").read_bytes() == b"x"

    def test_another_folder_at_the_name_is_never_taken_for_the_copy(
        self, box, capsys, claimed
    ):
        (box.leftovers / "kept-skill-junk-1").mkdir(parents=True)
        (box.leftovers / "kept-skill-junk-1/notes.md").write_bytes(b"someone else's")
        assert self._settle(box, capsys, claimed)["failed"] == [claimed.dir]
        assert (box.shared / claimed.dir / "notes.md").read_bytes() == b"x"


    def test_a_file_the_projection_leaves_out_still_blocks_the_delete(
        self, box, capsys, monkeypatch, claimed
    ):
        """The copy is compared as a whole tree: a ``LICENSE.txt`` changed in
        the source after the copy keeps the source."""
        real_remove = _skill_sync_script.remove_path
        refusals = [PermissionError(errno.EACCES, "Permission denied")]

        def remove_once_refused(p):
            if refusals and os.path.basename(p) == claimed.dir:
                raise refusals.pop()
            return real_remove(p)

        (box.shared / claimed.dir / "LICENSE.txt").write_bytes(b"v1")
        monkeypatch.setattr(_skill_sync_script, "remove_path", remove_once_refused)
        assert self._settle(box, capsys, claimed)["failed"] == [claimed.dir]
        (box.shared / claimed.dir / "LICENSE.txt").write_bytes(b"v2")

        assert self._settle(box, capsys, claimed)["failed"] == [claimed.dir]
        assert (box.shared / claimed.dir / "LICENSE.txt").read_bytes() == b"v2"


class TestPendingCount:
    def test_the_count_is_taken_under_the_flock_or_not_at_all(self, box, capsys, monkeypatch):
        """A claim renames under the flock, and a listing racing a rename may
        see neither name: a count that cannot wait it out is an error."""
        (box.shared / ".kept-brief-1").mkdir()
        _skill_sync_script.configure({"mode": "pending", "base": str(box.shared)})
        holder = _skill_sync_script.acquire_flock()
        clock = iter(range(0, 1000, 5))
        monkeypatch.setattr(
            _skill_sync_script, "time", SimpleNamespace(time=lambda: next(clock), sleep=lambda s: None)
        )
        try:
            out = _here(capsys, {"mode": "pending", "base": str(box.shared)})
        finally:
            _skill_sync_script.release(holder)
        assert out["status"] == "error" and "kept" not in out
        assert asyncio.run(skill_sync.count_kept_edits(box.sandbox)) == 1

    def test_a_tier_behind_an_unsearchable_folder_is_no_zero(self, box, capsys, tmp_path):
        """lexists reads EACCES as absent; only a missing folder counts 0."""
        shut = tmp_path / "shut"
        (shut / "skills").mkdir(parents=True)
        shut.chmod(0o000)
        try:
            out = _here(capsys, {"mode": "pending", "base": str(shut / "skills")})
        finally:
            shut.chmod(0o755)
        if os.geteuid() != 0:
            assert out["status"] == "error"
        assert _here(capsys, {"mode": "pending", "base": str(tmp_path / "absent")})["kept"] == 0
