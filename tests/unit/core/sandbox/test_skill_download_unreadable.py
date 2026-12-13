"""A skill folder holding something its user cannot read is refused whole.

``os.walk`` skips a folder it cannot list unless told, so a readable
SKILL.md beside one would otherwise hash as the whole tree and zip as a
complete, valid skill: an upload published without the folder, a pull-up
stored without it. These run the sandbox script itself over a real tree.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from harness.core.sandbox import skill_sync

pytestmark = pytest.mark.skipif(
    os.geteuid() == 0, reason="root reads whatever the permission bits say"
)


def _download(tmp_path: Path, *, upload: bool) -> tuple[dict, Path]:
    out = tmp_path / "shared" / ".staging" / "download-1.zip"
    args = {
        "lockVersion": 1,
        "managedSourceType": "managed",
        "orphanTtl": 3600,
        "internal": str(tmp_path / "internal"),
        "mode": "download",
        "base": str(tmp_path / "skills"),
        "name": "demo",
        "out": str(out),
        "maxFiles": 100,
        "maxFileBytes": 1 << 20,
        "maxTotalBytes": 1 << 22,
        "upload": upload,
    }
    script = skill_sync._SCRIPT.replace("__ARGS_ENV__", repr("ARGS")).replace(
        "__ARGS_FILE_ENV__", repr("ARGS_FILE")
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", script],
        env={"ARGS": json.dumps(args)},
        capture_output=True,
        text=True,
        check=False,
    )
    return json.loads(done.stdout.strip().splitlines()[-1]), out


@pytest.fixture
def tree(tmp_path):
    skill = tmp_path / "skills" / "demo"
    (skill / "refs").mkdir(parents=True)
    (skill / "SKILL.md").write_text("---\nname: demo\ndescription: d\n---\n")
    (skill / "refs" / "notes.md").write_text("notes")
    locked: list[Path] = []
    yield skill, locked
    for p in locked:
        if p.exists():
            p.chmod(0o700)


@pytest.mark.parametrize("upload", [True, False], ids=["upload", "pull-up"])
def test_a_folder_that_cannot_be_listed_refuses_the_whole_read(tmp_path, tree, upload):
    skill, locked = tree
    (skill / "refs").chmod(0)
    locked.append(skill / "refs")

    result, out = _download(tmp_path, upload=upload)

    assert (result["status"], result["code"]) == ("error", "unreadable")
    assert "unreadable directory: refs" in result["error"]
    assert not out.exists()


@pytest.mark.parametrize("upload", [True, False], ids=["upload", "pull-up"])
def test_a_file_that_cannot_be_read_refuses_and_leaves_no_archive(tmp_path, tree, upload):
    skill, locked = tree
    (skill / "refs" / "notes.md").chmod(0)
    locked.append(skill / "refs" / "notes.md")

    result, out = _download(tmp_path, upload=upload)

    assert (result["status"], result["code"]) == ("error", "unreadable")
    assert "unreadable file: refs/notes.md" in result["error"]
    assert not out.exists()


def test_a_readable_tree_still_downloads_whole(tmp_path, tree):
    result, out = _download(tmp_path, upload=True)

    assert result["status"] == "ok"
    assert out.exists()


def test_the_report_reads_a_folder_that_cannot_be_listed_as_unsyncable(tree):
    """Else its hash matches the synced one and the folder is never news."""
    from tests.unit.core.sandbox.test_skill_projection_parity import _sandbox_tree_state

    skill, locked = tree
    tree_state = _sandbox_tree_state()
    whole, _, _ = tree_state(str(skill), {})
    (skill / "refs").chmod(0)
    locked.append(skill / "refs")

    tree_hash, _, special = tree_state(str(skill), {})

    assert special == "unreadable directory: refs"
    assert tree_hash != whole


def _sandbox_delete_in_place(os_module):
    """``delete_in_place`` and its helpers out of the script, over ``os_module``."""
    import ast
    import shutil
    import stat

    module = ast.parse(skill_sync._SCRIPT)
    wanted = {"delete_in_place", "remove_path", "open_up"}
    fns = [n for n in module.body if isinstance(n, ast.FunctionDef) and n.name in wanted]
    ns: dict = {"os": os_module, "stat": stat, "shutil": shutil, "DELETING": ".deleting-"}
    exec(compile(ast.Module(body=fns, type_ignores=[]), "<skill_sync>", "exec"), ns)
    return ns["delete_in_place"]


class _SkillMdStays:
    """``os`` with an unlink that refuses SKILL.md, as an immutable file does."""

    def __getattr__(self, name):
        return getattr(os, name)

    @staticmethod
    def unlink(path, *args, **kwargs):
        if os.path.basename(path) == "SKILL.md":
            raise PermissionError(1, "Operation not permitted", path)
        return os.unlink(path, *args, **kwargs)


def test_a_delete_in_place_whose_skill_md_stays_deletes_nothing_else(tree):
    """Taking the rest would leave a SKILL.md over part of its files, which
    the next pass reads as an edit and pulls up over the row."""
    skill, _ = tree

    _sandbox_delete_in_place(_SkillMdStays())(str(skill))

    assert (skill / "SKILL.md").exists()
    assert (skill / "refs" / "notes.md").read_text() == "notes"
    assert not (skill.parent / ".deleting-demo").exists()


def test_a_read_only_skill_folder_is_still_deleted_in_place(tree):
    skill, locked = tree
    skill.chmod(0o500)
    locked.append(skill)

    _sandbox_delete_in_place(os)(str(skill))

    assert not skill.exists()
    assert not (skill.parent / ".deleting-demo").exists()
