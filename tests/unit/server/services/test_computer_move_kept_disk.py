"""Going back to the sandbox an earlier move kept, by the scripts it runs there,
on a real folder: whatever that move left behind is on that disk alone, so
nothing here may remove it, cut short or not."""

import os
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.core.paths import SandboxLayout
from harness.core.sandbox import wsfiles_transfer_runtime
from src.server.services.computer_manager._kept_disk import clear_old_files, set_kept_folders
from src.server.services.persistence.runtime_call import TRANSFER_RUNTIME_SANDBOX_NAME
from tests.unit.sandbox_call_fakes import with_call_helpers

MODULE = "src.server.services.computer_manager._kept_disk"


class _Disk:
    """A shell on ``root``; ``cut`` ends a script at its nth ``mv``, before it
    or just after."""

    def __init__(self, root):
        self.root, self.cut = root, None

    async def exec(self, script, timeout=None):
        if self.cut:
            nth, when = self.cut
            run = {"before": "exit 1", "after": 'command mv "$@"; exit 1'}[when]
            script = f'n=0; mv() {{ n=$((n+1)); if [ $n = {nth} ]; then {run}; fi; command mv "$@"; }}\n{script}'
        done = subprocess.run(["sh", "-c", script], capture_output=True, text=True)
        return SimpleNamespace(
            exit_code=done.returncode, stdout=done.stdout, stderr=done.stderr, stdout_truncated=False
        )

    def folder(self, name, **files):
        (self.root / name).mkdir(parents=True)
        for file, text in files.items():
            (self.root / name / file).write_text(text)

    def read(self, path):
        return (self.root / path).read_text()


async def _rename(disk, then, now, since="2026-12-30T10:00:00+00:00"):
    await set_kept_folders(disk, str(disk.root), then, now, since=since)


def _named(root):
    """What each folder in its place holds, by its name."""
    return {
        str(p.parent.relative_to(root)): p.read_text()
        for p in root.glob("*/only") if not p.is_relative_to(root / "_internal")
    }


THEN = {"w1": "alpha", "w2": "beta notes", "w3": "gone", "w4": "same"}
NOW = {"w1": "beta notes", "w2": "alpha", "w4": "same", "new": "loose"}
# What the owner made of the names before asking again.
LATER = {"w1": "gamma", "w2": "alpha", "w4": "loose", "new": "same"}


@pytest.mark.asyncio
@pytest.mark.parametrize("again", [NOW, LATER])
@pytest.mark.parametrize("when", ["before", "after"])
@pytest.mark.parametrize("nth", range(1, 8))
async def test_a_try_cut_short_anywhere_is_carried_on_with_every_file(tmp_path, nth, when, again):
    disk = _Disk(tmp_path)
    for name, holds in {
        "alpha": "1", "beta notes": "2", "gone": "3", "same": "4",
        # In no backup, and under a name some workspace has by now.
        "loose": "loose", "gamma": "gamma",
    }.items():
        disk.folder(name, only=holds)
    disk.cut = (nth, when)
    try:
        await _rename(disk, THEN, NOW)
        assert nth == 7, "the last goes past the end, to a try that failed after this"
        disk.folder("loose", only="laid by that try")
    except RuntimeError:
        assert nth < 7
    disk.cut = None
    for _ in range(2):
        await _rename(disk, THEN, again)
        in_place = _named(tmp_path)
        for ws, holds in {"w1": "1", "w2": "2", "w4": "4"}.items():
            assert in_place[again[ws]] == holds
        # A new one has what an earlier try laid for it, and no one else's.
        assert in_place.get(again["new"]) == ("laid by that try" if nth == 7 else None)
        assert "3" not in in_place.values() and "loose" not in in_place.values()
        held = sorted(p.read_text() for p in tmp_path.rglob("only"))
        assert held == sorted([*"1234", "loose", "gamma", *["laid by that try"] * (nth == 7)])


@pytest.fixture
def laid(tmp_path):
    """One workspace's folder on a kept disk, listed by the script a real
    sandbox runs, and cleared against ``backed_up``."""
    disk = _Disk(tmp_path)
    layout = SandboxLayout.for_root(str(tmp_path)).for_workspace("w")
    script = tmp_path / "_internal/src" / TRANSFER_RUNTIME_SANDBOX_NAME
    script.parent.mkdir(parents=True)
    script.write_text(Path(wsfiles_transfer_runtime.__file__).read_text())
    sandbox = with_call_helpers(SimpleNamespace(runtime=disk, working_dir=str(tmp_path)))

    async def call(func, *args, timeout=None, **_):
        return await func(*args)

    sandbox._runtime_call = call

    async def clear(backed_up, keep=(), **kwargs):
        rows = {p: {"kind": "file", "file_size": 0, **row} for p, row in backed_up.items()}
        with patch(f"{MODULE}.get_file_metadata_for_sync", AsyncMock(return_value=rows)):
            await clear_old_files(sandbox, layout, "w", set(keep), **kwargs)

    disk.clear = clear
    return disk


@pytest.mark.asyncio
async def test_what_was_left_behind_stands_beside_the_older_copy(laid, tmp_path):
    laid.folder("w", **{"big.bin": "newest", "big.bin.kept": "earlier", "stray": "x", "alone.db": "y"})
    laid.folder("w/.git", HEAD="full history")
    await laid.clear({"big.bin": {}, ".git/HEAD": {}}, {"big.bin", ".git", "alone.db"})
    # Out of the way of what the backup lays, and the rest as it was.
    assert not (tmp_path / "w/big.bin").exists() and not (tmp_path / "w/.git").exists()
    assert laid.read("w/big.bin.kept.1") == "newest" and laid.read("w/big.bin.kept") == "earlier"
    assert laid.read("w/.git.kept/HEAD") == "full history"
    assert laid.read("w/alone.db") == "y" and not (tmp_path / "w/stray").exists()


@pytest.mark.asyncio
async def test_what_was_left_behind_takes_no_name_the_backup_is_about_to_lay(laid, tmp_path):
    laid.folder("w", **{"x.db": "only copy"})
    await laid.clear({"x.db": {}, "x.db.kept": {}}, {"x.db"})
    assert laid.read("w/x.db.kept.1") == "only copy" and not (tmp_path / "w/x.db.kept").exists()


@pytest.mark.asyncio
async def test_nor_a_longer_one_past_what_stands_on_the_disk(laid, tmp_path):
    laid.folder("w", **{"x.db": "only copy", "x.db.kept": "earlier"})
    await laid.clear({"x.db": {}, "x.db.kept.1": {}}, {"x.db"})
    assert laid.read("w/x.db.kept") == "earlier" and laid.read("w/x.db.kept.1.1") == "only copy"


@pytest.mark.asyncio
async def test_a_disk_the_move_never_read_keeps_all_the_backup_may_not_have(laid, tmp_path):
    """One grown past what a backup takes is older than the backup and not in it."""
    laid.folder("w", old="same", edited="newer", added="only here", grown="too large to back up")
    for name, at in {"old": 50, "edited": 150, "added": 20, "grown": 50}.items():
        os.utime(tmp_path / "w" / name, (at, at))
    await laid.clear(
        {"old": {"file_size": 4}, "edited": {"file_size": 5}, "grown": {"file_size": 3}},
        unread_since=100,
    )
    assert laid.read("w/edited.kept") == "newer" and not (tmp_path / "w/edited").exists()
    assert laid.read("w/grown.kept") == "too large to back up"
    assert laid.read("w/added") == "only here" and laid.read("w/old") == "same"


@pytest.mark.asyncio
async def test_what_the_agent_wrote_since_comes_back_too(laid, tmp_path):
    """The pass that lays evicted results and scratchpads stops at its marker,
    and leaves alone what it finds: either would let the older one stand, and
    the next backup take it for the newest."""
    laid.folder("w/.agents/large_tool_results", **{".restored": "", "old.txt": "stale"})
    laid.folder("w/.agents/large_tool_results/.restored.d", one=".agents/scratchpad/t/plan.md\0")
    laid.folder("w/.agents/scratchpad/t", **{"plan.md": "before the move"})
    await laid.clear({
        ".agents/large_tool_results/old.txt": {}, ".agents/large_tool_results/since.txt": {},
        ".agents/scratchpad/t/plan.md": {},
    })
    assert not [p for p in (tmp_path / "w").rglob("*") if p.is_file()]
    assert not (tmp_path / "w/.agents/large_tool_results/.restored.d").exists()


@pytest.mark.asyncio
async def test_a_name_that_is_another_kind_now_makes_way(laid, tmp_path):
    laid.folder("w", notes="a file once")
    laid.folder("w/report/node_modules", dep="skipped by the backup")
    laid.folder("w/deleted/deeper", gone="x")
    (tmp_path / "w/link").symlink_to("notes")
    await laid.clear({"notes": {"kind": "dir"}, "notes/a.md": {}, "report": {}})
    assert not (tmp_path / "w/notes").exists() and not (tmp_path / "w/link").is_symlink()
    assert not (tmp_path / "w/report").exists() and not (tmp_path / "w/deleted").exists()
    assert laid.read("w/report.kept/node_modules/dep") == "skipped by the backup"


@pytest.mark.asyncio
async def test_the_history_of_a_project_deleted_since_goes_with_it(laid, tmp_path):
    laid.folder("w/dropped/.git/refs", main="old")
    laid.folder("w/agreed/.git/refs", main="too large to back up")
    laid.folder("w/agreed/.git/empty")
    await laid.clear({"agreed/a.py": {}}, {"agreed/.git"})
    assert not (tmp_path / "w/dropped").exists()
    assert laid.read("w/agreed/.git/refs/main") == "too large to back up"
    assert (tmp_path / "w/agreed/.git/empty").is_dir()


@pytest.mark.asyncio
async def test_a_history_on_a_disk_the_move_never_read_stays(laid, tmp_path):
    laid.folder("w/new/.git", HEAD="only here")
    await laid.clear({"a.md": {}}, unread_since=100)
    assert laid.read("w/new/.git/HEAD") == "only here"


@pytest.mark.asyncio
async def test_a_folder_left_behind_keeps_what_is_in_it(laid, tmp_path):
    """The report names one it could not read by the folder alone."""
    laid.folder("w/alone/deeper", only="1")
    laid.folder("w/alone/project/.git", HEAD="2")
    laid.folder("w/alone/empty")
    laid.folder("w/older/deeper", only="newest", other="3")
    laid.folder("w/closed", only="4")
    (tmp_path / "w/closed").chmod(0)
    # The backup holds some of two from before they could not be read.
    rows = {"older/deeper/only": {}, "closed/only": {}}
    await laid.clear(rows, {"alone", "older", "closed"})
    assert laid.read("w/alone/deeper/only") == "1" and laid.read("w/alone/project/.git/HEAD") == "2"
    assert (tmp_path / "w/alone/empty").is_dir()
    # Out of the way of what the backup lays, which could not go in a closed one.
    assert not (tmp_path / "w/older").exists() and not (tmp_path / "w/closed").exists()
    assert laid.read("w/older.kept/deeper/only") == "newest"
    assert laid.read("w/older.kept/deeper/other") == "3"
    (tmp_path / "w/closed.kept").chmod(0o700)
    assert laid.read("w/closed.kept/only") == "4"


@pytest.mark.asyncio
async def test_a_second_try_keeps_what_the_first_moved_out_of_the_way(laid, tmp_path):
    """The backup has a file now where the folder of one left behind was."""
    laid.folder("w/report/data", **{"large.bin": "only copy"})
    for _ in range(2):
        await laid.clear({"report": {}}, {"report/data/large.bin"})
        assert not (tmp_path / "w/report").exists()
        assert laid.read("w/report.kept/data/large.bin") == "only copy"
