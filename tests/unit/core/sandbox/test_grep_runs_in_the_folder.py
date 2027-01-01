"""The agent's Grep, run as the sandbox runs it: rg in the turn's folder,
which is where it matches a ``glob`` filter from, whatever path it searches,
except in the computer root's ``.agents``, whose files it matches from the
root."""

import logging
import os
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from harness.core.paths import grep_working_dir
from harness.core.path_fold import resolve_agent_path
from harness.core.sandbox import files
from harness.core.sandbox.providers._output_cap import CappedOutput
from harness.core.sandbox.runtime import READ_OUTPUT_CAP, ExecResult
from tests.unit.sandbox_call_fakes import with_call_helpers


async def agrep_content(*args, **kwargs) -> list:
    """The entries of a grep that came back whole."""
    found = await files.agrep_content(*args, **kwargs)
    assert found.cut_after is None
    return found.entries


class _LocalRuntime:
    """Runs a command from the runtime's own working directory, the computer
    root, finding ``rg`` in ``bin_dir`` first when one is given. Its errors
    land in the output, as the sandbox's exec folds them in, held to ``cap``
    as a provider's exec holds it; ``printed`` is all it printed."""

    def __init__(
        self, root: Path, bin_dir: Path | None = None, cap: int = READ_OUTPUT_CAP
    ) -> None:
        self.root = root
        self.cap = cap
        self.printed = ""
        self._env = None
        if bin_dir is not None:
            self._env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}

    async def exec_read(self, command: str, timeout: int = 60):
        done = subprocess.run(
            ["/bin/sh", "-c", command],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            cwd=self.root,
            env=self._env,
        )
        self.printed = done.stdout
        output = CappedOutput(self.cap)
        output.add(done.stdout.encode())
        return ExecResult(
            stdout=output.text(),
            stderr="",
            exit_code=done.returncode,
            stdout_truncated=output.over,
        )

    def exec_deadline_s(self, timeout: float) -> float:
        return 2 * timeout + 60


def _sandbox(runtime: _LocalRuntime, folder: Path) -> SimpleNamespace:
    async def _call(fn, *args, retry_policy=None, total_timeout=None, **kwargs):
        return await fn(*args, **kwargs)

    def _normalize_search_path(path: str) -> str:
        if path == ".":
            return str(folder)
        return path if path.startswith("/") else f"{folder}/{path}"

    return with_call_helpers(SimpleNamespace(
        _wait_ready=AsyncMock(),
        config=SimpleNamespace(
            filesystem=SimpleNamespace(enable_path_validation=False)
        ),
        _work_dir=str(runtime.root),
        _normalize_search_path=_normalize_search_path,
        runtime=runtime,
        _runtime_call=_call,
    ))


def _bin_with_rg(tmp_path: Path, script: str) -> Path:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "rg").write_text(f"#!/bin/sh\n{script}\n")
    (bin_dir / "rg").chmod(0o755)
    return bin_dir


@pytest.mark.asyncio
async def test_rg_runs_in_the_turns_folder(tmp_path):
    """An ``rg`` that prints where it runs prints the folder, not the root
    the runtime starts in."""
    bin_dir = _bin_with_rg(tmp_path, "pwd")
    root = tmp_path / "root"
    folder = root / "Home"
    folder.mkdir(parents=True)

    sandbox = _sandbox(_LocalRuntime(root, bin_dir), folder)

    assert await agrep_content(sandbox, "x", str(root)) == [str(folder)]


@pytest.mark.parametrize(
    ("searched", "runs_in"),
    [
        (".agents", "root"),
        (".agents/skills", "root"),
        (".agents/tmp", "root"),
        (".agents/user/channels", "root"),
        (".agents/user/memory", "root"),
        (".agents/workflows", "root"),
        ("Home/data", "folder"),
        # The folder's own file under a computer-tier name is the folder's.
        ("Home/.agents/tmp", "folder"),
        ("Other", "folder"),
        ("", "folder"),
    ],
)
@pytest.mark.asyncio
async def test_rg_runs_from_the_root_in_its_agents(tmp_path, searched, runs_in):
    """Grep prints a computer-tier file as ``/.agents/...``, spelled from the
    root, so rg runs there for the root's ``.agents`` and anything in it; a
    sibling's folder, the root itself and the folder's own files keep the
    folder."""
    bin_dir = _bin_with_rg(tmp_path, "pwd")
    root = tmp_path / "root"
    folder = root / "Home"
    path = root / searched if searched else root
    for directory in (folder, path):
        directory.mkdir(parents=True, exist_ok=True)

    sandbox = _sandbox(_LocalRuntime(root, bin_dir), folder)

    expected = root if runs_in == "root" else folder
    assert await agrep_content(sandbox, "x", str(path)) == [str(expected)]


@pytest.mark.parametrize(
    ("path", "runs_in"),
    [
        ("/r/.agents", "/r"),
        ("/r/.agents/", "/r"),
        ("/r/.agents/skills", "/r"),
        ("/r/.agents/user/memory/a.md", "/r"),
        ("/r/Home/.agents/memory", "/r/Home"),
        ("/r/Home", "/r/Home"),
        ("/r/Research", "/r/Home"),
        ("/r", "/r/Home"),
        ("/r/.agentsx", "/r/Home"),
        ("/r/x/.agents", "/r/Home"),
    ],
)
def test_the_root_runs_only_its_own_agents(path, runs_in):
    """The root's ``.agents`` and what is below it run from the root; the
    root itself, a name that only starts like it, and any other folder's
    ``.agents`` keep the folder."""
    assert grep_working_dir(path, folder="/r/Home", root="/r/") == runs_in


@pytest.mark.asyncio
async def test_rg_runs_in_the_folder_it_is_handed(tmp_path):
    """A caller pinned to a folder hands it over, and rg runs there rather
    than in the sandbox's own, so the two match a filter from one place."""
    bin_dir = _bin_with_rg(tmp_path, "pwd")
    root = tmp_path / "root"
    pinned = root / "Research"
    for directory in (root / "Home", pinned):
        directory.mkdir(parents=True)

    sandbox = _sandbox(_LocalRuntime(root, bin_dir), root / "Home")

    assert await agrep_content(sandbox, "x", str(root), folder=str(pinned)) == [
        str(pinned)
    ]


@pytest.mark.parametrize(
    ("output_mode", "as_found"),
    [
        pytest.param("files_with_matches", lambda hit: hit, id="files"),
        pytest.param("count", lambda hit: (hit, 1), id="count"),
    ],
)
@pytest.mark.asyncio
async def test_a_missing_folder_is_never_a_hit(
    tmp_path, monkeypatch, output_mode, as_found
):
    """A folder gone mid-move leaves rg in the runtime's own directory, and
    the shell's complaint, which the exec folds into the output, is never
    read as a matching file; the server hears of it instead."""
    bin_dir = _bin_with_rg(
        tmp_path,
        'case "$1" in -c) echo "$(pwd)/a.txt:1" ;; *) echo "$(pwd)/a.txt" ;; esac',
    )
    root = tmp_path / "root"
    (root / "data").mkdir(parents=True)
    logger = Mock()
    monkeypatch.setattr(files, "logger", logger)

    sandbox = _sandbox(_LocalRuntime(root, bin_dir), root / "Gone")
    found = await agrep_content(sandbox, "x", str(root / "data"), output_mode)

    assert found == [as_found(f"{root}/a.txt")]
    logger.warning.assert_called_once()


@pytest.mark.skipif(shutil.which("rg") is None, reason="needs ripgrep")
@pytest.mark.asyncio
async def test_a_filter_matches_from_the_folder(tmp_path):
    """``reports/*.json`` and ``/reports/*.json`` match the folder's
    ``reports`` from the folder or from the root above it, and a path
    outside the folder is matched whole, as Grep prints it."""
    root = tmp_path / "root"
    folder = root / "Home"
    for rel in ("Home/reports/a.json", "Home/top.json", "data/d.json"):
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        (root / rel).write_text("x\n")
    sandbox = _sandbox(_LocalRuntime(root), folder)

    async def grep(glob: str, path: str = ".") -> list[str]:
        return sorted(await agrep_content(sandbox, "x", path, glob=glob))

    report = str(folder / "reports" / "a.json")
    assert await grep("reports/*.json") == [report]
    assert await grep("/reports/*.json") == [report]
    assert await grep("Home/reports/*.json") == []
    assert await grep("reports/*.json", str(root)) == [report]
    assert await grep("data/*.json", str(root)) == []
    assert await grep("**/data/*.json", str(root)) == [str(root / "data" / "d.json")]


@pytest.mark.skipif(shutil.which("rg") is None, reason="needs ripgrep")
@pytest.mark.asyncio
async def test_a_filter_matches_a_computer_tier_file_as_grep_prints_it(tmp_path):
    """``.agents/tmp/*.csv`` and ``/.agents/tmp/*.csv`` match the computer's
    ``.agents/tmp``, and ``.agents/user/channels/*`` a folder of the user tier
    no route serves, which the file mount reaches through a link."""
    root = tmp_path / "root"
    folder = root / "Home"
    mount = tmp_path / "mnt" / "user"
    for directory in (folder, root / ".agents" / "tmp", mount / "channels"):
        directory.mkdir(parents=True)
    (root / ".agents" / "tmp" / "x.csv").write_text("x\n")
    (mount / "channels" / "c.md").write_text("x\n")
    (root / ".agents" / "user").symlink_to(mount)
    sandbox = _sandbox(_LocalRuntime(root), folder)

    async def grep(glob: str, path: str) -> list[str]:
        searched = resolve_agent_path(
            path, workspace=str(folder), root=str(root), allowed=[str(root)]
        )
        return sorted(await agrep_content(sandbox, "x", searched, glob=glob))

    scratch = str(root / ".agents" / "tmp" / "x.csv")
    assert await grep(".agents/tmp/*.csv", ".agents/tmp") == [scratch]
    assert await grep("/.agents/tmp/*.csv", ".agents/tmp") == [scratch]
    assert await grep(".agents/user/channels/*", ".agents/user") == [
        str(root / ".agents" / "user" / "channels" / "c.md")
    ]


def _hay(folder: Path, lines: int) -> Path:
    """A file of ``lines`` lines that each match ``needle``."""
    folder.mkdir(parents=True)
    hay = folder / "hay.txt"
    hay.write_text("".join(f"needle {i:06d} {'z' * 60}\n" for i in range(lines)))
    return hay


@pytest.mark.skipif(shutil.which("rg") is None, reason="needs ripgrep")
@pytest.mark.asyncio
@pytest.mark.parametrize("output_mode", ["content", "files_with_matches", "count"])
async def test_output_past_the_read_cap_keeps_only_whole_entries(tmp_path, output_mode):
    """rg's JSON event or line the cap cut through, and the notice after it,
    are never read as matches; what comes before them stands, and the cut
    says how many entries came."""
    folder = tmp_path / "root" / "Home"
    if output_mode == "content":
        hay = _hay(folder, 400)
        cap = 30_000
    else:
        folder.mkdir(parents=True)
        for i in range(400):
            (folder / f"note-{i:04d}-{'p' * 40}.txt").write_text("needle\n")
        hay, cap = None, 6_000
    runtime = _LocalRuntime(folder.parent, cap=cap)

    found = await files.agrep_content(
        _sandbox(runtime, folder), "needle", str(folder), output_mode
    )

    assert found.cut_after == len(found.entries)
    assert 0 < len(found.entries) < 400
    text = "\n".join(map(str, found.entries))
    assert "output truncated" not in text and '{"type' not in text
    if output_mode == "content":
        assert hay is not None
        expected = hay.read_text().splitlines()
        assert found.entries == [
            f"{hay}:{n}:{line}" for n, line in enumerate(expected[: len(found.entries)], 1)
        ]
    elif output_mode == "count":
        assert all(count == 1 for _, count in found.entries)
    else:
        assert all(Path(path).is_file() for path in found.entries)


@pytest.mark.skipif(shutil.which("rg") is None, reason="needs ripgrep")
@pytest.mark.asyncio
async def test_output_cut_at_the_read_cap_says_so_in_the_log(tmp_path, caplog, monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    folder = tmp_path / "root" / "Home"
    _hay(folder, 400)

    with caplog.at_level(logging.WARNING):
        await files.agrep_content(
            _sandbox(_LocalRuntime(folder.parent, cap=30_000), folder),
            "needle",
            str(folder),
            "content",
        )

    lines = [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith("[guard:sandbox.search_cap]")
    ]
    assert len(lines) == 1
    assert "grep output under" in lines[0] and str(folder) in lines[0]
    assert "needle" not in lines[0]


@pytest.mark.skipif(shutil.which("rg") is None, reason="needs ripgrep")
@pytest.mark.asyncio
async def test_a_page_full_before_the_cut_is_whole(tmp_path):
    folder = tmp_path / "root" / "Home"
    _hay(folder, 400)
    runtime = _LocalRuntime(folder.parent, cap=30_000)
    sandbox = _sandbox(runtime, folder)

    page = await files.agrep_content(
        sandbox, "needle", str(folder), "content", head_limit=10, offset=5
    )
    past = await files.agrep_content(
        sandbox, "needle", str(folder), "content", head_limit=1000
    )

    assert len(page.entries) == 10 and page.cut_after is None
    assert past.cut_after == len(past.entries) < 400


@pytest.mark.skipif(shutil.which("rg") is None, reason="needs ripgrep")
@pytest.mark.asyncio
async def test_output_within_the_read_cap_renders_as_it_always_did(tmp_path):
    folder = tmp_path / "root" / "Home"
    hay = _hay(folder, 400)
    runtime = _LocalRuntime(folder.parent)

    found = await files.agrep_content(
        _sandbox(runtime, folder), "needle", str(folder), "files_with_matches"
    )
    assert found.cut_after is None
    assert found.entries == runtime.printed.strip().split("\n") == [str(hay)]

    counted = await files.agrep_content(
        _sandbox(runtime, folder), "needle", str(folder), "count"
    )
    assert counted.cut_after is None
    assert counted.entries == [(str(hay), 400)]


@pytest.mark.skipif(shutil.which("rg") is None, reason="needs ripgrep")
@pytest.mark.asyncio
async def test_a_cut_inside_the_first_match_is_no_match_found_but_a_cut(tmp_path):
    """One line longer than the cap: nothing whole came, which is not the
    same as nothing matching."""
    folder = tmp_path / "root" / "Home"
    folder.mkdir(parents=True)
    (folder / "one.json").write_text("needle " + "z" * 5_000 + "\n")
    runtime = _LocalRuntime(folder.parent, cap=1_000)

    found = await files.agrep_content(
        _sandbox(runtime, folder), "needle", str(folder), "content"
    )

    assert found.entries == [] and found.cut_after == 0


@pytest.mark.skipif(shutil.which("rg") is None, reason="needs ripgrep")
@pytest.mark.asyncio
async def test_a_line_holding_another_line_end_comes_back_whole(tmp_path):
    """rg's JSON holds U+2028 and U+0085 as they are, which are no end of its
    event."""
    folder = tmp_path / "root" / "Home"
    folder.mkdir(parents=True)
    (folder / "a.txt").write_text("one\u2028needle\x85two\n")

    found = await agrep_content(
        _sandbox(_LocalRuntime(folder.parent), folder), "needle", str(folder), "content"
    )

    assert found == [f"{folder}/a.txt:1:one\u2028needle\x85two"]
