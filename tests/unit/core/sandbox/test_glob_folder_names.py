"""The agent's glob, run as the sandbox runs it against a real directory tree."""

import logging
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from harness.core.sandbox import files
from harness.core.sandbox.providers._output_cap import CappedOutput
from harness.core.sandbox.runtime import READ_OUTPUT_CAP, ExecResult
from tests.unit.sandbox_call_fakes import with_call_helpers


async def aglob_files(*args, **kwargs) -> list[str]:
    """The paths of a glob that came back whole."""
    listing = await files.aglob_files(*args, **kwargs)
    assert not listing.cut
    return listing.paths


class _LocalRuntime:
    """Runs the shipped glob script with this interpreter, its output held to
    ``cap`` as a provider's exec holds it; ``printed`` is all it printed."""

    def __init__(self, cap: int = READ_OUTPUT_CAP) -> None:
        self.cap = cap
        self.printed = ""

    async def exec_read(self, command: str, timeout: int = 60):
        command = command.replace("python3", sys.executable, 1)
        done = subprocess.run(["/bin/sh", "-c", command], capture_output=True, text=True)
        self.printed = done.stdout
        output = CappedOutput(self.cap)
        output.add(done.stdout.encode())
        return ExecResult(
            stdout=output.text(),
            stderr=done.stderr,
            exit_code=done.returncode,
            stdout_truncated=output.over,
        )

    def exec_deadline_s(self, timeout: float) -> float:
        return 2 * timeout + 60


def _sandbox(runtime: _LocalRuntime | None = None) -> SimpleNamespace:
    async def _call(fn, *args, retry_policy=None, total_timeout=None, **kwargs):
        return await fn(*args, **kwargs)

    return with_call_helpers(SimpleNamespace(
        _wait_ready=AsyncMock(),
        config=SimpleNamespace(
            filesystem=SimpleNamespace(enable_path_validation=False)
        ),
        _normalize_search_path=lambda path: path,
        runtime=runtime or _LocalRuntime(),
        _runtime_call=_call,
    ))


@pytest.mark.asyncio
async def test_a_folder_named_with_glob_characters_is_searched_literally(tmp_path):
    """A workspace folder is its name, so a glob rooted in one reads it literally."""
    folder = tmp_path / "Q3 [draft] *?"
    (folder / "results").mkdir(parents=True)
    (folder / "results" / "report.md").write_text("x")

    matches = await aglob_files(_sandbox(), "results/*.md", str(folder))

    assert matches == [str(folder / "results" / "report.md")]


@pytest.mark.asyncio
async def test_history_is_hidden_until_the_path_or_pattern_names_it(tmp_path):
    """History dirs count only as children of ``.agents``: a workspace's own
    ``threads/`` stays visible."""
    for rel in (
        "src/a.json",
        "threads/own.json",
        ".agents/skills/s/SKILL.md",
        ".agents/threads/abc/transcript/turn-0001.json",
        ".agents/large_tool_results/call_1.json",
    ):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text("{}")

    async def glob(pattern, path="", hide=True):
        found = await aglob_files(
            _sandbox(), pattern, str(tmp_path / path), hide_history=hide
        )
        return sorted(f.removeprefix(f"{tmp_path}/") for f in found)

    assert await glob("*.json") == ["src/a.json", "threads/own.json"]
    assert await glob("**/*", ".agents") == [".agents/skills/s/SKILL.md"]
    assert await glob(".agents/threads/*/transcript/*.json") == [
        ".agents/threads/abc/transcript/turn-0001.json"
    ]
    assert await glob("*.json", ".agents/large_tool_results") == [
        ".agents/large_tool_results/call_1.json"
    ]
    assert len(await glob("**/*.json", hide=False)) == 4


@pytest.mark.asyncio
async def test_a_wildcard_never_walks_into_the_file_mount(tmp_path, monkeypatch):
    """Every stat below the mount is a server request, so only a pattern or
    path that names a mounted folder reads it."""
    from harness.core.sandbox import files

    mount = tmp_path / "mnt"
    (mount / "memory").mkdir(parents=True)
    (mount / "memory" / "notes.csv").write_text("x")
    (mount / "computer").mkdir()
    (mount / "computer" / "threads.csv").write_text("x")
    workspace = tmp_path / "ws"
    (workspace / "data").mkdir(parents=True)
    (workspace / "data" / "a.csv").write_text("x")
    (workspace / ".agents").mkdir()
    (workspace / ".agents" / "memory").symlink_to(mount / "memory")
    (workspace / ".agents" / "threads.csv").symlink_to(mount / "computer" / "threads.csv")
    monkeypatch.setattr(files, "MOUNT", str(mount))

    async def glob(pattern, path=""):
        found = await aglob_files(_sandbox(), pattern, str(workspace / path))
        return sorted(f.removeprefix(f"{workspace}/") for f in found)

    assert await glob("**/*.csv") == ["data/a.csv"]
    assert await glob("**/*") == ["data/a.csv"]
    assert await glob("*/*/*.csv") == []
    assert await glob("**/memory/*.csv") == []
    assert await glob(".agents/memory/*.csv") == [".agents/memory/notes.csv"]
    assert await glob("*.csv", ".agents/memory") == [".agents/memory/notes.csv"]


@pytest.mark.asyncio
async def test_a_link_reaching_the_mount_another_way_is_still_the_mount(
    tmp_path, monkeypatch
):
    """A link to a link into the mount, or straight to the generation the
    mount link points at, costs the same requests as a link into the mount."""
    from harness.core.sandbox import files

    generation = tmp_path / ".mnt" / "1"
    (generation / "memory").mkdir(parents=True)
    (generation / "memory" / "notes.csv").write_text("x")
    mount = tmp_path / "mnt"
    mount.symlink_to(generation)
    workspace = tmp_path / "ws"
    (workspace / "data").mkdir(parents=True)
    (workspace / "data" / "a.csv").write_text("x")
    (workspace / "direct").symlink_to(mount / "memory")
    (workspace / "alias").symlink_to("direct")
    (workspace / "generation").symlink_to(generation / "memory")
    monkeypatch.setattr(files, "MOUNT", str(mount))

    found = await aglob_files(_sandbox(), "*/*.csv", str(workspace))

    assert found == [str(workspace / "data" / "a.csv")]


def _reports(folder: Path, count: int) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for i in range(count):
        (folder / f"report-{i:04d}.csv").write_text("x")


@pytest.mark.asyncio
async def test_a_listing_past_the_read_cap_keeps_only_its_whole_paths(tmp_path):
    """The path the cap cut through and the notice after it are no paths:
    what comes back is the head of the whole listing, said to be cut."""
    _reports(tmp_path / "w", 200)
    whole = await files.aglob_files(_sandbox(), "*.csv", str(tmp_path / "w"))

    listing = await files.aglob_files(
        _sandbox(_LocalRuntime(cap=4000)), "*.csv", str(tmp_path / "w")
    )

    assert listing.cut
    assert 0 < len(listing.paths) < 200
    assert listing.paths == whole.paths[: len(listing.paths)]
    assert all(Path(path).is_file() for path in listing.paths)


@pytest.mark.asyncio
async def test_a_listing_cut_at_the_read_cap_says_so_in_the_log(tmp_path, caplog, monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    _reports(tmp_path / "w", 200)

    with caplog.at_level(logging.WARNING):
        await files.aglob_files(_sandbox(_LocalRuntime(cap=4000)), "*.csv", str(tmp_path / "w"))
        await files.aglob_files(_sandbox(), "*.csv", str(tmp_path / "w"))

    lines = [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith("[guard:sandbox.search_cap]")
    ]
    assert len(lines) == 1
    assert "glob output under" in lines[0] and str(tmp_path / "w") in lines[0]


@pytest.mark.asyncio
async def test_a_listing_within_the_read_cap_is_what_the_walk_printed(tmp_path):
    _reports(tmp_path / "w", 200)
    runtime = _LocalRuntime()

    listing = await files.aglob_files(_sandbox(runtime), "*.csv", str(tmp_path / "w"))

    assert not listing.cut
    assert "\n".join(listing.paths) == runtime.printed.strip()
    assert len(listing.paths) == 200
