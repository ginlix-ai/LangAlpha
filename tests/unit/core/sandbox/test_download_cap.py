"""Every whole-file download from a sandbox holds at most a bounded number of bytes.

The sandbox is the user's: anything running there can write a file of any
size, or grow one after its size was read. So the bound is counted on the
bytes as they arrive, never taken from what the sandbox says of the file.
"""

import logging
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)
from harness.core.sandbox import files, skill_sync
from harness.core.sandbox.files import FileOverCap
from harness.core.sandbox.runtime import (
    ExecResult,
    RuntimeState,
    SandboxFailureKind,
    SandboxRuntime,
)
from tests.unit.core.sandbox.fake_provider import fake_provider
from tests.unit.sandbox_call_fakes import with_runtime_deadlines

CAP = 4096


def _runtime() -> AsyncMock:
    runtime = AsyncMock(spec=SandboxRuntime)
    runtime.id = "runtime-1"
    runtime.working_dir = "/home/workspace"
    with_runtime_deadlines(runtime)
    runtime.exec = AsyncMock(return_value=ExecResult("", "", 0))
    runtime.refresh_state = AsyncMock(return_value=RuntimeState.RUNNING)
    return runtime


def _endless(closed: list[str]):
    """A file that never ends, as a sandbox process appending to it makes."""

    async def stream(path: str):
        try:
            while True:
                yield b"x" * 1024
        finally:
            closed.append(path)

    return stream


@pytest.fixture
def sandbox():
    from harness.core.sandbox.sandbox import Sandbox

    provider = fake_provider()
    provider.classify_error = MagicMock(return_value=SandboxFailureKind.UNKNOWN)
    with patch("harness.core.sandbox.sandbox.create_provider", return_value=provider):
        box = Sandbox(
            config=CoreConfig(
                sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
                security=SecurityConfig(),
                mcp=MCPConfig(),
                logging=LoggingConfig(),
                filesystem=FilesystemConfig(),
            )
        )
    box.runtime = _runtime()
    with patch.object(files, "DOWNLOAD_MAX_BYTES", CAP):
        yield box


@pytest.mark.asyncio
async def test_a_download_stops_once_the_file_passes_the_cap(sandbox):
    closed: list[str] = []
    sandbox.runtime.download_file_stream = _endless(closed)

    with pytest.raises(FileOverCap) as over:
        await sandbox.adownload_file_bytes("/home/workspace/grows.log")

    assert over.value.limit == CAP
    assert closed == ["/home/workspace/grows.log"]
    assert sandbox._download_semaphore._value == 4


@pytest.mark.asyncio
async def test_a_download_refused_at_the_cap_says_so_in_the_log(sandbox, caplog, monkeypatch):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    sandbox.runtime.download_file_stream = _endless([])

    with caplog.at_level(logging.WARNING), pytest.raises(FileOverCap):
        await sandbox.adownload_file_bytes("/home/workspace/grows.log")
    with caplog.at_level(logging.WARNING), pytest.raises(FileOverCap):
        await sandbox.adownload_file_bytes_capped("/home/workspace/a.bin", lambda _: 10)

    lines = [
        r.getMessage() for r in caplog.records if r.getMessage().startswith("[guard:sandbox.file_cap]")
    ]
    assert len(lines) == 2
    assert "/home/workspace/grows.log" in lines[0] and "DOWNLOAD_MAX_BYTES" in lines[0]
    assert "/home/workspace/a.bin" in lines[1] and "the cap its caller set" in lines[1]


@pytest.mark.asyncio
async def test_a_text_read_stops_at_the_cap_too(sandbox):
    closed: list[str] = []
    sandbox.runtime.download_file_stream = _endless(closed)

    with pytest.raises(FileOverCap):
        await sandbox.aread_file_text("/home/workspace/notes.md")
    assert closed == ["/home/workspace/notes.md"]


@pytest.mark.asyncio
async def test_a_caller_cap_above_the_download_cap_is_held_to_it(sandbox):
    closed: list[str] = []
    sandbox.runtime.download_file_stream = _endless(closed)

    with pytest.raises(FileOverCap) as over:
        await sandbox.adownload_file_bytes_capped("/home/workspace/a.bin", lambda _: CAP * 100)

    assert over.value.limit == CAP


@pytest.mark.asyncio
async def test_a_file_within_the_cap_arrives_whole(sandbox):
    async def stream(path: str):
        yield b"a" * CAP

    sandbox.runtime.download_file_stream = stream

    assert await sandbox.adownload_file_bytes("/home/workspace/ok.bin") == b"a" * CAP


@pytest.mark.asyncio
async def test_an_empty_text_file_is_not_a_missing_one(sandbox):
    async def empty(path: str):
        for chunk in ():
            yield chunk

    sandbox.runtime.download_file_stream = empty
    assert await sandbox.aread_file_text("/home/workspace/agent.md") == ""
    edited = await sandbox.aedit_file_text("/home/workspace/agent.md", "a", "b")
    assert edited["error"].startswith("old_string not found")

    async def missing(path: str):
        raise FileNotFoundError(path)
        yield b""

    sandbox.runtime.download_file_stream = missing
    sandbox.provider.classify_error.return_value = SandboxFailureKind.PATH_ABSENT
    assert await sandbox.aread_file_text("/home/workspace/agent.md") is None


@pytest.mark.asyncio
async def test_a_skill_archive_past_its_ceiling_is_refused_as_it_arrives(sandbox):
    closed: list[str] = []
    sent = 0

    async def stream(path: str):
        nonlocal sent
        try:
            while True:
                sent += 1024
                yield b"x" * 1024
        finally:
            closed.append(path)

    sandbox.runtime.download_file_stream = stream
    max_total = 1024
    ceiling = max_total + 1024 * 1024

    with (
        patch.object(files, "DOWNLOAD_MAX_BYTES", 8 * ceiling),
        patch.object(skill_sync, "_run", AsyncMock(return_value={"treeHash": "h"})),
        pytest.raises(skill_sync.SkillSyncError, match="transfer ceiling"),
    ):
        await skill_sync.download_tree(
            sandbox,
            "skill",
            max_files=10,
            max_file_bytes=max_total,
            max_total_bytes=max_total,
            base="/home/workspace/skills",
        )

    assert sent <= ceiling + 1024
    assert len(closed) == 1
    assert closed[0].startswith("/home/workspace/skills/.staging/download-")
    # The staged archive is removed even when it is refused.
    assert any(
        "rm -f" in call.args[0] for call in sandbox.runtime.exec.await_args_list
    )


def test_the_over_cap_message_gives_the_limit_in_mib_and_points_at_bash():
    message = str(FileOverCap(256 * 1024 * 1024))

    assert "256 MiB" in message
    assert "bash" in message
    assert "268435456" not in message


def test_a_limit_under_a_mib_is_given_in_bytes():
    message = str(FileOverCap(4096))

    assert "4096 bytes" in message
    assert "MiB" not in message


@pytest.mark.asyncio
async def test_a_skill_archive_whose_transfer_fails_is_still_removed(sandbox):
    async def broken(path: str):
        raise RuntimeError("connection reset")
        yield b""  # pragma: no cover

    sandbox.runtime.download_file_stream = broken

    with (
        patch.object(skill_sync, "_run", AsyncMock(return_value={"treeHash": "h"})),
        pytest.raises(Exception, match="connection reset"),
    ):
        await skill_sync.download_tree(
            sandbox,
            "skill",
            max_files=10,
            max_file_bytes=CAP,
            max_total_bytes=CAP,
            base="/home/workspace/skills",
        )

    assert any(
        "rm -f" in call.args[0] and "/.staging/download-" in call.args[0]
        for call in sandbox.runtime.exec.await_args_list
    )


@pytest.mark.asyncio
async def test_a_skill_archive_the_script_fails_to_finish_is_still_removed(sandbox):
    """The script creates the archive before it reads the files, so one that
    fails part way leaves part of one; the failure is what surfaces."""
    failed = skill_sync.SkillSyncError("unsyncable tree: unreadable file: a.md", code="unreadable")

    with (
        patch.object(skill_sync, "_run", AsyncMock(side_effect=failed)),
        pytest.raises(skill_sync.SkillSyncError) as raised,
    ):
        await skill_sync.download_tree(
            sandbox,
            "skill",
            max_files=10,
            max_file_bytes=CAP,
            max_total_bytes=CAP,
            base="/home/workspace/skills",
        )

    assert raised.value is failed
    assert any(
        "rm -f" in call.args[0] and "/.staging/download-" in call.args[0]
        for call in sandbox.runtime.exec.await_args_list
    )
