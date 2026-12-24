"""A read that prints a file whole runs under the runtime's read cap.

A command's output is cut at ``OUTPUT_CAP``; a contained whole read bounds its
own output by the file's size before printing it, so on a runtime that can
keep more it asks for ``READ_OUTPUT_CAP`` and a file up to
``EXEC_READ_MAX_BYTES`` still opens through the exec, as it did before every
runtime had a cap.
"""

from __future__ import annotations

import base64
import subprocess
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from harness.core.sandbox.providers.daytona_runtime import DaytonaRuntime
from harness.core.sandbox.providers.docker import DockerRuntime
from harness.core.sandbox.providers.e2b_runtime import E2BRuntime
from harness.core.sandbox.providers.ssh_runtime import SSHRuntime
from harness.core.sandbox.providers._output_cap import truncation_notice
from harness.core.sandbox.runtime import (
    OUTPUT_CAP,
    READ_OUTPUT_CAP,
    ExecResult,
    SandboxTransientError,
)
from src.server.services.workspace_file_containment import (
    EXEC_READ_MAX_BYTES,
    _exec_read_max,
    read_contained_sandbox_file,
    read_contained_sandbox_file_versioned,
)
from tests.unit.core.sandbox.docker_fakes import make_mock_container


def _exec_of(chunks: list[bytes]) -> MagicMock:
    """A Docker exec whose stream hands *chunks* over one frame at a time."""
    frames = iter(chunks)

    async def read_out():
        frame = next(frames, None)
        return None if frame is None else SimpleNamespace(data=frame, stream=1)

    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(return_value=SimpleNamespace(read_out=read_out))
    ctx.__aexit__ = AsyncMock(return_value=False)
    exec_obj = MagicMock()
    exec_obj.start = MagicMock(return_value=ctx)
    exec_obj.inspect = AsyncMock(return_value={"ExitCode": 0, "Running": False})
    return exec_obj


def _docker() -> DockerRuntime:
    return DockerRuntime(
        make_mock_container(), runtime_id="docker-read", working_dir="/home/workspace"
    )


@pytest.mark.parametrize("runtime", [DockerRuntime, DaytonaRuntime, E2BRuntime])
def test_a_cloud_runtime_reads_files_up_to_the_whole_read_limit(runtime):
    assert runtime.exec_output_cap == OUTPUT_CAP
    assert runtime.read_output_cap == READ_OUTPUT_CAP
    assert _exec_read_max(runtime) == EXEC_READ_MAX_BYTES
    # The largest whole read, as base64 lines, fits the read cap.
    assert len(base64.encodebytes(bytes(EXEC_READ_MAX_BYTES))) < READ_OUTPUT_CAP


def test_a_machine_of_the_persons_own_keeps_its_one_cap():
    assert SSHRuntime.read_output_cap == SSHRuntime.exec_output_cap == OUTPUT_CAP
    assert _exec_read_max(SSHRuntime) < EXEC_READ_MAX_BYTES


@pytest.mark.asyncio
async def test_a_docker_read_keeps_past_a_commands_cap():
    runtime = _docker()
    frame = b"y" * (1024 * 1024)
    chunks = [frame] * (OUTPUT_CAP // len(frame) + 2)

    runtime._container.exec = AsyncMock(return_value=_exec_of(list(chunks)))
    command = await runtime.exec("cat big")
    runtime._container.exec = AsyncMock(return_value=_exec_of(list(chunks)))
    read = await runtime.exec_read("cat big")

    assert command.stdout_truncated
    assert not read.stdout_truncated
    assert read.stdout == (frame * len(chunks)).decode()


class _ShellDocker(DockerRuntime):
    """A Docker runtime whose commands run in this machine's ``/bin/sh``,
    recording the cap each was given."""

    def __init__(self) -> None:
        super().__init__(
            make_mock_container(), runtime_id="docker-shell", working_dir="/home/workspace"
        )
        self.caps: list[int | None] = []

    async def _exec(self, command, timeout, user="", env=None, workdir=None, cap=None):
        self.caps.append(cap)
        done = subprocess.run(["/bin/sh", "-c", command], capture_output=True, text=True)
        return ExecResult(stdout=done.stdout, stderr="", exit_code=done.returncode)


@pytest.mark.asyncio
async def test_a_contained_whole_read_runs_under_the_read_cap(tmp_path):
    root = tmp_path / "ws"
    root.mkdir()
    (root / "report.csv").write_bytes(b"a,b\n1,2\n")
    runtime = _ShellDocker()
    sandbox = SimpleNamespace(
        runtime=runtime,
        config=SimpleNamespace(filesystem=SimpleNamespace(denied_directories=[])),
    )

    read = await read_contained_sandbox_file(
        sandbox, f"{root}/report.csv", work_dir=str(root)
    )

    assert read is not None and read[1] == b"a,b\n1,2\n"
    assert runtime.caps == [READ_OUTPUT_CAP]


class _CutDocker(_ShellDocker):
    """A Docker runtime whose read the cap cut inside the file's base64, at a
    prefix that decodes, the command still ending with 0, as a file that grew
    after its size check leaves it."""

    async def _exec(self, command, timeout, user="", env=None, workdir=None, cap=None):
        done = await super()._exec(command, timeout, user, env, workdir, cap)
        lines = done.stdout.split("\n")
        # The canonical path, the stamp, the clock, then the file's base64.
        kept = "\n".join([*lines[:3], lines[3][:8]])
        return ExecResult(
            stdout=kept + truncation_notice(cap=READ_OUTPUT_CAP),
            stderr="",
            exit_code=0,
            stdout_truncated=True,
        )


@pytest.mark.asyncio
async def test_a_versioned_read_the_cap_cut_is_never_served_as_the_file(tmp_path):
    root = tmp_path / "ws"
    root.mkdir()
    (root / "report.csv").write_bytes(b"a,b\n1,2\n" * 10)
    sandbox = SimpleNamespace(
        runtime=_CutDocker(),
        config=SimpleNamespace(filesystem=SimpleNamespace(denied_directories=[])),
    )

    with pytest.raises(SandboxTransientError):
        await read_contained_sandbox_file_versioned(
            sandbox, f"{root}/report.csv", work_dir=str(root)
        )
