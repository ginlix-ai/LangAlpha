"""A process streamed over an SSH computer's pooled connection.

Run through the real Link and the real framed script, against a local bash
in place of the machine (``local_link``), so output, signals, the exit status
and the slot it holds are the ones a machine would give. A long-lived reader
(a ``tail -F`` over job progress files) needs each line as it is written, not
once the process ends, and a stream it drops must not leave the process or
the slot behind.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import shlex
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import asyncssh
import pytest
import pytest_asyncio

from harness.core.sandbox.providers._ssh_shell import layout_script, stop_script
from harness.core.sandbox.providers._framed_stream import _Front
from harness.core.sandbox.providers._ssh_transport import HostFacts
from harness.core.sandbox.providers.ssh_runtime import SSHRuntime
from harness.core.sandbox.runtime import SandboxTransientError
from tests.unit.harness.agent.claude_code.local_link import LocalConn, LocalProcess, local_link

pytestmark = [
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell"),
    pytest.mark.needs_host("boot_id"),
]

_READY = "trap '' TERM; echo ready; while :; do sleep 1; done"


class _Computer(SimpleNamespace):
    runtime: SSHRuntime
    link: object
    root: str


@pytest_asyncio.fixture
async def computer(tmp_path):
    link = local_link()
    link.facts = HostFacts(uid=os.getuid(), user="u", home=str(tmp_path), os="Linux", arch="x86_64")
    root = tmp_path / "root"
    root.mkdir()
    runtime = SSHRuntime(
        target=SimpleNamespace(host="local", label="local"),
        sandbox_id="c1",
        working_dir=str(root),
        load_key=AsyncMock(),
        bootstrap_timeout=60,
    )
    runtime._link = runtime.link = AsyncMock(return_value=link)
    Path(runtime._dir(link)).mkdir(parents=True)
    await runtime._run(link, layout_script(runtime._dir(link)))
    await runtime._mark_running(link)
    return _Computer(runtime=runtime, link=link, root=str(root))


def _gone(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return True
    return False


async def _until_gone(pgid: int) -> None:
    async with asyncio.timeout(10):
        while not _gone(pgid):
            await asyncio.sleep(0.05)


async def _line(reader: asyncio.StreamReader) -> bytes:
    return await asyncio.wait_for(reader.readline(), 10)


@pytest.mark.asyncio
async def test_each_line_reaches_stdout_as_it_is_written(computer):
    stream = await computer.runtime.open_stream('echo first; IFS= read -r x; echo "got $x"; sleep 600')
    try:
        assert await _line(stream.stdout) == b"first\n"
        assert stream.returncode is None
        await stream.write(b"second\n")
        assert await _line(stream.stdout) == b"got second\n"
        assert stream.returncode is None
    finally:
        await stream.close()


@pytest.mark.asyncio
async def test_it_starts_where_exec_does_with_the_computers_env(computer):
    with open(f"{computer.runtime._dir(computer.link)}/env.sh", "w") as f:
        f.write("export LA_STREAM_PROBE=from-env\n")
    stream = await computer.runtime.open_stream('pwd; echo "$LA_STREAM_PROBE"')
    try:
        assert await asyncio.wait_for(stream.wait(), 10) == 0
        assert await stream.stdout.read() == f"{computer.root}\nfrom-env\n".encode()
    finally:
        await stream.close()


@pytest.mark.asyncio
async def test_wait_returns_the_exit_code_with_stderr_apart(computer, monkeypatch):
    # A login shell that prints first: what it prints is not the command's.
    create = LocalConn.create_process
    monkeypatch.setattr(
        LocalConn,
        "create_process",
        lambda self, command, encoding=None: create(self, f"echo motd; echo motd-err >&2; {command}"),
    )
    stream = await computer.runtime.open_stream("echo out; echo err >&2; exit 3")
    try:
        assert await asyncio.wait_for(stream.wait(), 10) == 3
        assert stream.returncode == 3 and stream.failure is None
        assert await stream.stdout.read() == b"out\n"
        assert await stream.stderr.read() == b"err\n"
    finally:
        await stream.close()


@pytest.mark.asyncio
async def test_write_eof_ends_cat(computer):
    stream = await computer.runtime.open_stream("cat")
    try:
        await stream.write(b"last\n")
        assert await _line(stream.stdout) == b"last\n"
        assert await stream.write_eof() is True
        assert await asyncio.wait_for(stream.wait(), 10) == 0
    finally:
        await stream.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(("end", "status"), [("terminate", 143), ("kill", 137)])
async def test_a_signal_reaches_the_whole_group(computer, end, status):
    stream = await computer.runtime.open_stream("echo ready; sleep 600 | cat")
    try:
        assert await _line(stream.stdout) == b"ready\n"
        await getattr(stream, end)()
        assert await asyncio.wait_for(stream.wait(), 10) == status
        await _until_gone(stream.pgid)
    finally:
        await stream.close()


@pytest.mark.asyncio
async def test_close_kills_a_running_process_and_frees_its_slot(computer):
    free = computer.link.slots._value
    stream = await computer.runtime.open_stream(_READY)
    assert computer.link.slots._value == free - 1
    assert await _line(stream.stdout) == b"ready\n"

    closing = asyncio.create_task(stream.close())
    await asyncio.sleep(0)
    closing.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await closing
    await stream.close()

    assert stream.returncode is not None
    await _until_gone(stream.pgid)
    async with asyncio.timeout(5):
        while computer.link.slots._value != free:
            await asyncio.sleep(0.05)
    assert computer.link.active == 0


@pytest.mark.asyncio
async def test_a_lost_channel_reads_as_failed_and_its_group_is_still_ended(computer, monkeypatch):
    lose = asyncio.Event()

    class Losable:
        def __init__(self, inner):
            self.inner = inner

        async def read(self, n):
            read = asyncio.ensure_future(self.inner.read(n))
            lost = asyncio.ensure_future(lose.wait())
            await asyncio.wait({read, lost}, return_when=asyncio.FIRST_COMPLETED)
            lost.cancel()
            if read.done():
                return read.result()
            read.cancel()
            raise asyncssh.ConnectionLost("Connection lost")

    create = LocalConn.create_process
    opened = []

    async def losable(self, command, encoding=None):
        # The stream's own channel is lost; the kill's, as on a new
        # connection, is not.
        process = await create(self, command)
        if not opened:
            process.stdout, process.stderr = Losable(process.stdout), Losable(process.stderr)
        opened.append(process)
        return process

    monkeypatch.setattr(LocalConn, "create_process", losable)
    stream = await computer.runtime.open_stream(_READY)
    try:
        assert await _line(stream.stdout) == b"ready\n"
        lose.set()
        assert await asyncio.wait_for(stream.wait(), 10) == -1
        assert "lost the channel" in stream.failure
        await _until_gone(stream.pgid)
    finally:
        await stream.close()


@pytest.mark.asyncio
async def test_a_frame_still_on_its_way_at_a_close_is_waited_for(computer, monkeypatch, tmp_path):
    """A start cancelled while the computer's env still loads: closing the
    channel signals nothing on the machine, so the script goes on, and the
    close waits for the frame and ends the group it names."""
    monkeypatch.setattr(LocalProcess, "close", lambda self: self.proc.stdin.close())
    waiting, go = tmp_path / "waiting", tmp_path / "go"
    with open(f"{computer.runtime._dir(computer.link)}/env.sh", "w") as f:
        f.write(
            f"touch {shlex.quote(str(waiting))}\n"
            f"while [ ! -e {shlex.quote(str(go))} ]; do sleep 0.05; done\n"
        )
    left = "ps -eo args | grep -c '[s]leep 424247' || true"
    task = asyncio.create_task(computer.runtime.open_stream("sleep 424247"))
    try:
        async with asyncio.timeout(10):
            while not waiting.exists():
                await asyncio.sleep(0.02)
        task.cancel()
        # The close is under way, the frame not yet sent.
        await asyncio.sleep(0.3)
        go.touch()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 20)
        async with asyncio.timeout(5):
            while (await computer.runtime.exec(left)).stdout.strip() != "0":
                await asyncio.sleep(0.1)
    finally:
        go.touch()
        task.cancel()
        await computer.runtime.exec("pkill -f 'sleep 424247'")


@pytest.mark.asyncio
async def test_a_stopped_computer_refuses_a_stream(computer):
    free = computer.link.slots._value
    with open(f"{computer.runtime._dir(computer.link)}/state", "w") as f:
        f.write("stopped\n")
    with pytest.raises(SandboxTransientError, match="stopped"):
        await computer.runtime.open_stream("echo never")
    async with asyncio.timeout(5):
        while computer.link.slots._value != free:
            await asyncio.sleep(0.05)


@pytest.mark.asyncio
@pytest.mark.needs_host("ps")
async def test_the_computers_stop_ends_a_stream(computer):
    stream = await computer.runtime.open_stream("echo ready; exec sleep 600")
    try:
        assert await _line(stream.stdout) == b"ready\n"
        link = computer.link
        await computer.runtime._run(
            link, stop_script(computer.runtime._dir(link), root=False, computer_root=computer.root), timeout=30
        )
        assert await asyncio.wait_for(stream.wait(), 10) == 143
    finally:
        await stream.close()


def test_the_front_drops_what_came_before_the_frame_however_it_is_split():
    seen = []
    front = _Front(b"__langalpha__ ", seen.append)
    data = b"motd line\n__langalpha__ pgid 42\nreal\n"
    out = b"".join(front.feed(data[i : i + 3]) for i in range(0, len(data), 3))
    assert out == b"real\n"
    assert seen == [b"__langalpha__ pgid 42"]
    assert front.noise == b"motd line\n"


def test_the_front_gives_up_past_its_limit_and_passes_everything_on(monkeypatch):
    monkeypatch.setattr("harness.core.sandbox.providers._framed_stream._NOISE_MAX", 8)
    front = _Front(b"__langalpha__ ")
    assert front.feed(b"0123") == b""
    assert front.feed(b"456789\nmore") == b"0123456789\nmore"
    assert front.feed(b"after") == b"after"
