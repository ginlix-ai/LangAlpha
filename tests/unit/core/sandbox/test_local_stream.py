"""``LocalRuntime.open_stream``: a process on this machine, streamed as it runs,
in the folder and env ``exec`` gives it, and ended with the computer."""

from __future__ import annotations

import asyncio
import contextlib
import os
import secrets
import shlex
import signal
import sys

import pytest
import pytest_asyncio

from harness.config.core import LocalConfig
from harness.core.sandbox.providers import (
    _framed_stream,
    _local_stream,
    _ssh_shell,
    _streams,
)
from harness.core.sandbox.providers.local import LocalProvider
from harness.core.sandbox.runtime import SandboxTransientError

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def runtime(monkeypatch, tmp_path):
    """A computer laid out under a temporary home, with no install."""
    monkeypatch.setenv("HOST_MODE", "oss")
    monkeypatch.setenv("LANGALPHA_LOCAL_COMPUTER", "1")
    monkeypatch.setenv("LANGALPHA_OWNER_SECRET", "s3cret")
    monkeypatch.setenv("HOME", str(tmp_path))
    root = str(tmp_path / "root")
    rt = await LocalProvider(LocalConfig(), working_dir=root).get("c" * 32)
    await rt._ensure_root(None)
    await rt._ensure_layout(None)
    await rt._write_env(None, {"STREAM_VAR": "hello"})
    await rt._mark_running(None)
    yield rt
    await rt.stop()


async def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


async def _gone(pid: int, timeout: float = 10) -> bool:
    async with asyncio.timeout(timeout):
        while await _alive(pid):
            await asyncio.sleep(0.05)
    return True


def _group_live(pgid: int) -> bool:
    """Whether group *pgid* has a member that is not a zombie. On Linux a
    zombie no one has reaped yet (a container with no init) still holds the
    group, so the members' states are read; macOS refuses a group left with
    only zombies (EPERM)."""
    if not os.path.isdir("/proc/self"):
        try:
            os.killpg(pgid, 0)
        except (ProcessLookupError, PermissionError):
            return False
        return True
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        try:
            with open(f"/proc/{entry.name}/stat", "rb") as f:
                stat = f.read()
        except OSError:
            continue
        # After the command name: state, ppid, pgrp.
        fields = stat[stat.rfind(b")") + 2 :].split()
        if len(fields) >= 3 and int(fields[2]) == pgid and fields[0] not in (b"Z", b"X"):
            return True
    return False


async def _group_gone(pgid: int, timeout: float = 5) -> bool:
    """No live member is left in group *pgid*."""
    try:
        async with asyncio.timeout(timeout):
            while _group_live(pgid):
                await asyncio.sleep(0.05)
            return True
    except TimeoutError:
        return False


def _sleep_of_its_own() -> tuple[str, str]:
    """A `sleep` of this run's own length, and the command that kills only it
    should it have started, so no run beside this one is touched."""
    command = f"sleep {10**9 + secrets.randbelow(10**9)}"
    return command, f"pkill -f '^{command}$' || true"


async def test_lines_arrive_while_it_runs(runtime):
    stream = await runtime.open_stream("echo one; sleep 30")
    try:
        assert await asyncio.wait_for(stream.stdout.readline(), 10) == b"one\n"
        assert stream.returncode is None
    finally:
        await stream.close()


async def test_stdin_reaches_the_command(runtime):
    stream = await runtime.open_stream("cat")
    try:
        await stream.write(b"ping\n")
        assert await asyncio.wait_for(stream.stdout.readline(), 10) == b"ping\n"
        await stream.write_eof()
        assert await asyncio.wait_for(stream.wait(), 10) == 0
    finally:
        await stream.close()


async def test_exit_code_and_stderr_apart(runtime):
    stream = await runtime.open_stream("echo out; echo err >&2; exit 7")
    try:
        assert await asyncio.wait_for(stream.wait(), 10) == 7
        assert await stream.stdout.read() == b"out\n"
        assert await stream.stderr.read() == b"err\n"
    finally:
        await stream.close()


async def test_invalid_utf8_reads_as_replacement(runtime):
    stream = await runtime.open_stream(r"printf 'a\377b\n'")
    try:
        assert await asyncio.wait_for(stream.stdout.readline(), 10) == "a�b\n".encode()
    finally:
        await stream.close()


async def test_it_runs_as_exec_runs(runtime, monkeypatch):
    # The server's own environment stays out; the computer's reaches it.
    monkeypatch.setenv("LANGALPHA_TEST_SECRET", "host-only")
    stream = await runtime.open_stream(
        'echo "$STREAM_VAR"; pwd; echo "$LANGALPHA_TEST_SECRET"'
    )
    try:
        await asyncio.wait_for(stream.wait(), 10)
        lines = (await stream.stdout.read()).decode().splitlines()
    finally:
        await stream.close()
    assert lines[0] == "hello"
    assert lines[1] == os.path.realpath(runtime.working_dir)
    assert lines[2] == ""


async def test_a_stopped_computer_refuses(runtime):
    await runtime.stop()
    with pytest.raises(SandboxTransientError):
        await runtime.open_stream("sleep 30")


@pytest.mark.parametrize(("method", "code"), [("terminate", 143), ("kill", 137)])
async def test_a_signal_reaches_the_whole_pipeline(runtime, method, code):
    # Sleeps of this run's own lengths, so a run beside it (pytest-xdist)
    # never adds to the count.
    first = 10**9 + secrets.randbelow(10**9)
    left = f"ps -eo args | grep -cE '^sleep ({first}|{first + 1})$' || true"
    stream = await runtime.open_stream(f"sleep {first} | sleep {first + 1} | cat; echo done")
    try:
        # Both sleeps have started, so the signal lands on a running pipeline.
        async with asyncio.timeout(10):
            while (await runtime.exec(left)).stdout.strip() != "2":
                await asyncio.sleep(0.05)
        await getattr(stream, method)()
        assert await asyncio.wait_for(stream.wait(), 10) == code
        async with asyncio.timeout(10):
            while (await runtime.exec(left)).stdout.strip() != "0":
                await asyncio.sleep(0.1)
    finally:
        await stream.close()


async def test_a_signal_after_the_end_is_a_no_op(runtime):
    stream = await runtime.open_stream("true")
    await asyncio.wait_for(stream.wait(), 10)
    await stream.terminate()
    await stream.kill()
    await stream.close()
    assert stream.returncode == 0


async def test_close_kills_a_running_process_and_returns(runtime):
    stream = await runtime.open_stream("trap '' TERM; echo ready; sleep 600 & wait")
    await asyncio.wait_for(stream.stdout.readline(), 10)
    pid = stream._process.pid
    await asyncio.wait_for(stream.close(), 15)
    assert await _gone(pid)
    assert stream.returncode is not None


async def test_a_cancelled_close_still_tears_down(runtime):
    stream = await runtime.open_stream("echo ready; sleep 600")
    await asyncio.wait_for(stream.stdout.readline(), 10)
    pid = stream._process.pid
    task = asyncio.create_task(stream.close())
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await _gone(pid)
    await asyncio.wait_for(stream.close(), 15)


async def test_stopping_the_computer_ends_the_stream(runtime):
    stream = await runtime.open_stream("echo ready; sleep 600")
    try:
        await asyncio.wait_for(stream.stdout.readline(), 10)
        await runtime.stop()
        await asyncio.wait_for(stream.wait(), 15)
    finally:
        await stream.close()


def _holder(runtime) -> tuple[str, str]:
    """A command whose child leaves the group, writes its pid to the file
    returned, says "apart" and keeps the pipes open as `sleep`."""
    pid_file = os.path.join(runtime._dir(None), f"holder-{secrets.token_hex(4)}")
    holder = (
        "import os, sys; os.setsid(); "
        "open(sys.argv[1], 'w').write(str(os.getpid())); "
        "print('apart', flush=True); os.execvp('sleep', ['sleep', '600'])"
    )
    # This interpreter: the computer's PATH leaves out the test's virtualenv.
    python = shlex.quote(sys.executable)
    command = f"{python} -c {shlex.quote(holder)} {shlex.quote(pid_file)} & sleep 600"
    return command, pid_file


def _kill_holder(pid_file: str) -> None:
    """Kill this test's own holder, if it got as far as naming itself."""
    with contextlib.suppress(OSError, ValueError):
        with open(pid_file) as f:
            os.kill(int(f.read()), signal.SIGKILL)


async def test_a_close_ends_readers_a_process_outside_the_group_holds_open(runtime):
    """A child in a session of its own keeps the pipes open after the kill."""
    command, pid_file = _holder(runtime)
    stream = await runtime.open_stream(command)
    try:
        assert await asyncio.wait_for(stream.stdout.readline(), 10) == b"apart\n"
        await asyncio.wait_for(stream.close(), 15)
        assert await asyncio.wait_for(stream.stdout.read(), 5) == b""
    finally:
        _kill_holder(pid_file)


async def test_a_start_cancelled_before_the_frame_ends_it_inside_closes_budget(runtime):
    """A start cancelled while the computer's env still loads ends the
    wrapper at once, so no command group starts after it, and the cancel is
    not held to the frame's own wait, which close's budget would cut off."""
    root = runtime._dir(None)
    waiting, go = os.path.join(root, "waiting"), os.path.join(root, "go")
    ran = os.path.join(root, "ran")
    # env.sh holds the frame back until `go` exists, and says when it waits.
    with open(os.path.join(root, "env.sh"), "a") as env_sh:
        env_sh.write(
            f"\ntouch {shlex.quote(waiting)}\n"
            f"while [ ! -e {shlex.quote(go)} ]; do sleep 0.05; done\n"
        )
    sleep, sweep = _sleep_of_its_own()
    task = asyncio.create_task(runtime.open_stream(f"touch {shlex.quote(ran)}; {sleep}"))
    try:
        async with asyncio.timeout(10):
            while not os.path.exists(waiting):
                await asyncio.sleep(0.02)
        began = asyncio.get_running_loop().time()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 20)
        assert asyncio.get_running_loop().time() - began < 5
        # A wrapper still there would start the command now.
        open(go, "w").close()
        await asyncio.sleep(0.5)
        assert not os.path.exists(ran)
    finally:
        open(go, "w").close()
        task.cancel()
        await runtime.exec(sweep)


async def test_a_start_cancelled_after_the_group_began_but_before_its_frame_ends_it(
    runtime, monkeypatch
):
    """A start cancelled once the command's group has left the wrapper's, but
    before it names itself, still ends that group: killing the wrapper alone
    would not reach it, and once the frame's wait gave up it would run on."""
    root = runtime._dir(None)
    held, go = os.path.join(root, "held"), os.path.join(root, "go")
    ran = os.path.join(root, "ran")
    # The group writes its id and waits for `go` before its frame goes out.
    monkeypatch.setattr(
        _ssh_shell,
        "_PIDFILE_SH",
        _ssh_shell._PIDFILE_SH
        + f'echo "$__la_me" > {shlex.quote(held)}.tmp; '
        f"mv {shlex.quote(held)}.tmp {shlex.quote(held)}; "
        f"while [ ! -e {shlex.quote(go)} ]; do sleep 0.05; done; ",
    )
    sleep, sweep = _sleep_of_its_own()
    task = asyncio.create_task(runtime.open_stream(f"touch {shlex.quote(ran)}; {sleep}"))
    pgid = None
    try:
        async with asyncio.timeout(10):
            while not os.path.exists(held):
                await asyncio.sleep(0.02)
        with open(held) as f:
            pgid = int(f.read())
        assert os.getpgid(pgid) == pgid and pgid > 1
        began = asyncio.get_running_loop().time()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 20)
        assert asyncio.get_running_loop().time() - began < 5
        assert await _group_gone(pgid)
        # A group still there would start the command now.
        open(go, "w").close()
        await asyncio.sleep(0.5)
        assert not os.path.exists(ran)
    finally:
        open(go, "w").close()
        task.cancel()
        if pgid is not None:
            with contextlib.suppress(OSError):
                os.killpg(pgid, signal.SIGKILL)
        await runtime.exec(sweep)


def _held_frame(runtime) -> tuple[str, str]:
    """Hold the frame back until `go` exists; `waiting` says the wrapper waits."""
    root = runtime._dir(None)
    waiting, go = os.path.join(root, "waiting"), os.path.join(root, "go")
    with open(os.path.join(root, "env.sh"), "a") as env_sh:
        env_sh.write(
            f"\ntouch {shlex.quote(waiting)}\n"
            f"while [ ! -e {shlex.quote(go)} ]; do sleep 0.05; done\n"
        )
    return waiting, go


async def test_a_failed_process_listing_still_frees_the_stream(runtime, monkeypatch):
    """Listing the wrapper's children can fail (no descriptor left to open
    /proc): the cancel still ends the wrapper, stops the readers and gives
    up the pipes, and the caller sees its cancel, not the listing's error."""
    streams: list[_local_stream.LocalStream] = []

    class Recorded(_local_stream.LocalStream):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            streams.append(self)

    async def no_listing(parent):
        raise OSError(24, "Too many open files")

    monkeypatch.setattr(_local_stream, "LocalStream", Recorded)
    monkeypatch.setattr(_local_stream, "_children", no_listing)
    waiting, go = _held_frame(runtime)
    sleep, sweep = _sleep_of_its_own()
    task = asyncio.create_task(runtime.open_stream(sleep))
    try:
        async with asyncio.timeout(10):
            while not os.path.exists(waiting):
                await asyncio.sleep(0.02)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 20)
        [stream] = streams
        assert stream._process.returncode is not None
        assert stream._process._transport.is_closing()
        assert stream.returncode is not None or stream._ended.is_set()
        assert all(t.done() for t in stream._tasks)
    finally:
        open(go, "w").close()
        task.cancel()
        await runtime.exec(sweep)


def _held_group(runtime, monkeypatch) -> tuple[str, str]:
    """The command's group writes its id to `held` and waits for `go`
    before its frame goes out."""
    root = runtime._dir(None)
    held, go = os.path.join(root, "held"), os.path.join(root, "go")
    monkeypatch.setattr(
        _ssh_shell,
        "_PIDFILE_SH",
        _ssh_shell._PIDFILE_SH
        + f'echo "$__la_me" > {shlex.quote(held)}.tmp; '
        f"mv {shlex.quote(held)}.tmp {shlex.quote(held)}; "
        f"while [ ! -e {shlex.quote(go)} ]; do sleep 0.05; done; ",
    )
    return held, go


async def _group_of(held: str) -> int:
    async with asyncio.timeout(10):
        while not os.path.exists(held):
            await asyncio.sleep(0.02)
    with open(held) as f:
        pgid = int(f.read())
    assert os.getpgid(pgid) == pgid and pgid > 1
    return pgid


@pytest.mark.parametrize("comes", ["while close waits", "after the pipes are given up"])
async def test_a_group_the_listing_missed_ends_when_its_late_frame_comes(
    runtime, monkeypatch, comes
):
    """A start cancelled once the command's group began, with the listing
    failed: the wrapper's signal does not reach the group, and its frame comes
    only after the signal's wait for it. A frame close still reads brings the
    kill, from the reader that reads it while the pipes are held open; one
    later meets the closed pipe, which ends the group itself."""
    streams: list[_local_stream.LocalStream] = []
    gave_up = asyncio.Event()
    # The pipes are given up only once the test has seen what it waits for.
    release = asyncio.Event()
    frames: list[tuple[int | None, int | None, bool]] = []

    class Recorded(_local_stream.LocalStream):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            streams.append(self)

        async def _group(self):
            pgid = await super()._group()
            gave_up.set()
            return pgid

        def _on_frame(self, line):
            super()._on_frame(line)
            frames.append((self.pgid, self._owed, self._process._transport.is_closing()))

        async def _release(self):
            await release.wait()
            await super()._release()

    async def no_listing(parent):
        raise OSError(24, "Too many open files")

    monkeypatch.setattr(_local_stream, "LocalStream", Recorded)
    monkeypatch.setattr(_local_stream, "_children", no_listing)
    monkeypatch.setattr(_framed_stream, "SIGNAL_FRAME_WAIT_S", 0.2)
    if comes == "after the pipes are given up":
        # Close waits for the end, which the group holding the pipes keeps off.
        monkeypatch.setattr(_streams, "_CLOSE_WAIT_S", 0.5)
        release.set()
    held, go = _held_group(runtime, monkeypatch)
    sleep, sweep = _sleep_of_its_own()
    task = asyncio.create_task(runtime.open_stream(sleep))
    pgid = None
    try:
        pgid = await _group_of(held)
        task.cancel()
        if comes == "while close waits":
            await asyncio.wait_for(gave_up.wait(), 10)
            [stream] = streams
            assert stream.pgid is None
            open(go, "w").close()
            # The live reader took the frame, the pipes still open, and sent
            # the kill it owed; nothing else could have ended the group yet.
            assert await _group_gone(pgid)
            assert frames == [(pgid, signal.SIGKILL, False)]
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 20)
        [stream] = streams
        assert stream._process._transport.is_closing()
        open(go, "w").close()
        assert await _group_gone(pgid)
    finally:
        release.set()
        open(go, "w").close()
        task.cancel()
        if pgid is not None:
            with contextlib.suppress(OSError):
                os.killpg(pgid, signal.SIGKILL)
        await runtime.exec(sweep)


async def test_a_frame_that_comes_while_the_listing_outlasts_close_still_ends_its_group(
    runtime, monkeypatch
):
    """The listing hangs past close's whole budget, and the group's frame
    comes while it does: the group, named and running, gets the kill all
    the same, though the signal that was to send it was cut off."""
    streams: list[_local_stream.LocalStream] = []

    class Recorded(_local_stream.LocalStream):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            streams.append(self)

    held, go = _held_group(runtime, monkeypatch)

    async def hung_listing(parent):
        # The group goes on while the processes are listed, and names itself.
        open(go, "w").close()
        [stream] = streams
        await stream.framed.wait()
        await asyncio.Event().wait()

    monkeypatch.setattr(_local_stream, "LocalStream", Recorded)
    monkeypatch.setattr(_local_stream, "_children", hung_listing)
    monkeypatch.setattr(_streams, "_CLOSE_WAIT_S", 0.5)
    sleep, sweep = _sleep_of_its_own()
    task = asyncio.create_task(runtime.open_stream(sleep))
    pgid = None
    try:
        pgid = await _group_of(held)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 20)
        [stream] = streams
        assert stream.pgid == pgid
        assert await _group_gone(pgid)
    finally:
        open(go, "w").close()
        task.cancel()
        if pgid is not None:
            with contextlib.suppress(OSError):
                os.killpg(pgid, signal.SIGKILL)
        await runtime.exec(sweep)


@pytest.mark.skipif(not os.path.isdir("/proc/self"), reason="lists from /proc only on Linux")
async def test_a_listing_from_proc_that_hangs_is_given_up_in_time(monkeypatch):
    import time as _time

    monkeypatch.setattr(_local_stream, "_LIST_S", 0.2)
    monkeypatch.setattr(_local_stream, "_proc_children", lambda parent: _time.sleep(2) or [(1, 1)])
    began = asyncio.get_running_loop().time()
    assert await _local_stream._children(os.getpid()) == []
    assert asyncio.get_running_loop().time() - began < 1.5


async def test_a_ps_listing_cut_off_by_closes_deadline_is_ended_and_reaped(monkeypatch):
    """Where there is no /proc, ``ps`` lists the processes. Close's deadline
    cancels the listing while ``ps`` hangs: the cancel goes on at once, and
    the ``ps`` it started is ended and reaped, not left behind."""
    started: list[asyncio.subprocess.Process] = []
    spawn = asyncio.create_subprocess_exec

    async def hanging_ps(*args, **kwargs):
        proc = await spawn("sleep", "30", **kwargs)
        started.append(proc)
        return proc

    monkeypatch.setattr(_local_stream.os.path, "isdir", lambda path: False)
    monkeypatch.setattr(_local_stream.asyncio, "create_subprocess_exec", hanging_ps)
    listing = asyncio.ensure_future(_local_stream._children(os.getpid()))
    try:
        # Until the stand-in ps starts, or the listing ends without it (the
        # spawn failed, and ``_children`` answered empty): never past a
        # deadline, whichever.
        deadline = asyncio.get_running_loop().time() + 10
        while not started and not listing.done():
            assert asyncio.get_running_loop().time() < deadline, "ps never started"
            await asyncio.sleep(0.01)
        assert started, f"ps never started; the listing ended with {listing.result()!r}"
        listing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(listing, 1)
        [ps] = started
        assert await asyncio.wait_for(ps.wait(), 5) == -signal.SIGKILL
    finally:
        for proc in started:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()


async def test_a_script_that_cannot_be_encoded_starts_no_bash(runtime, monkeypatch):
    spawned: list[asyncio.subprocess.Process] = []
    spawn = asyncio.create_subprocess_exec

    async def spy(*args, **kwargs):
        proc = await spawn(*args, **kwargs)
        spawned.append(proc)
        return proc

    monkeypatch.setattr(_local_stream.asyncio, "create_subprocess_exec", spy)
    try:
        with pytest.raises(UnicodeEncodeError):
            await runtime.open_stream("echo " + chr(0xDC80))
        assert spawned == []
    finally:
        for proc in spawned:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()


async def test_a_start_that_fails_after_bash_started_ends_and_reaps_it(runtime, monkeypatch):
    spawned: list[asyncio.subprocess.Process] = []
    spawn = asyncio.create_subprocess_exec

    async def spy(*args, **kwargs):
        proc = await spawn(*args, **kwargs)
        spawned.append(proc)
        return proc

    def refused(*args, **kwargs):
        raise RuntimeError("no stream")

    monkeypatch.setattr(_local_stream.asyncio, "create_subprocess_exec", spy)
    monkeypatch.setattr(_local_stream, "LocalStream", refused)
    try:
        with pytest.raises(RuntimeError, match="no stream"):
            await runtime.open_stream("true")
        [bash] = spawned
        assert await asyncio.wait_for(bash.wait(), 5) == -signal.SIGKILL
    finally:
        for proc in spawned:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()


async def test_a_start_that_fails_runs_nothing_of_the_command(runtime, monkeypatch, tmp_path):
    # The stream is set up before the command goes to Bash: one that fails
    # to set up never ran it, however long the failure took.
    import time as _time

    marker = tmp_path / "ran"
    spawned: list[asyncio.subprocess.Process] = []
    spawn = asyncio.create_subprocess_exec

    async def spy(*args, **kwargs):
        proc = await spawn(*args, **kwargs)
        spawned.append(proc)
        return proc

    def slow_refusal(*args, **kwargs):
        _time.sleep(1.0)  # Bash, given the command, would run it by now
        raise RuntimeError("no stream")

    monkeypatch.setattr(_local_stream.asyncio, "create_subprocess_exec", spy)
    monkeypatch.setattr(_local_stream, "LocalStream", slow_refusal)
    try:
        with pytest.raises(RuntimeError, match="no stream"):
            await runtime.open_stream(f"touch {marker}")
        [bash] = spawned
        await asyncio.wait_for(bash.wait(), 5)
        assert not marker.exists()
    finally:
        for proc in spawned:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()


async def test_a_command_that_cannot_be_sent_closes_the_stream(runtime, monkeypatch):
    spawned: list[asyncio.subprocess.Process] = []
    spawn = asyncio.create_subprocess_exec

    async def spy(*args, **kwargs):
        proc = await spawn(*args, **kwargs)
        if args[0] != "bash":
            return proc  # the teardown's process listing
        spawned.append(proc)
        write = proc.stdin.write

        def refused(data):
            # The frame only: the stream's own teardown writes as it may.
            proc.stdin.write = write
            raise ConnectionResetError("pipe closed")

        proc.stdin.write = refused
        return proc

    closed: list[object] = []
    real_close = _local_stream.LocalStream.close

    async def recorded_close(self):
        closed.append(self)
        return await real_close(self)

    monkeypatch.setattr(_local_stream.asyncio, "create_subprocess_exec", spy)
    monkeypatch.setattr(_local_stream.LocalStream, "close", recorded_close)
    try:
        with pytest.raises(ConnectionResetError):
            await runtime.open_stream("true")
        [bash] = spawned
        assert len(closed) == 1
        assert await asyncio.wait_for(bash.wait(), 5) == -signal.SIGKILL
    finally:
        for proc in spawned:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()


async def test_a_release_cut_short_by_its_deadline_still_gives_up_the_pipes(
    runtime, monkeypatch
):
    """A reap that outlasts close's release budget is cut off by it; the
    pipes, which a child outside the group still holds, must go all the
    same."""
    monkeypatch.setattr(_streams, "_CLOSE_WAIT_S", 0.5)
    monkeypatch.setattr(_streams, "_RELEASE_WAIT_S", 0.3)
    command, pid_file = _holder(runtime)
    stream = await runtime.open_stream(command)
    process = stream._process
    real_wait = process.wait
    try:
        assert await asyncio.wait_for(stream.stdout.readline(), 10) == b"apart\n"
        never = asyncio.Event()

        async def hung_wait():
            await never.wait()

        process.wait = hung_wait
        await asyncio.wait_for(stream.close(), 10)
        assert process._transport.is_closing()
    finally:
        process.wait = real_wait
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(process.pid, signal.SIGKILL)
        _kill_holder(pid_file)
        await asyncio.wait_for(real_wait(), 10)
