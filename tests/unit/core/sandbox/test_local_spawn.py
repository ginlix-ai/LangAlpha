"""A local computer's command starts without a fork, and leaves nothing of itself behind."""

import asyncio
import gc
import os
import signal
import sys

import pytest

if sys.platform != "linux":
    pytest.skip("only Linux starts a child this way", allow_module_level=True)

from harness.core.sandbox.providers import _local_spawn

uvloop = pytest.importorskip("uvloop")
pytestmark = pytest.mark.skipif(not _local_spawn._has_pidfd(), reason="no pidfd here")

_forks: list[int] = []
# uvloop runs these around its fork; ``Popen`` only where it cannot use vfork.
os.register_at_fork(before=lambda: _forks.append(os.getpid()))


def run(coro):
    with asyncio.Runner(loop_factory=uvloop.new_event_loop) as runner:
        return runner.run(coro)


async def start(*argv, **kwargs) -> asyncio.subprocess.Process:
    """``start_child`` as ``asyncio.create_subprocess_exec`` is over a loop."""
    loop = asyncio.get_running_loop()
    transport, protocol = await _local_spawn.start_child(
        lambda: asyncio.subprocess.SubprocessStreamProtocol(limit=1 << 16, loop=loop),
        *argv,
        **kwargs,
    )
    return asyncio.subprocess.Process(transport, protocol, loop)


async def _held_after_one() -> tuple[int, int]:
    """``_held`` once the loop has opened what it keeps for its first child."""
    await (await start("true")).communicate()
    await asyncio.sleep(0.05)
    return _held()


def _held() -> tuple[int, int]:
    """This process's descriptors and its children, dead ones included."""
    with open(f"/proc/self/task/{os.getpid()}/children") as f:
        children = f.read().split()
    return len(os.listdir("/proc/self/fd")), len(children)


async def _lets_go(before: tuple[int, int]) -> bool:
    async with asyncio.timeout(10):
        while True:
            gc.collect()
            fds, children = _held()
            if fds <= before[0] and children <= before[1]:
                return True
            await asyncio.sleep(0.02)


@pytest.mark.parametrize("pidfd,forks", [(True, 0), (False, 1)])
def test_a_child_with_its_own_folder_and_session_starts_without_a_fork(
    pidfd, forks, tmp_path, monkeypatch
):
    """Without a pidfd to hear it exit on, the loop starts it as it always did."""
    monkeypatch.setattr(_local_spawn, "_has_pidfd", lambda: pidfd)

    async def spawn() -> bytes:
        proc = await start(
            "pwd",
            env={"PATH": os.environ["PATH"]},
            cwd=tmp_path,
            start_new_session=True,
        )
        out, _ = await proc.communicate()
        return out

    _forks.clear()
    assert run(spawn()).decode().strip() == str(tmp_path)
    assert len(_forks) == forks


def test_children_leave_no_descriptor_and_no_zombie():
    async def one(i: int) -> None:
        proc = await start(
            "sh",
            "-c",
            f"echo {i}; echo err >&2; exit {i % 5}",
        )
        assert await proc.communicate() == (f"{i}\n".encode(), b"err\n")
        assert proc.returncode == i % 5

    async def many() -> bool:
        before = await _held_after_one()
        await asyncio.gather(*(one(i) for i in range(40)))
        return await _lets_go(before)

    assert run(many())


def test_a_start_cancelled_at_any_step_leaves_nothing_running():
    async def cancelled() -> bool:
        before = await _held_after_one()
        for step in range(24):
            starting = asyncio.ensure_future(start("sleep", "60"))
            for _ in range(step % 6):
                await asyncio.sleep(0)
            starting.cancel()
            try:
                proc = await starting
            except asyncio.CancelledError:
                continue
            proc.kill()
            await proc.wait()
        return await _lets_go(before)

    assert run(cancelled())


def test_a_signal_never_goes_to_the_pid_of_a_child_already_reaped():
    """Its pipes stay open for as long as a child of its own holds them, and
    its pid may be another process's by then."""

    async def kill_late() -> int:
        proc = await start(
            "sh",
            "-c",
            "sleep 60 & echo $!; exit 3",
        )
        grandchild = int(await proc.stdout.readline())
        try:
            # Not ``wait()``: before CPython 3.13.15 it held out for the pipes.
            async with asyncio.timeout(10):
                while (code := proc.returncode) is None:
                    await asyncio.sleep(0.01)
            with pytest.raises(ProcessLookupError):
                proc.kill()
        finally:
            os.kill(grandchild, signal.SIGKILL)
        return code

    assert run(kill_late()) == 3


def test_a_signalled_child_reports_the_signal():
    async def killed() -> int:
        proc = await start("sleep", "60")
        proc.kill()
        return await proc.wait()

    assert run(killed()) == -signal.SIGKILL


def test_a_childs_stdin_is_a_socket_so_bash_still_reads_bashrc(tmp_path):
    (tmp_path / ".bashrc").write_text("export FROM_BASHRC=yes\n")

    async def bash() -> bytes:
        proc = await start(
            "bash",
            "-c",
            "[ -S /dev/stdin ] && echo socket $FROM_BASHRC",
            env={"HOME": str(tmp_path), "PATH": os.environ["PATH"]},
        )
        out, _ = await proc.communicate()
        return out

    # Debian's bash is built to read it over a socket; one built without that
    # reads none, and the socket is the part this loop answers for.
    assert run(bash()) in (b"socket yes\n", b"socket\n")


def test_a_child_ignores_nothing_its_server_was_told_to_ignore():
    """``nohup`` starts a server that ignores a hangup, and a shell can never
    trap a signal it was started ignoring."""

    async def ignored() -> int:
        proc = await start("grep", "SigIgn", "/proc/self/status")
        out, _ = await proc.communicate()
        return int(out.split()[1], 16)

    told = (signal.SIGHUP, signal.SIGQUIT)
    before = [signal.signal(s, signal.SIG_IGN) for s in told]
    try:
        assert run(ignored()) == 0
        assert [signal.getsignal(s) for s in told] == [signal.SIG_IGN] * 2
    finally:
        for s, handler in zip(told, before, strict=True):
            signal.signal(s, handler)


def test_a_child_can_be_stopped_with_a_signal_its_server_blocks():
    async def stopped() -> int:
        proc = await start("sleep", "60")
        try:
            proc.terminate()
            return await asyncio.wait_for(proc.wait(), 5)
        finally:
            if proc.returncode is None:
                proc.kill()

    kept = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM})
    try:
        assert run(stopped()) == -signal.SIGTERM
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, kept)


def test_a_child_that_nothing_can_watch_leaves_nothing_behind():
    async def refused() -> bool:
        before = await _held_after_one()
        loop = asyncio.get_running_loop()

        class Refusing:
            def add_reader(self, *_):
                raise OSError("no room")

            def __getattr__(self, name):
                return getattr(loop, name)

        with pytest.raises(OSError, match="no room"):
            _local_spawn._ChildTransport(
                Refusing(), asyncio.SubprocessProtocol(), ("sleep", "60"), False, None, None, None, 0
            )
        return await _lets_go(before)

    assert run(refused())


def test_a_server_told_to_ignore_its_childrens_ends_still_hears_their_exit_codes():
    async def failed() -> int:
        return await (await start("sh", "-c", "sleep 0.1; exit 3")).wait()

    before = signal.signal(signal.SIGCHLD, signal.SIG_IGN)
    try:
        assert run(failed()) == 3
    finally:
        signal.signal(signal.SIGCHLD, before)
