"""A process in an E2B sandbox, started with stdin, its output pushed through
callbacks; and ``exec``'s run of one, its output cut at the cap.

The SDK privates this needs live here alone, as of e2b 2.53.1 (pinned in
pyproject): ``Commands._rpc``, ``Commands._create_handle``,
``Commands._envd_version`` and ``AsyncCommandHandle._stdout_chunks`` and
``_stderr_chunks``.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from typing import TYPE_CHECKING

import structlog
from e2b import AsyncSandbox, CommandExitException
from e2b.connection_config import KEEPALIVE_PING_HEADER, KEEPALIVE_PING_INTERVAL_SEC
from e2b.envd.client_async import as_stream
from e2b.envd.process import process_pb
from e2b.envd.utils import authentication_header
from e2b.envd.versions import ENVD_ENVD_CLOSE
from e2b.sandbox_async.commands.command_handle import AsyncCommandHandle

from harness.core.sandbox.providers._e2b_common import _USER, _exit_status
from harness.core.sandbox.providers._output_cap import CappedOutput
from harness.core.sandbox.providers._streams import FedStream, pid_marked, stream_pid_file
from harness.core.sandbox.runtime import OUTPUT_CAP, ExecResult, StreamProcess

if TYPE_CHECKING:
    from harness.core.sandbox.providers.e2b_runtime import E2BRuntime

logger = structlog.get_logger(__name__)

# How often, at most, an open stream pushes the pause deadline out. A short
# idle window renews more often, at a quarter of it, the runtime's renewal
# slack, so the deadline never comes near while the stream is open.
_KEEP_ALIVE_S = 60
# How long a command the cap killed gets to report its end, and the status it
# reports when that never comes (a child it left still holds its output open):
# SIGKILL's, as the shell reports it.
_KILL_SETTLE_S = 5
_KILLED = 128 + 9


def _closes_stdin(sandbox: AsyncSandbox) -> bool:
    """Whether the sandbox's envd can close a process's stdin, which an older
    template's cannot."""
    return sandbox.commands._envd_version >= ENVD_ENVD_CLOSE


async def _start_plain_bash(
    sandbox: AsyncSandbox,
    command: str,
    *,
    on_stdout: Callable[[str], None],
    on_stderr: Callable[[str], None],
    cwd: str | None = None,
) -> AsyncCommandHandle:
    """Start ``bash -c command`` with stdin, as neither a login nor an
    interactive shell.

    ``commands.run`` always starts ``/bin/bash -l -c``, and a login shell runs
    root's ``~/.bash_profile`` before the command, so a profile or rc file that
    code in the sandbox planted would run first, holding the stream's stdin.
    This stops that, and only that: commands run as root, where such code can
    still read the process's descriptors or replace bash. It is
    ``Commands._start`` of e2b 2.53.1 with only the shell's arguments changed.
    """
    commands = sandbox.commands
    events = as_stream(
        commands._rpc.start(
            process_pb.StartRequest(
                process=process_pb.ProcessConfig(
                    cmd="/bin/bash", args=["--noprofile", "--norc", "-c", command], cwd=cwd
                ),
                stdin=True,
            ),
            headers={
                **authentication_header(commands._envd_version, _USER),
                KEEPALIVE_PING_HEADER: str(KEEPALIVE_PING_INTERVAL_SEC),
            },
            timeout_ms=0,
        )
    )
    return await commands._create_handle(events, "start process", None, on_stdout, on_stderr)


async def _run_plain(sandbox: AsyncSandbox, command: str, timeout: float) -> ExecResult:
    """Run *command* through ``_start_plain_bash`` to its end, output dropped,
    from ``/``: E2B starts a process in its user's home by default, which code
    in the sandbox may have removed, and a process whose directory is gone
    does not start."""
    handle = await _start_plain_bash(
        sandbox, command, on_stdout=lambda _: None, on_stderr=lambda _: None, cwd="/"
    )
    try:
        async with asyncio.timeout(timeout):
            result = await handle.wait()
    except CommandExitException as exc:
        return ExecResult(
            stdout="", stderr=exc.stderr, exit_code=_exit_status(exc.exit_code, exc.error)
        )
    finally:
        with contextlib.suppress(Exception):
            await handle.disconnect()
    return ExecResult(stdout="", stderr="", exit_code=result.exit_code)


async def run_capped(
    sandbox: AsyncSandbox,
    command: str,
    *,
    timeout: float,
    envs: dict[str, str] | None = None,
    cap: int = OUTPUT_CAP,
) -> ExecResult:
    """Run *command* through ``commands.run`` to its end, its stdout and
    stderr kept together in the order they arrive, up to ``cap`` bytes.

    A command that writes past the cap is killed there, and its output ends
    with the notice. A nonzero exit is a result, not an error; a timeout or a
    dropped event stream raises as ``commands.run`` does.
    """
    output = CappedOutput(cap)
    capped = asyncio.Event()
    handle: AsyncCommandHandle | None = None

    # The handle calls this from a task of its own, which cannot run before
    # ``run`` below next awaits, and by then ``handle`` is set. The handle
    # keeps every chunk it hands over, for its result, so each is dropped
    # here once kept.
    def on_output(text: str) -> None:
        assert handle is not None
        handle._stdout_chunks.clear()
        handle._stderr_chunks.clear()
        if output.add(text.encode()):
            capped.set()

    # Started in the task that waits on it: the SDK bounds the event stream by
    # ``timeout`` with a deadline that cancels the task that opened it, which
    # reads that as its TimeoutException only while waiting on the handle, as
    # a foreground run does. Opened here, the deadline would cancel the caller.
    async def run() -> int:
        nonlocal handle
        handle = await sandbox.commands.run(
            command,
            background=True,
            envs=envs or None,
            user=_USER,
            timeout=timeout,
            on_stdout=on_output,
            on_stderr=on_output,
        )
        return await _exit_code(handle)

    ended = asyncio.ensure_future(run())
    cut = asyncio.ensure_future(capped.wait())
    kill_sent = False
    try:
        await asyncio.wait((ended, cut), return_when=asyncio.FIRST_COMPLETED)
        if ended.done():
            exit_code = ended.result()
        else:
            # Output arrived, so the handle is set.
            assert handle is not None
            kill_sent = True
            await _end_command(handle)
            await asyncio.wait((ended,), timeout=_KILL_SETTLE_S)
            exit_code = _KILLED
            if ended.done() and not ended.cancelled() and ended.exception() is None:
                exit_code = ended.result()
    finally:
        # A call that returns or raises before the command ended must not
        # leave it running; the cap above sends its kill once, itself.
        if handle is not None and not kill_sent and not _finished(ended):
            await _end_command(handle)
        cut.cancel()
        ended.cancel()
        await asyncio.wait((cut, ended), timeout=_KILL_SETTLE_S)
        if handle is not None:
            with contextlib.suppress(Exception):
                await handle.disconnect()
    return ExecResult(
        stdout=output.text(), stderr="", exit_code=exit_code, stdout_truncated=output.over
    )


def _finished(ended: asyncio.Future[int]) -> bool:
    """Whether the command ended and reported its status."""
    return ended.done() and not ended.cancelled() and ended.exception() is None


async def _end_command(handle: AsyncCommandHandle) -> None:
    """Kill the command, once, within ``_KILL_SETTLE_S`` and whether or not
    the caller is cancelled meanwhile. A kill that fails is logged, not raised:
    the caller's result or error is the one that counts."""

    async def kill() -> None:
        try:
            async with asyncio.timeout(_KILL_SETTLE_S):
                await handle.kill()
        except Exception as exc:  # noqa: BLE001 - the caller's outcome stands
            logger.warning(
                "Could not kill an E2B command", error=str(exc) or type(exc).__name__
            )

    await asyncio.shield(asyncio.ensure_future(kill()))


async def _exit_code(handle: AsyncCommandHandle) -> int:
    try:
        result = await handle.wait()
    except CommandExitException as exc:
        return _exit_status(exc.exit_code, exc.error)
    return result.exit_code


async def open_e2b_stream(
    runtime: E2BRuntime, command: str, *, keep_awake: bool = True
) -> StreamProcess:
    # Without keep_awake, no renewal: nothing here or in the stream's life
    # calls set_timeout, so an open stream is no activity to E2B. Attaching
    # can still move the deadline once: a runtime not yet attached connects
    # with the window as its timeout, and E2B's connect raises a running
    # sandbox's deadline to that when it is later, never lowers it (e2b
    # 2.53.1, ``AsyncSandbox.connect``). A 152 s follow on E2B left the
    # sandbox's end time where it was, its deadline already past that.
    sandbox = await (runtime.connected_sandbox() if keep_awake else runtime._handle())
    stream: E2BStream | None = None

    # The handle calls these from a task of its own, which cannot run before
    # this coroutine next awaits, and by then ``stream`` is set. The handle
    # also keeps every chunk it hands them, for its result, which would hold
    # all the process ever wrote, so each drops what the handle kept.
    def on_stdout(text: str) -> None:
        assert stream is not None
        stream._handle._stdout_chunks.clear()
        stream._out(text.encode())

    def on_stderr(text: str) -> None:
        assert stream is not None
        stream._handle._stderr_chunks.clear()
        stream._err(text.encode())

    pid_file = stream_pid_file()
    handle = await _start_plain_bash(
        sandbox, pid_marked(command, pid_file), on_stdout=on_stdout, on_stderr=on_stderr
    )
    stream = E2BStream(runtime, pid_file, sandbox, handle, keep_awake=keep_awake)
    return stream


class E2BStream(FedStream):
    """E2B's deadline counts no use it cannot see, and a stream can sit idle
    for as long as a tool runs, so the stream keeps the sandbox up until it
    ends, unless opened without ``keep_awake``. A dropped event stream fails the stream and kills the process:
    envd replays nothing, so a reattach would lose what the process wrote in
    between, and a lost message leaves both ends waiting on each other. A
    signal goes through the same plain bash the stream starts in, since
    ``exec``'s login shell would run a planted profile first, which could
    hold the kill up or skip it.
    """

    def __init__(
        self,
        runtime: E2BRuntime,
        pid_file: str,
        sandbox: AsyncSandbox,
        handle: AsyncCommandHandle,
        *,
        keep_awake: bool = True,
    ) -> None:
        super().__init__(runtime, pid_file)
        self._sandbox = sandbox
        self._handle = handle
        self._spawn(self._follow())
        if keep_awake:
            self._spawn(self._keep_up())

    async def _follow(self) -> None:
        try:
            result = await self._handle.wait()
        except CommandExitException as exc:
            self._end(_exit_status(exc.exit_code, exc.error))
        except Exception as exc:  # noqa: BLE001 - a drop fails the stream
            self._fail(f"its event stream dropped: {str(exc) or type(exc).__name__}")
        else:
            self._end(result.exit_code)

    async def _keep_up(self) -> None:
        while True:
            try:
                async with asyncio.timeout(min(_KEEP_ALIVE_S, self._runtime._window_s / 4)):
                    await self._ended.wait()
                return
            except TimeoutError:
                pass
            try:
                await self._runtime.note_activity()
            except Exception as exc:  # noqa: BLE001 - the next tick tries again
                logger.warning(
                    "Could not keep E2B sandbox up for its stream",
                    sandbox_id=self._runtime.id,
                    error=str(exc) or type(exc).__name__,
                )

    async def _send(self, data: bytes) -> None:
        await self._sandbox.commands.send_stdin(self._handle.pid, data)

    async def _send_eof(self) -> bool:
        if not _closes_stdin(self._sandbox):
            return False
        await self._sandbox.commands.close_stdin(self._handle.pid)
        return True

    async def _run_kill(self, command: str) -> ExecResult:
        return await _run_plain(self._sandbox, command, timeout=10)

    async def _release(self) -> None:
        with contextlib.suppress(Exception):
            await self._handle.disconnect()
