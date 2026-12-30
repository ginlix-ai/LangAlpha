"""Running a command, and streaming a process, on Daytona's second platform."""

from __future__ import annotations

import asyncio
import base64
import codecs
import contextlib
import signal
import uuid
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any

import structlog
from daytona.v2.errors import ConnectionError as DaytonaConnectionError

from harness.core.sandbox.providers._output_cap import CappedOutput, truncation_notice
from harness.core.sandbox.providers._streams import FedStream, pid_marked, stream_pid_file
from harness.core.sandbox.runtime import OUTPUT_CAP, ExecResult, StreamProcess

if TYPE_CHECKING:
    from harness.core.sandbox.providers.daytona_v2_runtime import DaytonaV2Runtime

logger = structlog.get_logger(__name__)

# Every command and file operation runs as root, as on every hosted kind: HOME
# is /root, and packages install into the system Python.
USER = "root"
_BASH = ["/bin/bash", "--noprofile", "--norc", "-c"]

# What of an output comes back with the command's own answer. The daemon keeps a
# process's log in memory and drops its oldest frames, so a large output read
# from it loses its start, and one followed as it is written loses its middle
# (96 MB arrived as 14 to 76 MB, 2026-12-29). A larger one is read from a file
# instead, whole, since what comes back with the answer is already decoded and
# a cut there can fall inside a character.
_INLINE_BLOCKS = 64
_INLINE_BYTES = _INLINE_BLOCKS * 65536
# ``$1`` the command, ``$2`` the file, ``$3`` how much past ``_INLINE_BYTES`` to
# keep. The command writes to a pipe that closes past the last kept byte, which
# ends it there. ``_IN_FILE`` on stderr says the output is in the file, and
# ``_CUT`` that the disk had no room for it, so what came inline is all there
# is; the command's own stderr is part of its output, but the shell may
# complain there.
_IN_FILE = "langalpha-output-in-file"
_CUT = "langalpha-output-cut"
_RUN_SH = (
    'bash -c "$1" 2>&1 | {{ dd bs=65536 count={blocks} iflag=fullblock status=none '
    '| tee "$2"; if [ "${{PIPESTATUS[1]}}" = 0 ]; then head -c "$3" >>"$2"; '
    'else [ "$(head -c 1 | wc -c)" = 0 ]; fi; }}; s=("${{PIPESTATUS[@]}}"); '
    'if [ "${{s[1]}}" != 0 ]; then echo {cut} >&2; rm -f "$2"; '
    'elif [ "$(stat -c %s "$2")" -gt {inline} ]; then echo {mark} >&2; '
    'else rm -f "$2"; fi; exit "${{s[0]}}"'
).format(blocks=_INLINE_BLOCKS, inline=_INLINE_BYTES, mark=_IN_FILE, cut=_CUT)

# How often, at most, an open stream restarts the idle countdown, which a
# process nobody is asking about does not hold.
_KEEP_ALIVE_S = 60
# How often a stream whose connection dropped is followed again from where it
# was before it is given up, and how long it waits between.
_RECONNECTS = 5
_RECONNECT_WAIT_S = 0.5


def exit_status(result: Any) -> int | None:
    """The shell's exit status for how a process ended: 128 plus the number of
    the signal that ended it, else its code; None when Daytona cannot say."""
    if result.exit_code is not None:
        return result.exit_code
    # Names come bare ("KILL"). The sandbox runs Linux, whose numbers differ
    # from this host's on macOS only for signals no process here is ended by.
    number = getattr(signal, f"SIG{result.signal}", None) if result.signal else None
    return None if number is None else 128 + int(number)


async def run_capped(
    runtime: DaytonaV2Runtime,
    command: str,
    *,
    timeout: float,
    env: dict[str, str] | None = None,
    cap: int = OUTPUT_CAP,
) -> ExecResult:
    """Run *command* to its end, stdout and stderr together, up to ``cap`` bytes.

    A nonzero exit is a result; a timeout raises ``TimeoutError``, with the
    command and what it started killed.
    """
    sandbox = runtime.sandbox
    whole = f"/tmp/.langalpha-out-{uuid.uuid4().hex}"
    # One byte past the cap says the output passed it.
    beyond = max(0, cap - _INLINE_BYTES) + 1
    try:
        result = await sandbox.process.run(
            argv=[*_BASH, _RUN_SH, "langalpha", command, whole, str(beyond)],
            user=USER,
            env=env or None,
            execution_timeout=timeout,
        )
    except BaseException:
        runtime.discard_file(whole)
        raise
    if result.reason == "timed_out":
        runtime.discard_file(whole)
        raise TimeoutError(f"Command timed out after {timeout:g} seconds")
    output = CappedOutput(cap)
    if _IN_FILE in result.stderr:
        try:
            async with contextlib.aclosing(runtime.download_file_stream(whole)) as chunks:
                async for chunk in chunks:
                    if output.add(chunk):
                        break
        finally:
            runtime.discard_file(whole)
    else:
        output.add(result.stdout.encode())
    stdout = output.text()
    if cut := _CUT in result.stderr:
        stdout += truncation_notice(cap=_INLINE_BYTES)
    status = exit_status(result)
    if status is None:
        return ExecResult(
            stdout=stdout,
            stderr=f"Daytona lost track of the command ({result.reason})",
            exit_code=-1,
        )
    return ExecResult(
        stdout=stdout, stderr="", exit_code=status, stdout_truncated=output.over or cut
    )


async def open_v2_stream(
    runtime: DaytonaV2Runtime, command: str, *, keep_awake: bool = True
) -> StreamProcess:
    pid_file = stream_pid_file()
    handle = await runtime.sandbox.process.start(
        argv=[*_BASH, pid_marked(command, pid_file)], user=USER, stdin="open"
    )
    return DaytonaV2Stream(runtime, pid_file, handle, keep_awake=keep_awake)


class DaytonaV2Stream(FedStream):
    """A process followed through its log, which a dropped connection resumes
    from its cursor. Output the daemon dropped before it was read fails the
    stream: a lost message leaves both ends waiting on each other. Bytes that
    are not UTF-8 read as U+FFFD, as on every other kind."""

    def __init__(
        self, runtime: DaytonaV2Runtime, pid_file: str, handle: Any, *, keep_awake: bool
    ) -> None:
        super().__init__(runtime, pid_file)
        self._v2_runtime = runtime
        self._handle = handle
        decoder = codecs.getincrementaldecoder("utf-8")
        self._decoders = {"stdout": decoder("replace"), "stderr": decoder("replace")}
        self._spawn(self._follow())
        if keep_awake:
            self._spawn(self._keep_up())

    async def _events(self) -> AsyncIterator[Any]:
        """The log's events, across dropped connections."""
        cursor: str | None = None
        drops = 0
        while True:
            try:
                async for event in self._handle.stream_logs(cursor=cursor, encoding="base64"):
                    drops = 0
                    if event.type == "log":
                        cursor = event.frame.cursor
                    yield event
                return
            except (DaytonaConnectionError, ConnectionError):
                drops += 1
                if drops > _RECONNECTS:
                    raise
                await asyncio.sleep(_RECONNECT_WAIT_S * drops)

    async def _follow(self) -> None:
        result = None
        try:
            async for event in self._events():
                if event.type == "log":
                    self._take(event.frame.channel, base64.b64decode(event.frame.data))
                elif event.type == "warning":
                    self._fail("Daytona dropped output before it was read")
                    return
                elif event.type == "state":
                    result = event.result
            if result is None:
                result = await self._handle.wait(timeout=10)
        except Exception as exc:  # noqa: BLE001 - a drop fails the stream
            self._fail(f"its log could not be followed: {str(exc) or type(exc).__name__}")
            return
        for channel in self._decoders:
            self._take(channel, b"", final=True)
        self._end(exit_status(result))

    def _take(self, channel: str, data: bytes, *, final: bool = False) -> None:
        channel = "stderr" if channel == "stderr" else "stdout"
        text = self._decoders[channel].decode(data, final)
        (self._err if channel == "stderr" else self._out)(text.encode())

    async def _keep_up(self) -> None:
        period = min(_KEEP_ALIVE_S, self._v2_runtime.idle_window_s / 4)
        while True:
            try:
                async with asyncio.timeout(period):
                    await self._ended.wait()
                return
            except TimeoutError:
                pass
            try:
                await self._v2_runtime.note_activity()
            except Exception as exc:  # noqa: BLE001 - the next tick tries again
                logger.warning(
                    "Could not keep Daytona sandbox up for its stream",
                    sandbox_id=self._runtime.id,
                    error=str(exc) or type(exc).__name__,
                )

    async def _send(self, data: bytes) -> None:
        await self._handle.write_stdin(data)

    async def _send_eof(self) -> bool:
        await self._handle.close_stdin()
        return True

    async def _release(self) -> None:
        # Its log stays in the sandbox's memory until the record goes.
        with contextlib.suppress(Exception):
            await self._handle.delete()
