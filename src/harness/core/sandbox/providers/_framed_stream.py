"""A framed script's process on a machine computer, streamed both ways.

The command runs framed as ``exec`` runs one (``framed_script``): in the
computer's root, with its env, as a process group recorded under ``execs/``,
which the computer's stop ends. The script reaches bash ahead of the
command's stdin (``PIPED_BOOT``), and the frame's lines, with whatever a
login shell printed before them, come off the front of each output. A
subclass supplies the channel: its exit status, signals and release.
"""

from __future__ import annotations

import asyncio
import codecs
import contextlib
from abc import abstractmethod
from collections.abc import Callable
from typing import Any

from harness.core.sandbox.providers._ssh_shell import (
    FRAME_BEGIN,
    FRAME_MARK,
    FRAME_PGID,
    FRAME_STOPPED,
)
from harness.core.sandbox.providers._streams import FedStream
from harness.core.sandbox.runtime import SandboxRuntime

# How far into an output the frame's line is looked for, as FramedResult.parse
# looks; past it everything is the command's.
_NOISE_MAX = 1 << 16
# How long the frame's group line may take after the process starts: the
# script reads the computer's state and env first.
FRAME_WAIT_S = 30.0
# How long a signal sent before the frame waits for it to name the group:
# well inside close's own budget (``_streams._CLOSE_WAIT_S``), which would
# otherwise cut the wait off and the kill with it.
SIGNAL_FRAME_WAIT_S = 5.0
_CHUNK = 64 * 1024


class _Front:
    """Takes what the login shell printed, and the frame's own line, off the
    front of one output, however it is split; ``noise`` is what came before."""

    def __init__(
        self, prefix: bytes, on_line: Callable[[bytes], None] | None = None
    ) -> None:
        self._prefix = prefix
        self._on_line = on_line
        self._head = bytearray()
        self._scanned = 0
        self.done = False
        self.noise = b""

    @property
    def held(self) -> int:
        return len(self._head)

    def feed(self, data: bytes) -> bytes:
        """The part of *data* that is the command's own output."""
        if self.done:
            return data
        self._head += data
        while (end := self._head.find(b"\n", self._scanned)) >= 0:
            line = bytes(self._head[self._scanned : end])
            if line.startswith(self._prefix):
                self.done = True
                self.noise = bytes(self._head[: self._scanned])
                rest = bytes(self._head[end + 1 :])
                self._head.clear()
                if self._on_line is not None:
                    self._on_line(line)
                return rest
            self._scanned = end + 1
        return self.flush() if len(self._head) > _NOISE_MAX else b""

    def flush(self) -> bytes:
        """What was held, once no frame line is coming."""
        if self.done:
            return b""
        self.done = True
        out = bytes(self._head)
        self._head.clear()
        return out


class FramedStream(FedStream):
    """``pgid`` is the command's group once the frame names it; ``stopped``
    says the script found the computer stopped and ran nothing. ``framed`` is
    set once either is known or the stream ended."""

    def __init__(self, runtime: SandboxRuntime, process: Any, *, host: str) -> None:
        super().__init__(runtime, pid_file="")
        self._process = process
        self._host = host
        self.pgid: int | None = None
        self.stopped = False
        self.framed = asyncio.Event()
        self._out_front = _Front(FRAME_BEGIN.rstrip(b"\n"))
        self._err_front = _Front(FRAME_MARK, self._on_frame)
        self._spawn(self._read())

    @property
    def noise(self) -> str:
        """What the login shell wrote to stderr before the frame."""
        return self._err_front.noise.decode(errors="replace").strip()

    async def wait_framed(self) -> None:
        """Wait for the frame, so the stream knows its group (or that the
        computer was stopped).

        Raises:
            TimeoutError: The frame did not come within ``FRAME_WAIT_S``; the
                stream is closed.
        """
        try:
            async with asyncio.timeout(FRAME_WAIT_S):
                await self.framed.wait()
        except BaseException:
            await self.close()
            raise

    async def _group(self) -> int | None:
        """The command's group, waiting up to ``SIGNAL_FRAME_WAIT_S`` for a
        frame still on its way; None for a stream that never names one."""
        if self.pgid is None and not self._ended.is_set():
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(SIGNAL_FRAME_WAIT_S):
                    await self.framed.wait()
        return self.pgid

    def _on_frame(self, line: bytes) -> None:
        value = line[len(FRAME_PGID) :]
        if line.startswith(FRAME_PGID) and value.isdigit():
            self.pgid = int(value)
        self.stopped = line.startswith(FRAME_STOPPED)
        self.framed.set()

    def _held(self) -> int:
        return self._out_front.held + self._err_front.held

    def _end(self, returncode: int | None) -> None:
        super()._end(returncode)
        self.framed.set()

    async def _pump(
        self, source: Any, front: _Front, reader: asyncio.StreamReader
    ) -> None:
        """Feed *reader* as bytes arrive, decoded as the other providers
        decode theirs: bytes that are not UTF-8 read as U+FFFD."""
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        while chunk := await source.read(_CHUNK):
            self._feed(reader, decoder.decode(front.feed(chunk)).encode())
        self._feed(reader, decoder.decode(front.flush(), final=True).encode())

    async def _read(self) -> None:
        try:
            await asyncio.gather(
                self._spawn(
                    self._pump(self._process.stdout, self._out_front, self.stdout)
                ),
                self._spawn(
                    self._pump(self._process.stderr, self._err_front, self.stderr)
                ),
            )
        except Exception as exc:  # noqa: BLE001 - a lost channel fails the stream
            self._fail(
                f"lost the channel to {self._host}: {str(exc) or type(exc).__name__}"
            )
            return
        status = await self._exit_status()
        if status is None:
            self._fail(f"its channel to {self._host} closed without an exit status")
        else:
            self._end(status)

    @abstractmethod
    async def _exit_status(self) -> int | None:
        """The script's status, which is the command's, once both outputs
        ended; None if the channel never said."""

    async def _send(self, data: bytes) -> None:
        self._process.stdin.write(data)
        await self._process.stdin.drain()

    async def _send_eof(self) -> bool:
        self._process.stdin.write_eof()
        return True
