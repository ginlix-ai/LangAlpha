"""A framed process on an SSH computer, streamed over a channel of its own.

What it shares with a local stream is ``FramedStream``'s. A signal goes to
the group over another channel, in the kill slot kept for it, and closing
the channel gives its command slot back.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
from collections.abc import Awaitable, Callable
from typing import Any

from harness.core.sandbox.providers._framed_stream import FramedStream
from harness.core.sandbox.providers._ssh_transport import Link
from harness.core.sandbox.runtime import SandboxRuntime

# How long a signal may take, its channel's open included.
_KILL_S = 20.0
# How long the exit status may take to land after both outputs ended.
_STATUS_WAIT_S = 5.0


class SSHStream(FramedStream):
    """A stream whose signals go over *kill_link*, whichever connection to
    the machine is up."""

    def __init__(
        self,
        runtime: SandboxRuntime,
        process: Any,
        *,
        host: str,
        kill_link: Callable[[], Awaitable[Link]],
    ) -> None:
        self._kill_link = kill_link
        super().__init__(runtime, process, host=host)

    async def _exit_status(self) -> int | None:
        """The script's status, which is the command's: its shell exits as
        ``wait`` reports the group, 128 plus the signal for one a signal ended."""
        with contextlib.suppress(Exception):
            async with asyncio.timeout(_STATUS_WAIT_S):
                await self._process.wait_closed()
        process = self._process
        if process.exit_signal is not None:
            number = getattr(signal, f"SIG{process.exit_signal[0]}", None)
            return None if number is None else 128 + number
        return process.exit_status

    async def _signal(self, name: str) -> None:
        """Signal *name* (TERM, KILL) to the group, over whichever connection
        to the machine is up, so a stream whose own was lost still ends it."""
        # A frame on its way is waited for, as on a local stream. One that
        # never comes is a script still short of the command, which the
        # channel's close is left to end.
        if await self._group() is None:
            if not self._ended.is_set():
                self._not_killed("it never named its process group")
            return
        try:
            async with asyncio.timeout(_KILL_S):
                link = await self._kill_link()
                result = await link.run(
                    f"kill -{name} -- -{self.pgid}", timeout=_KILL_S, kill=True
                )
        except Exception as exc:  # noqa: BLE001 - a process no one can signal fails the stream
            self._not_killed(str(exc) or type(exc).__name__)
            return
        # kill's own 1 is a group already gone, which the readers see end.
        if result.exit_code is None:
            self._not_killed("the kill's channel closed before it said how it went")

    async def _release(self) -> None:
        """Close the channel, which gives its command slot back."""
        self._process.close()
        await self._process.wait_closed()
