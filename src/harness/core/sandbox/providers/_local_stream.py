"""A framed process on this machine, streamed over pipes of its own.

What it shares with an SSH stream is ``FramedStream``'s. The channel is a
child process, and a signal is ``os.killpg``, with no channel to open.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal

import structlog

from harness.core.sandbox.providers._framed_stream import FramedStream
from harness.core.sandbox.providers._ssh_shell import PIPED_BOOT
from harness.core.sandbox.runtime import SandboxRuntime

logger = structlog.get_logger(__name__)

_REAP_S = 5.0
# How long a kill goes on until its group is gone.
_REKILL_S = 1.0
# How long listing the processes may take: with the frame's wait after it,
# well inside close's own budget (``_streams._CLOSE_WAIT_S``).
_LIST_S = 2.0


class LocalStream(FramedStream):
    """A stream over a child process of the server's.

    ``_owed`` is a signal sent before the frame that may not have reached the
    command's group, which gets it once the frame names the group, and again
    at release for a kill. A frame written once the pipes are given up meets
    a closed pipe instead, which ends the group before the command runs."""

    _owed: int | None = None

    async def _exit_status(self) -> int | None:
        """The script's status, which is the command's; 128 plus the signal
        for a shell that a signal ended itself."""
        code = await self._process.wait()
        return 128 - code if code < 0 else code

    async def _signal(self, name: str) -> None:
        number = getattr(signal, f"SIG{name}")
        if self.pgid is None and not self._ended.is_set():
            await self._signal_before_frame(number)
        if await self._group() is None:
            if not self.framed.is_set():
                # The frame is late, so a group may have begun that the
                # listing missed and the wrapper's signal does not reach.
                self._owed = number
            return
        try:
            os.killpg(self.pgid, number)
        except ProcessLookupError:
            return  # already gone, which the readers see end
        except OSError as exc:
            self._not_killed(str(exc))
            return
        if number == signal.SIGKILL:
            await _rekill(self.pgid)

    async def _signal_before_frame(self, number: int) -> None:
        """Signal a stream whose frame has not come (a start cancelled, say).

        The wrapper may still be reading the computer's env, or have started
        the command's group, which its own signal does not reach, without the
        frame that names it out yet. So the wrapper's group is stopped first,
        which keeps it from starting one after this; every child it already
        has is signalled, with the group it leads, and then the wrapper. A
        group the listing missed (one that failed, say) is signalled when its
        frame comes, however late.
        """
        process = self._process
        if process.returncode is not None:
            return  # the wrapper is gone, and its pid may be someone else's
        wrapper = process.pid
        try:
            os.killpg(wrapper, signal.SIGSTOP)
        except (ProcessLookupError, PermissionError):
            return
        # Owed until the group is known to have it: a frame that comes while
        # the processes are listed gets it as it lands, and a release after
        # close's budget cut this off still kills again.
        self._owed = number
        try:
            children = await _children(wrapper)
        except OSError as exc:
            # Out of descriptors, say: the wrapper's own group is still
            # signalled below, and the teardown goes on.
            logger.warning(
                "Could not list a stream's processes",
                sandbox_id=self._runtime.id,
                error=str(exc) or type(exc).__name__,
            )
            children = []
        groups: set[int] = set()
        for pid, pgid in children:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, number)
            # The command's group is its first process's pid, which a child
            # that has not called setpgid yet is about to lead.
            groups.update(g for g in (pid, pgid) if g != wrapper)
        for group in groups:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(group, number)
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(wrapper, number)
        if number == signal.SIGKILL:
            for group in groups:
                await _rekill(group)
            return
        # Any other signal waits on a stopped process until it goes on.
        for group in (wrapper, *groups):
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(group, signal.SIGCONT)

    def _on_frame(self, line: bytes) -> None:
        super()._on_frame(line)
        if self._owed is not None and self.pgid is not None:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(self.pgid, self._owed)
            if self._owed == signal.SIGKILL:
                # The frame comes as the command starts, whose fork a kill
                # can miss (``_rekill``).
                self._spawn(_rekill(self.pgid))

    async def _release(self) -> None:
        """End the shell around the command if it is still there, reap it, and
        give up the pipes."""
        process = self._process
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(process.pid, signal.SIGKILL)
        try:
            with contextlib.suppress(Exception):
                async with asyncio.timeout(_REAP_S):
                    if self._owed == signal.SIGKILL and self.pgid is not None:
                        await _rekill(self.pgid)
                    await process.wait()
        finally:
            # Closing its transport gives up the pipes a child outside the
            # group may still hold, which would otherwise stay open until the
            # loop ends; a caller's deadline that cut the wait short too.
            # Process keeps the transport private, and has no other way to
            # say so.
            process._transport.close()  # type: ignore[attr-defined]


async def _rekill(pgid: int) -> None:
    """Kill group *pgid* again until it is gone.

    A kill that lands while the group forks can miss the new child (on macOS
    it does, when the frame arrives just as the command starts). While the
    group has a member its id is not reused. macOS refuses a group left with
    only zombies (EPERM), which is gone as well.
    """
    with contextlib.suppress(ProcessLookupError, PermissionError, TimeoutError):
        async with asyncio.timeout(_REKILL_S):
            while True:
                await asyncio.sleep(0.05)
                os.killpg(pgid, signal.SIGKILL)


#: Waits on ``ps`` helpers a cancel gave up, kept until they end.
_reaping: set[asyncio.Future] = set()


async def _children(parent: int) -> list[tuple[int, int]]:
    """The pid and group of each process whose parent is *parent*: from
    /proc where there is one, else from ps (macOS), within ``_LIST_S``.
    Empty when neither can say in time."""
    if os.path.isdir("/proc/self"):
        # A thread cannot be stopped, but it is no longer waited for.
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(_proc_children, parent), _LIST_S
            )
        except TimeoutError:
            return []
    try:
        ps = await asyncio.create_subprocess_exec(
            "ps",
            "-axo",
            "pid=,ppid=,pgid=",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
    except OSError:
        return []
    try:
        async with asyncio.timeout(_LIST_S):
            out, _ = await ps.communicate()
    except BaseException as exc:
        # Given up, by its own deadline or by close's: ps is ended either
        # way. Its own is waited for here; close's cancel goes on at once,
        # and ps is reaped behind it.
        with contextlib.suppress(ProcessLookupError):
            ps.kill()
        if isinstance(exc, TimeoutError):
            await ps.wait()
            return []
        reaping = asyncio.ensure_future(ps.wait())
        _reaping.add(reaping)
        reaping.add_done_callback(_reaping.discard)
        raise
    found = []
    for line in out.decode(errors="replace").splitlines():
        fields = line.split()
        if len(fields) == 3 and all(f.isdigit() for f in fields):
            pid, ppid, pgid = map(int, fields)
            if ppid == parent:
                found.append((pid, pgid))
    return found


def _proc_children(parent: int) -> list[tuple[int, int]]:
    found = []
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        try:
            with open(f"/proc/{entry.name}/stat", "rb") as f:
                stat = f.read()
        except OSError:
            continue  # gone since the listing
        # After the command name, which may hold spaces and parens: state,
        # ppid, pgrp.
        fields = stat[stat.rfind(b")") + 2 :].split()
        if len(fields) >= 3 and int(fields[1]) == parent:
            found.append((int(entry.name), int(fields[2])))
    return found


async def start_local_stream(
    runtime: SandboxRuntime, script: str, *, env: dict[str, str], cwd: str, host: str
) -> LocalStream:
    """Start the framed *script* in a session of its own, the script ahead of
    the command's stdin. The stream returned has not seen its frame yet.
    The frame is built before Bash starts, so a script that cannot be
    encoded (a lone surrogate) starts nothing, and sent only once the
    stream is set up, so a setup that fails ends and reaps a Bash that ran
    nothing; a frame that cannot be sent closes the stream."""
    frame = script.encode() + b"\0"
    process = await asyncio.create_subprocess_exec(
        "bash",
        "-c",
        PIPED_BOOT,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
        cwd=cwd,
        start_new_session=True,
    )
    try:
        assert process.stdin is not None
        # Bash runs the command as soon as it reads the frame, in a group of
        # its own that killing Bash does not reach: nothing may fail after.
        stream = LocalStream(runtime, process, host=host)
    except BaseException:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(process.pid, signal.SIGKILL)
        reaping = asyncio.ensure_future(process.wait())
        _reaping.add(reaping)
        reaping.add_done_callback(_reaping.discard)
        raise
    try:
        process.stdin.write(frame)
    except BaseException:
        await stream.close()
        raise
    return stream
