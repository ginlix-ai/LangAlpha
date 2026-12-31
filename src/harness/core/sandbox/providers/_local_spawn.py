"""Starting a local computer's commands without forking the server.

On Linux the server runs on uvloop, which starts a child with a plain ``fork``.
That copies the page tables of the whole process and holds the loop, and with
it every stream on the worker, while it does: longer the more memory the worker
has touched. ``subprocess.Popen`` starts one with ``vfork``, which copies
nothing, so here it starts the child and uvloop reads its pipes.

Linux alone: on macOS uvloop starts a child with ``posix_spawn``, and ``Popen``
forks as soon as it is asked for a folder or a session of the child's own.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import os
import signal
import socket
import subprocess
import sys
import threading
from asyncio.base_subprocess import BaseSubprocessTransport
from collections.abc import Iterator
from typing import Any


class _Popen(subprocess.Popen):
    """``Popen`` without what a library wrapped around it: Sentry's adds its
    trace to the child's environment, which here is the caller's to choose,
    and the command line to its breadcrumbs."""

    __init__ = inspect.unwrap(subprocess.Popen.__init__)


@contextlib.contextmanager
def _ignoring_nothing() -> Iterator[None]:
    """A child inherits what its parent ignores, and a shell can never trap
    it: a hangup, when ``nohup`` started the server. uvloop's start resets
    those, as an exec does to a signal that is handled. So here each has a
    handler that does nothing until the child runs, which ``Popen`` waits for.
    Only the main thread, which the server's loop is on, may set one."""
    kept = []
    if threading.current_thread() is threading.main_thread():
        # Popen itself resets the two Python ignores.
        kept = [
            s
            for s in signal.valid_signals() - {signal.SIGPIPE, signal.SIGXFSZ}
            if signal.getsignal(s) is signal.SIG_IGN
        ]
    try:
        for s in kept:
            signal.signal(s, lambda *_: None)
        yield
    finally:
        for s in kept:
            signal.signal(s, signal.SIG_IGN)


class _ChildTransport(BaseSubprocessTransport):
    """asyncio's own subprocess transport, over pipes uvloop reads.

    A pipe here is a socket pair, as uvloop's is. Bash reads ``~/.bashrc``
    when its stdin is a socket, so on a local computer a PATH set there
    reaches commands only over one.
    """

    def _start(
        self,
        args: Any,
        shell: bool,
        stdin: Any,
        stdout: Any,
        stderr: Any,
        bufsize: int,
        **kwargs: Any,
    ) -> None:
        pairs: list[tuple[socket.socket, socket.socket]] = []
        try:
            for _ in range(3):
                pairs.append(socket.socketpair())
            with _ignoring_nothing():
                proc = _Popen(
                    args,
                    shell=shell,
                    stdin=pairs[0][1],
                    stdout=pairs[1][1],
                    stderr=pairs[2][1],
                    bufsize=bufsize,
                    **kwargs,
                )
            try:
                pidfd = os.pidfd_open(proc.pid)
                try:
                    self._loop.add_reader(pidfd, self._reap, self._loop, proc, pidfd)
                except BaseException:
                    os.close(pidfd)
                    raise
            except BaseException:
                # Out of descriptors, say. Nothing would hear it exit.
                proc.kill()
                proc.wait()
                raise
        except BaseException:
            for end, _ in pairs:
                end.close()
            raise
        finally:
            for _, end in pairs:
                end.close()
        proc.stdin, proc.stdout, proc.stderr = (ours for ours, _ in pairs)
        self._proc = proc

    def _reap(
        self, loop: asyncio.AbstractEventLoop, proc: subprocess.Popen, pidfd: int
    ) -> None:
        loop.remove_reader(pidfd)
        os.close(pidfd)
        self._process_exited(proc.poll())

    async def _connect_pipes(self, waiter: asyncio.Future | None) -> None:
        await super()._connect_pipes(waiter)
        if self._closed:
            # Closed while they were being connected, by a cancelled start.
            for proto in self._pipes.values():
                if proto is not None:
                    proto.pipe.close()

    def send_signal(self, sig: int) -> None:
        # Its pid may be another process's once it was reaped, which can be
        # long before a child of its own lets its pipes go.
        if self._returncode is not None:
            raise ProcessLookupError
        self._proc.send_signal(sig)


def _has_pidfd() -> bool:
    """Whether a child's exit can be heard; not on an old or sandboxed kernel."""
    try:
        os.close(os.pidfd_open(os.getpid()))
    except (AttributeError, OSError):
        return False
    return True


async def start_child(
    protocol_factory: Any, *argv: str, **kwargs: Any
) -> tuple[asyncio.SubprocessTransport, Any]:
    """``loop.subprocess_exec`` with a pipe for each of the child's streams."""
    loop = asyncio.get_running_loop()
    pipe = subprocess.PIPE
    # asyncio's own loop starts a child with ``Popen`` already.
    if (
        sys.platform != "linux"
        or isinstance(loop, asyncio.BaseEventLoop)
        or not _has_pidfd()
        # The kernel would reap the child itself and its exit code be lost;
        # the loop's own start sets a handler first.
        or signal.getsignal(signal.SIGCHLD) is signal.SIG_IGN
        # A child inherits what this thread blocks, and could then not be
        # stopped with it. ``Popen`` cannot clear that; the loop's own start does.
        or signal.pthread_sigmask(signal.SIG_BLOCK, ())
    ):
        return await loop.subprocess_exec(
            protocol_factory, *argv, stdin=pipe, stdout=pipe, stderr=pipe, **kwargs
        )
    protocol = protocol_factory()
    connected = loop.create_future()
    transport = _ChildTransport(
        loop, protocol, argv, False, pipe, pipe, pipe, 0, waiter=connected, **kwargs
    )
    try:
        await connected
    except BaseException:
        transport.close()
        raise
    return transport, protocol
