"""Work an async vendor client must finish though its caller has gone.

``close_when_dropped`` closes a client whose owner was let go without
``close``, and ``shielded`` finishes a cleanup its caller was cancelled during.

A provider is dropped unclosed where work may still hold it: a retired session
stays with the turns and subagents using it, and is let go only when the last
of them, and of the runtimes it made (which hold the owner), is. The client is
closed then, rather than left to its HTTP library, which only warns of an open
session.
"""

from __future__ import annotations

import asyncio
import contextlib
import weakref
from collections.abc import Awaitable, Callable

import structlog

logger = structlog.get_logger(__name__)

# The closes still running, held so none is collected mid-close.
_closing: set[asyncio.Task[None]] = set()


def close_when_dropped(owner: object, aclose: Callable[[], Awaitable[None]]) -> weakref.finalize:
    """Run *aclose* once *owner* is collected, unless the finalizer is detached.

    The collector runs on whichever thread collects, so the close is handed to
    the loop this is called on, whose sessions it closes; with that loop gone,
    or none running here, there is nothing to close them on. *aclose* must not
    hold *owner*, which it would keep alive.
    """
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    finalizer = weakref.finalize(owner, _close_dropped, aclose, loop)
    finalizer.atexit = False
    return finalizer


def _close_dropped(
    aclose: Callable[[], Awaitable[None]], loop: asyncio.AbstractEventLoop | None
) -> None:
    if loop is not None:
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(_start_close, aclose)


def _start_close(aclose: Callable[[], Awaitable[None]]) -> None:
    task = asyncio.get_running_loop().create_task(_aclose_quietly(aclose))
    _closing.add(task)
    task.add_done_callback(_closing.discard)


async def _aclose_quietly(aclose: Callable[[], Awaitable[None]]) -> None:
    try:
        await aclose()
    except Exception as e:  # noqa: BLE001 - nothing holds the client to act on it
        logger.debug("Failed to close a dropped sandbox client", error=str(e))


async def shielded[T](work: Awaitable[T]) -> T:
    """Run *work* to its end even when the caller is cancelled.

    Waited on when cancelled, so a cancelled create still cleans up what it
    made before the caller closes the client.
    """
    task = asyncio.ensure_future(work)
    task.add_done_callback(lambda t: t.cancelled() or t.exception())
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            # A second one, as when a shutdown meets a timeout, waits as well.
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait({task})
        raise
