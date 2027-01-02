"""Reads fanned out a few at a time."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable
from typing import TypeVar

T = TypeVar("T")
R = TypeVar("R")

#: How many run at once: each may hold a pooled connection, which every
#: request in the process shares.
AT_ONCE = 4


async def gather_bounded(
    fn: Callable[[T], Awaitable[R]],
    items: Iterable[T],
    *,
    at_once: int = AT_ONCE,
    return_exceptions: bool = False,
) -> list[R]:
    """``fn`` of each item, in their order, ``at_once`` at a time;
    exceptions as ``asyncio.gather`` raises or returns them."""
    room = asyncio.Semaphore(at_once)
    raised = False

    async def one(item: T) -> R:
        nonlocal raised
        async with room:
            # Once one has raised, those still waiting for room do not start.
            if raised:
                raise asyncio.CancelledError
            try:
                return await fn(item)
            except BaseException:
                raised = not return_exceptions
                raise

    return await asyncio.gather(*map(one, items), return_exceptions=return_exceptions)
