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
    fn: Callable[[T], Awaitable[R]], items: Iterable[T], *, return_exceptions: bool = False
) -> list[R]:
    """``fn`` of each item, in their order, :data:`AT_ONCE` at a time;
    exceptions as ``asyncio.gather`` raises or returns them."""
    room = asyncio.Semaphore(AT_ONCE)

    async def one(item: T) -> R:
        async with room:
            return await fn(item)

    return await asyncio.gather(*map(one, items), return_exceptions=return_exceptions)
