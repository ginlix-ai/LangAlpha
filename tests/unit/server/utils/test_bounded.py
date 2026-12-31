import asyncio

import pytest

from src.server.utils.bounded import AT_ONCE, gather_bounded


@pytest.mark.asyncio
async def test_only_a_few_run_at_once_and_the_results_keep_their_order():
    running = most = 0

    async def read(n: int) -> int:
        nonlocal running, most
        running += 1
        most = max(most, running)
        await asyncio.sleep(0.001 * (n % 3))
        running -= 1
        if n == 5:
            raise ValueError(n)
        return n

    found = await gather_bounded(read, range(20), return_exceptions=True)

    assert most == AT_ONCE
    assert isinstance(found[5], ValueError)
    assert [n for n in found if n is not found[5]] == [n for n in range(20) if n != 5]


@pytest.mark.asyncio
async def test_one_that_raises_leaves_the_rest_unstarted():
    started = []

    async def read(n: int) -> None:
        started.append(n)
        await asyncio.sleep(0)
        raise ValueError(n)

    with pytest.raises(ValueError):
        await gather_bounded(read, range(50))
    await asyncio.sleep(0.01)
    assert len(started) == AT_ONCE


@pytest.mark.asyncio
async def test_a_cancelled_caller_leaves_each_read_to_clean_up():
    cleaned = []

    async def read(n: int) -> None:
        try:
            await asyncio.sleep(60)
        finally:
            await asyncio.sleep(0.001 * n)
            cleaned.append(n)

    caller = asyncio.ensure_future(gather_bounded(read, range(AT_ONCE)))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    await asyncio.sleep(0.02)
    assert sorted(cleaned) == list(range(AT_ONCE))
