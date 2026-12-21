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
