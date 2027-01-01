"""A borrowed segment is read only as far as the viewer may read its thread now."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.services.forks.segments import SegmentState
from src.server.services.history.replay import borrowed

ACCESS = "src.server.services.shared_workspaces.access.thread_access"


async def _asked(access: AsyncMock) -> AsyncMock:
    """The segment read one borrowed thread led to, under ``access``."""
    read = AsyncMock(return_value=(SegmentState("shown", 1), None))
    borrow = SimpleNamespace(ancestors=(SimpleNamespace(thread_id="source"),), turn_base=0)
    with patch(ACCESS, access), patch.object(borrowed, "read_segment", read):
        await borrowed._BorrowedRead(
            SimpleNamespace(thread_id="fork"), borrow, "viewer", "auto"
        )._state(0)
    assert access.await_args.args == ("source", "viewer")
    return read


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("refusal", "readable"),
    [(None, True), (HTTPException(403), False), (HTTPException(404), False)],
    ids=["may_read", "forbidden", "not_found"],
)
async def test_a_segment_is_read_as_its_threads_access_says(refusal, readable):
    read = await _asked(AsyncMock(side_effect=refusal))
    assert read.await_args.kwargs["readable"] is readable


@pytest.mark.asyncio
async def test_a_failed_access_read_is_not_a_refusal():
    with pytest.raises(ConnectionError):
        await _asked(AsyncMock(side_effect=ConnectionError))
