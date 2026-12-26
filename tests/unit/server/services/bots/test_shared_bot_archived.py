"""What follows a reset's or a move's commit."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.server.services.bots import shared


@pytest.mark.asyncio
async def test_a_thread_whose_work_cannot_be_ended_fails_neither_the_rest_nor_the_reset(monkeypatch):
    """The bot is started over by then, and asking again finds no thread to
    archive, so an error would report a change that stands."""
    ended = []

    async def end(*, thread_id, **_):
        if thread_id == "t-0":
            raise RuntimeError("redis away")
        ended.append(thread_id)

    monkeypatch.setattr("src.server.services.thread_archive.thread_archived", AsyncMock(side_effect=end))
    archived = [{"thread_id": f"t-{n}", "workspace_id": "w"} for n in range(9)]

    await shared._end_archived(SimpleNamespace(holder_id="shared-x", org_id="o"), archived)

    assert sorted(ended) == [f"t-{n}" for n in range(1, 9)]
