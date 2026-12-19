"""The query row's skills follow what the turn activated, not START's guess."""

from __future__ import annotations

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest

from src.server.handlers.chat import agent_run

pytestmark = pytest.mark.asyncio


@asynccontextmanager
async def _conn():
    yield "conn"


@pytest.fixture
def write():
    with (
        patch.object(agent_run, "get_db_connection", _conn),
        patch.object(agent_run, "set_run_query_metadata", AsyncMock()) as setter,
    ):
        yield setter


async def test_a_guess_that_held_writes_nothing(write):
    meta = {"additional_context": [{"type": "skills", "name": "web-scraping"}]}

    await agent_run._record_detected_skills(
        "run", meta, [{"name": "web-scraping", "instruction": None}]
    )

    write.assert_not_awaited()


async def test_a_skill_start_missed_is_recorded(write):
    meta: dict = {}

    await agent_run._record_detected_skills(
        "run", meta, [{"name": "broker-orders", "instruction": None}]
    )

    recorded = [{"type": "skills", "name": "broker-orders"}]
    write.assert_awaited_once_with("conn", "run", "additional_context", recorded)
    assert meta["additional_context"] == recorded


async def test_a_skill_start_named_but_the_turn_refused_is_cleared(write):
    meta = {"additional_context": [{"type": "skills", "name": "web-scraping"}]}

    await agent_run._record_detected_skills("run", meta, [])

    write.assert_awaited_once_with("conn", "run", "additional_context", None)
    assert "additional_context" not in meta


async def test_a_retry_writes_the_row_it_reuses_whatever_its_metadata_says(write):
    # A retry's metadata is built afresh and START writes no row, so it says
    # nothing of the skill the failed attempt's row recorded.
    await agent_run._record_detected_skills("run", {}, [], reused_row=True)

    write.assert_awaited_once_with("conn", "run", "additional_context", None)


async def test_a_failed_write_is_logged_and_the_turn_goes_on(caplog):
    meta: dict = {}
    with (
        patch.object(agent_run, "get_db_connection", _conn),
        patch.object(
            agent_run, "set_run_query_metadata", AsyncMock(side_effect=OSError("db down"))
        ),
        caplog.at_level("WARNING"),
    ):
        await agent_run._record_detected_skills(
            "run-7", meta, [{"name": "broker-orders", "instruction": None}]
        )

    assert "run-7" in caplog.text
    assert meta["additional_context"] == [{"type": "skills", "name": "broker-orders"}]
