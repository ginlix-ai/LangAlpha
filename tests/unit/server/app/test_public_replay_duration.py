"""The shared replay has to carry the turn's end, or its fold row has no duration.

The public route builds its pages with the owner's assembly and then drops the
keys a viewer must not read from each ``user_message``; the completion stamp the
fold row pairs with the query timestamp has to survive that copy.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from tests.conftest import create_test_app
from tests.unit.server.services.history.replay_builders import replay_rows

pytestmark = pytest.mark.asyncio

_SHARE_TOKEN = "share_abc123"
_THREAD_ID = "44444444-4444-4444-8444-444444444444"

_THREAD_BY_TOKEN = "src.server.app.share_access.get_thread_by_share_token"
_REPLAY_DATA = "src.server.app.public.get_replay_thread_data"
_TASK_DETAILS = "src.server.services.history.task_status.resolve_task_details"

_STARTED = datetime(2026, 9, 21, 15, 4, 0, tzinfo=timezone.utc)
_SETTLED = _STARTED + timedelta(seconds=78)


@pytest_asyncio.fixture
async def client():
    from src.server.app.public import router

    app = create_test_app(router)
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


async def _replay(client, response_row: dict | None) -> list[dict]:
    thread = {
        "conversation_thread_id": _THREAD_ID,
        "workspace_id": "ws-1",
        "share_permissions": {},
        "owner_id": "owner-1",
    }
    queries = [
        {
            "turn_index": 0,
            "content": "how long did that take",
            "created_at": _STARTED,
            "metadata": {},
        }
    ]
    rows = replay_rows(
        {"conversation_thread_id": _THREAD_ID, "latest_checkpoint_id": None},
        queries,
        [response_row] if response_row else [],
    )
    if response_row is None:
        rows.open_runs[0] = "active-run"
    with (
        patch(_THREAD_BY_TOKEN, new=AsyncMock(return_value=thread)),
        patch(_REPLAY_DATA, new=AsyncMock(return_value=rows)),
        patch(_TASK_DETAILS, new=AsyncMock(return_value={})),
    ):
        resp = await client.get(f"/api/v1/public/shared/{_SHARE_TOKEN}/replay")
        assert resp.status_code == 200
        body = resp.text

    events = []
    for block in body.split("\n\n"):
        kind = payload = None
        for line in block.splitlines():
            if line.startswith("event: "):
                kind = line[len("event: ") :]
            elif line.startswith("data: "):
                payload = json.loads(line[len("data: ") :])
        if kind:
            events.append({"event": kind, "data": payload})
    return events


def _row(**overrides) -> dict:
    row = {
        "turn_index": 0,
        "conversation_response_id": "55555555-5555-4555-8555-555555555555",
        "status": "completed",
        "usage_settled_at": _SETTLED,
    }
    row.update(overrides)
    return row


def _user_message(events: list[dict]) -> dict:
    return next(e for e in events if e["event"] == "user_message")["data"]


def test_the_public_query_actually_selects_the_settle_instant():
    """The mock above can hand the route any shape; production cannot.

    The public route reads the light response columns through
    ``get_replay_thread_data``, so the preferred branch is only reachable
    while that list carries the column.
    """
    from src.server.database.conversation import _sql

    assert "usage_settled_at" in _sql._LIGHT_RESPONSE_COLUMNS


async def test_settled_turn_carries_its_end(client):
    began = _STARTED + timedelta(seconds=30)
    payload = _user_message(await _replay(client, _row(created_at=began)))
    assert payload["run_completed_at"] == _SETTLED.isoformat()
    # A reply regenerated later than its message is timed by its own run.
    assert payload["run_started_at"] == began.isoformat()


async def test_falls_back_to_start_plus_duration(client):
    row = _row(usage_settled_at=None, created_at=_STARTED, execution_time=78.0)
    payload = _user_message(await _replay(client, row))
    assert payload["run_completed_at"] == _SETTLED.isoformat()


async def test_running_turn_carries_no_end(client):
    payload = _user_message(await _replay(client, _row(status="running")))
    assert "run_completed_at" not in payload


async def test_run_id_stays_off_the_public_stream(client):
    # The owner's replay stamps it so the report-back catch-up can skip a turn
    # already on screen. A public viewer runs no catch-up, so the identifier has
    # no reason to leave the account.
    payload = _user_message(await _replay(client, _row()))
    assert "run_id" not in payload


async def test_open_run_id_stays_off_the_public_stream(client):
    payload = _user_message(await _replay(client, None))
    assert "open_run_id" not in payload
