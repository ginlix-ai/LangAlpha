"""A shared transcript keeps the Stopped chip of a turn its owner stopped.

The public route shares the owner's replay assembly, so the stop close derived
from the response row has to reach the shared stream too.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from tests.unit.server.services.history.replay_builders import parse_sse, replay_rows

pytestmark = pytest.mark.asyncio

_SHARE_TOKEN = "share_abc123"
_THREAD_ID = "44444444-4444-4444-8444-444444444444"
_RESPONSE_ID = "55555555-5555-4555-8555-555555555555"

_THREAD_BY_TOKEN = "src.server.app.share_access.get_thread_by_share_token"
_REPLAY_DATA = "src.server.app.public.get_replay_thread_data"
_TASK_DETAILS = "src.server.services.history.task_status.resolve_task_details"


async def _closes(client, metadata: dict) -> list[dict]:
    thread = {
        "conversation_thread_id": _THREAD_ID,
        "workspace_id": "ws-1",
        "share_permissions": {},
        "owner_id": "owner-1",
    }
    queries = [{"turn_index": 0, "content": "long-end yields?", "metadata": {}}]
    row = {
        "turn_index": 0,
        "conversation_response_id": _RESPONSE_ID,
        "status": "cancelled",
        "metadata": metadata,
    }
    # No commit pointer, so the turn replays as its stub and the close names
    # no message.
    with (
        patch(_THREAD_BY_TOKEN, new=AsyncMock(return_value=thread)),
        patch(
            _REPLAY_DATA,
            new=AsyncMock(
                return_value=replay_rows(
                    {
                        "conversation_thread_id": _THREAD_ID,
                        "latest_checkpoint_id": None,
                    },
                    queries,
                    [row],
                )
            ),
        ),
        patch(_TASK_DETAILS, new=AsyncMock(return_value={})),
    ):
        resp = await client.get(f"/api/v1/public/shared/{_SHARE_TOKEN}/replay")
        assert resp.status_code == 200
        body = resp.text

    return [
        e["data"]
        for e in parse_sse(body)
        if e["event"] == "message_chunk" and e["data"].get("finish_reason") == "stopped"
    ]


async def test_a_user_stop_is_closed_on_the_shared_stream(public_client):
    closes = await _closes(public_client, {"cancelled_by_user": True})

    assert closes == [
        {
            "thread_id": _THREAD_ID,
            "role": "assistant",
            "finish_reason": "stopped",
            "turn_index": 0,
            "response_id": _RESPONSE_ID,
        }
    ]


async def test_a_system_cancel_gets_no_close(public_client):
    closes = await _closes(public_client, {"cancelled_by_user": False})

    assert closes == []
