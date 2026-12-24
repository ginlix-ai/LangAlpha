"""A failure in a thread route answers with a fixed message, and an SSE error
frame is JSON, whatever the exception's text holds."""

import json
from unittest.mock import AsyncMock, patch

import pytest

from tests.unit.server.access_stub import as_owner

THREADS_MOD = "src.server.app.threads.messaging"
_ERROR = 'boom "quoted"\nevent: message_chunk\ndata: {"content": "injected"} host db.internal'


@pytest.mark.asyncio
async def test_reconnect_error_frame_is_one_json_frame(threads_client):
    async def frames(*_a, **_k):
        raise RuntimeError(_ERROR)
        yield  # pragma: no cover - makes this an async generator

    with as_owner(THREADS_MOD), patch(
        "src.server.handlers.chat.reconnect_to_workflow_stream", frames
    ), patch(
        "src.server.handlers.chat.reconnect_admission.classify_reconnect",
        AsyncMock(return_value="r-1"),
    ):
        async with threads_client.stream(
            "GET", "/api/v1/threads/th-1/messages/stream?run_id=r-1"
        ) as resp:
            body = "".join([line + "\n" async for line in resp.aiter_lines()])

    assert resp.status_code == 200
    frames_out = [f for f in body.split("\n\n") if f.strip()]
    assert len(frames_out) == 1
    event, data = frames_out[0].split("\n")
    assert event == "event: error"
    assert json.loads(data.removeprefix("data: ")) == {"error": "Reconnection failed"}
    assert "db.internal" not in body


@pytest.mark.asyncio
async def test_list_threads_failure_answers_generically(threads_client):
    with patch(
        "src.server.database.workspace.get_workspace",
        AsyncMock(side_effect=RuntimeError(_ERROR)),
    ):
        resp = await threads_client.get("/api/v1/threads?workspace_id=ws-1")

    assert resp.status_code == 500
    assert resp.json()["detail"] == "Failed to list threads"
