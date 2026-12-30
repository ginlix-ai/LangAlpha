"""The transcripts a deferred replay left out, read by turn."""

from unittest.mock import AsyncMock, patch

import pytest

from tests.unit.server.services.history.replay_builders import replay_rows

TASKS_MOD = "src.server.app.threads.tasks"
THREAD = "11111111-1111-1111-1111-111111111111"
URL = f"/api/v1/threads/{THREAD}/tasks/abc123/frames"


def _rows(owner: str = "test-user-123"):
    return replay_rows({"conversation_thread_id": THREAD, "latest_checkpoint_id": None}, [], [], owner_id=owner)


@pytest.mark.asyncio
async def test_each_turn_asked_for_is_read_once(threads_client):
    async def read(rows, viewer, task_id, turn_index):
        assert (viewer, task_id) == ("test-user-123", "abc123")
        return [{"event": "message_chunk", "data": {"turn_index": turn_index}}]

    with (
        patch(f"{TASKS_MOD}.get_replay_thread_data", new=AsyncMock(return_value=_rows())),
        patch("src.server.services.history.replay.deferred.read_task_frames", new=read),
    ):
        resp = await threads_client.get(f"{URL}?turn=4&turn=1&turn=4")
    assert resp.status_code == 200
    assert resp.json()["task_id"] == "abc123"
    assert [t["turn_index"] for t in resp.json()["turns"]] == [1, 4]


@pytest.mark.asyncio
async def test_another_users_thread_goes_through_the_replays_access_check(threads_client):
    from fastapi import HTTPException

    refuse = AsyncMock(side_effect=HTTPException(status_code=403, detail="no"))
    with (
        patch(f"{TASKS_MOD}.get_replay_thread_data", new=AsyncMock(return_value=_rows("someone-else"))),
        patch(f"{TASKS_MOD}.thread_access", new=refuse),
    ):
        resp = await threads_client.get(f"{URL}?turn=1")
    assert resp.status_code == 403
    refuse.assert_awaited_once_with(THREAD, "test-user-123")


@pytest.mark.asyncio
async def test_a_missing_thread_is_a_404(threads_client):
    with patch(f"{TASKS_MOD}.get_replay_thread_data", new=AsyncMock(return_value=None)):
        resp = await threads_client.get(f"{URL}?turn=1")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_more_turns_than_one_request_reads_are_refused(threads_client):
    from src.server.app.threads.tasks import MAX_FRAME_TURNS

    query = "&".join(f"turn={n}" for n in range(MAX_FRAME_TURNS + 1))
    with patch(f"{TASKS_MOD}.get_replay_thread_data", new=AsyncMock()) as read:
        resp = await threads_client.get(f"{URL}?{query}")
    assert resp.status_code == 422
    read.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_unreachable_database_asks_the_reader_to_try_again(threads_client):
    import psycopg

    with patch(f"{TASKS_MOD}.get_replay_thread_data", new=AsyncMock(side_effect=psycopg.OperationalError("down"))):
        resp = await threads_client.get(f"{URL}?turn=1")
    assert resp.status_code == 503
    assert "retry-after" in resp.headers
