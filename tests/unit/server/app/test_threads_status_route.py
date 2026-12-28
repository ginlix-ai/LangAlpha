"""Route-level coverage for ``GET /threads/{id}/status``.

Pins the optimizations layered onto this endpoint:
- a single ``get_thread_auth_meta`` query authorizes AND yields ``is_shared``,
  which is threaded into the full status (no second thread lookup), and
- ``?fields=report_back`` returns only the cheap report-back slice, skipping the
  full status computation entirely.
"""

from datetime import datetime, timedelta, timezone

import pytest
from unittest.mock import AsyncMock, patch

STATUS_MOD = "src.server.services.report_back.handoff.status"

CALLER = "test-user-123"  # create_test_app's bypassed user id
TID = "11111111-1111-1111-1111-111111111111"


@pytest.mark.asyncio
async def test_status_report_back_field_uses_cheap_path(threads_client):
    """``fields=report_back`` returns the cheap slice and never computes full status."""
    meta = AsyncMock(return_value={"user_id": CALLER, "is_shared": False})
    cheap = AsyncMock(
        return_value={
            "thread_id": TID,
            "pending_report_back": True,
            "report_back_run_id": "rb-1",
            "recent_report_back_run_ids": ["rb-0"],
        }
    )
    full = AsyncMock(return_value={"should": "not be called"})
    with (
        patch("src.server.database.conversation.get_thread_auth_meta", meta),
        patch(f"{STATUS_MOD}.read_report_back_slice", cheap),
        patch("src.server.services.thread_status.read_thread_runtime_status", full),
    ):
        resp = await threads_client.get(
            f"/api/v1/threads/{TID}/status", params={"fields": "report_back"}
        )

    assert resp.status_code == 200
    assert resp.json() == {
        "thread_id": TID,
        "pending_report_back": True,
        "report_back_run_id": "rb-1",
        "recent_report_back_run_ids": ["rb-0"],
    }
    cheap.assert_awaited_once_with(TID, user_id=CALLER)
    full.assert_not_called()


@pytest.mark.asyncio
async def test_status_full_path_threads_is_shared(threads_client):
    """What authorizing read (share flag, owner) is passed into
    read_thread_runtime_status, so it never reads the thread again."""
    meta = AsyncMock(return_value={"user_id": CALLER, "is_shared": True})
    full = AsyncMock(return_value={"thread_id": TID, "is_shared": True})
    pending = AsyncMock(return_value=[])
    suggestion = AsyncMock(return_value={"run_id": "run-1", "text": "Plot both."})
    with (
        patch("src.server.services.prompt_suggestion.store.read", suggestion),
        patch("src.server.database.conversation.get_thread_auth_meta", meta),
        patch("src.server.services.thread_status.read_thread_runtime_status", full),
        patch(
            "src.server.database.runs.steers.list_pending_steers",
            pending,
            create=True,
        ),
    ):
        resp = await threads_client.get(f"/api/v1/threads/{TID}/status")

    assert resp.status_code == 200
    full.assert_awaited_once_with(TID, is_shared=True, user_id=CALLER)
    assert resp.json()["prompt_suggestion"] == {"run_id": "run-1", "text": "Plot both."}
    suggestion.assert_awaited_once_with(TID, CALLER)


@pytest.mark.asyncio
async def test_status_403_for_non_owner(threads_client):
    meta = AsyncMock(return_value={"user_id": "someone-else", "is_shared": False})
    with patch("src.server.database.conversation.get_thread_auth_meta", meta):
        resp = await threads_client.get(f"/api/v1/threads/{TID}/status")
    assert resp.status_code == 403


@pytest.mark.asyncio
async def test_status_404_for_missing_thread(threads_client):
    meta = AsyncMock(return_value=None)
    with patch("src.server.database.conversation.get_thread_auth_meta", meta):
        resp = await threads_client.get(f"/api/v1/threads/{TID}/status")
    assert resp.status_code == 404


RID = "22222222-2222-2222-2222-222222222222"
_SENT = datetime(2026, 9, 21, 15, 4, tzinfo=timezone.utc)
_LIVE = {
    "status": "in_progress", "created_at": _SENT + timedelta(seconds=2), "sent_at": _SENT,
    "usage_settled_at": None, "execution_time": None,
}
_STOPPED = {**_LIVE, "status": "cancelled", "usage_settled_at": _SENT + timedelta(seconds=9)}


async def _times(client, reads: list, settles: bool = True, owner: str = CALLER):
    meta = AsyncMock(return_value={"user_id": owner, "is_shared": False})
    rows = AsyncMock(side_effect=reads)
    wait = AsyncMock(return_value=settles)
    with (
        patch("src.server.services.shared_workspaces.access.conversation_db.get_thread_auth_meta", meta),
        patch("src.server.database.runs.lifecycle.get_run_times", rows),
        patch("src.server.services.runs.settled.wait_run_settled", wait),
    ):
        return await client.get(f"/api/v1/threads/{TID}/runs/{RID}/times"), wait


@pytest.mark.asyncio
async def test_run_times_waits_for_a_run_still_ending(threads_client):
    """``/cancel`` answers before the run settles, so the ask that follows it
    has to wait for the time it asks for."""
    resp, wait = await _times(threads_client, [_LIVE, _STOPPED])
    wait.assert_awaited_once_with(RID)
    sent = _SENT.timestamp() * 1000
    assert resp.json() == {"run_id": RID, "started": sent + 2000, "finished": sent + 9000, "sent": sent}


@pytest.mark.asyncio
async def test_run_times_of_a_run_that_never_settled_names_neither(threads_client):
    resp, _ = await _times(threads_client, [_LIVE], settles=False)
    assert resp.status_code == 200
    assert resp.json() == {"run_id": RID}


@pytest.mark.asyncio
async def test_run_times_refuses_another_threads_run_and_another_users_thread(threads_client):
    missing, _ = await _times(threads_client, [None])
    assert missing.status_code == 404
    foreign, _ = await _times(threads_client, [_STOPPED], owner="someone-else")
    assert foreign.status_code == 403
