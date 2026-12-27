"""A thread's progress read: every job of the thread still followed, in its
call or handed off, each with its slots and each slot's server time and age,
from one snapshot read; refused before anything is read to a caller who may
not see the thread."""

from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from harness.agent.host import JobAddress
from harness.core.sandbox.jobs.protocol import ProgressRecord
from src.server.services.job_progress import registry, snapshot
from tests.conftest import create_test_app
from tests.unit.server.access_stub import owned_thread

THREAD_ID = "11111111-1111-1111-1111-111111111111"
CALLER = "test-user-123"  # create_test_app's auth override


@pytest_asyncio.fixture
async def client():
    from src.server.app.threads import router as threads_router

    app = create_test_app(threads_router)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def _followed(command_id, agent="main"):
    address = JobAddress(
        command_id=command_id,
        computer_id="c1",
        job_ref={"command_id": command_id},
        thread_id=THREAD_ID,
        tool_call_id=f"call_{command_id}",
        agent=agent,
    )
    return registry.Followed(address, at=100.0)


@pytest.mark.asyncio
async def test_a_threads_progress_is_every_followed_job_with_its_slots(client):
    followed = [_followed("bg-1"), _followed("bg-2", agent="task:abc")]
    kept = {"bg-1": [snapshot.Kept(ProgressRecord(done=2, total=5), at=990.0, first=980.0)]}
    with (
        owned_thread(CALLER),
        patch.object(registry, "thread_jobs", new=AsyncMock(return_value=followed)),
        patch.object(snapshot, "read_kept", new=AsyncMock(return_value=kept)) as read,
        patch.object(registry, "thread_job_ids", new=AsyncMock(return_value={"bg-1", "bg-2"})),
        patch.object(snapshot.time, "time", return_value=1000.0),
    ):
        r = await client.get(f"/api/v1/threads/{THREAD_ID}/progress")
    assert r.status_code == 200
    # bg-2 is followed but has written nothing yet.
    assert r.json() == {
        "jobs": [
            {
                "command_id": "bg-1",
                "tool_call_id": "call_bg-1",
                "agent": "main",
                "records": [
                    {"kind": "progress", "id": "", "done": 2, "total": 5, "at": 990.0, "age_s": 10.0}
                ],
            },
            {"command_id": "bg-2", "tool_call_id": "call_bg-2", "agent": "task:abc", "records": []},
        ],
    }
    read.assert_awaited_once_with(["bg-1", "bg-2"])


@pytest.mark.asyncio
async def test_someone_elses_threads_progress_is_refused_before_anything_is_read(client):
    with (
        owned_thread("someone-else"),
        patch.object(registry, "thread_jobs", new=AsyncMock()) as jobs,
    ):
        r = await client.get(f"/api/v1/threads/{THREAD_ID}/progress")
    assert r.status_code in (403, 404)
    jobs.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("unread", ["registry", "snapshot", "registry again"])
async def test_a_progress_read_that_fails_is_503_never_no_jobs(client, unread):
    # An empty answer would end every job the page shows. Only the read named
    # fails, so each failure is the one that makes the 503.
    failing = AsyncMock(side_effect=registry.ProgressUnavailable("redis down"))
    followed = AsyncMock(return_value=[_followed("bg-1")])
    with (
        owned_thread(CALLER),
        patch.object(registry, "thread_jobs", new=failing if unread == "registry" else followed),
        patch.object(
            snapshot, "read_kept", new=failing if unread == "snapshot" else AsyncMock(return_value={})
        ),
        patch.object(
            registry,
            "thread_job_ids",
            new=failing if unread == "registry again" else AsyncMock(return_value={"bg-1"}),
        ),
    ):
        r = await client.get(f"/api/v1/threads/{THREAD_ID}/progress")
    assert r.status_code == 503


def test_the_progress_reads_schema_names_every_record_field():
    from src.server.models.command import ThreadProgressResponse

    schema = ThreadProgressResponse.model_json_schema()
    record = schema["$defs"]["ProgressRecordOut"]["properties"]
    assert {"kind", "id", "label", "done", "total", "percent", "message", "state", "data",
            "at", "age_s"} <= set(record)
