"""A /retry whose turn another worker moved past before START, real PostgreSQL.

The retry's validation reads the thread's latest attempt outside START's
transaction. A turn another worker starts and settles in between leaves no
in-progress row to collide with, so only START's own read refuses the retry;
otherwise its attempt at the older turn takes the newest run_seq and becomes
the thread's latest run.
"""

from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from fastapi import HTTPException

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest_asyncio.fixture(loop_scope="session")
async def thread_id(seed_workspace, patched_get_db_connection):
    from src.server.database.conversation import create_thread

    tid = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=tid,
        workspace_id=str(seed_workspace["workspace_id"]),
        current_status="completed",
        msg_type="agent",
    )
    return tid


async def _turn(thread_id: str, status: str) -> str:
    from src.server.database.runs.lifecycle import (
        QuerySpec,
        RunOutcome,
        finalize_run,
        start_run,
    )

    run_id = str(uuid.uuid4())
    await start_run(
        run_id=run_id,
        thread_id=thread_id,
        request_key=str(uuid.uuid4()),
        query=QuerySpec(query_id=str(uuid.uuid4()), content="q", query_type="initial"),
        metadata={"msg_type": "agent"},
    )
    await finalize_run(
        run_id=run_id, thread_id=thread_id, outcome=RunOutcome(status=status)
    )
    return run_id


async def _retry(thread_id: str, failed: str, *, between=None, run_horizon=None):
    """``begin_run`` for a /retry of ``failed``, through the real validation
    and the real START; ``between`` runs after the validation passed and
    before START, as another worker's turn would."""
    from src.server.models.chat import ChatRequest
    from src.server.services.runs import admission
    from src.server.services.shared_workspaces.turn import TurnIdentity

    # A retry nested in ``between`` validates through the real check too.
    resolve = getattr(admission.resolve_retry_of, "real", admission.resolve_retry_of)

    async def validated_then_raced(request, tid):
        prev = await resolve(request, tid)
        if between is not None:
            await between()
        return prev

    validated_then_raced.real = resolve

    request = ChatRequest(
        workspace_id="ws", messages=[], retry_of_run_id=failed
    )
    scope = admission.RunScope(user_id="u-1", burst_slot_id=None)
    with patch.object(admission, "resolve_retry_of", new=validated_then_raced), patch(
        "src.server.services.thread_control_stream.announce_run_started",
        new=AsyncMock(),
    ), patch(
        "src.server.services.runs.user_feed.publish_run_started", new=AsyncMock()
    ):
        return await admission.begin_run(
            request,
            scope=scope,
            thread_id=thread_id,
            run_id=str(uuid.uuid4()),
            workspace_id=None,
            identity=TurnIdentity("u-1", "u-1", "u-1"),
            is_byok=False,
            query_content=None,
            query_type=None,
            feedback_action=None,
            query_metadata={},
            fork=None,
            is_checkpoint_replay=True,
            run_horizon=run_horizon,
        )


async def test_a_retry_past_a_newer_settled_turn_is_refused_at_start(
    thread_id, cleanup_tables
):
    from src.server.database.runs.lifecycle import get_latest_attempt

    failed = await _turn(thread_id, "error")
    newer: list[str] = []

    async def other_worker_turn():
        newer.append(await _turn(thread_id, "completed"))

    with pytest.raises(HTTPException) as refused:
        await _retry(thread_id, failed, between=other_worker_turn)

    assert refused.value.status_code == 409
    detail = refused.value.detail
    assert detail["code"] == "stale_retry"
    assert detail["latest_run_id"] == newer[0]
    assert detail["latest_status"] == "completed"
    # START rolled back: the newer turn is still the thread's latest run.
    latest = await get_latest_attempt(thread_id)
    assert str(latest["conversation_response_id"]) == newer[0]


async def test_a_refused_retry_leaves_the_thread_status_its_newer_turn_set(
    thread_id, seed_workspace, patched_get_db_connection, cleanup_tables
):
    """The send prepares its thread before START, after the newer turn
    settled; only START, in the transaction that admits a run, marks the
    thread running, so the refusal leaves it as the newer turn left it."""
    from src.server.handlers.chat.request_prep import ensure_thread
    from src.server.models.chat import ChatRequest

    failed = await _turn(thread_id, "error")
    newer: list[str] = []

    async def other_worker_turn_then_prepare():
        newer.append(await _turn(thread_id, "completed"))
        await ensure_thread(
            ChatRequest(workspace_id="ws", messages=[], retry_of_run_id=failed),
            thread_id,
            str(seed_workspace["workspace_id"]),
            "u-1",
        )

    with pytest.raises(HTTPException) as refused:
        await _retry(thread_id, failed, between=other_worker_turn_then_prepare)

    assert refused.value.detail["code"] == "stale_retry"
    async with patched_get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT current_status FROM conversation_threads"
                " WHERE conversation_thread_id = %s",
                (thread_id,),
            )
            row = await cur.fetchone()
    status = row["current_status"] if isinstance(row, dict) else row[0]
    assert status == "completed"


async def test_a_hosted_persistent_retry_past_its_horizon_is_a_stale_retry(
    thread_id, cleanup_tables
):
    """A hosted persistent retry carries the horizon it was judged on, read
    after its predecessor, so a run past it overtook the predecessor."""
    from src.server.database.runs.lifecycle import get_run

    failed = await _turn(thread_id, "error")
    newer: list[str] = []

    async def other_worker_turn():
        newer.append(await _turn(thread_id, "completed"))

    with pytest.raises(HTTPException) as refused:
        await _retry(
            thread_id,
            failed,
            between=other_worker_turn,
            run_horizon=(await get_run(failed))["run_seq"],
        )

    assert refused.value.detail["code"] == "stale_retry"
    assert refused.value.detail["latest_run_id"] == newer[0]


async def test_a_retry_whose_run_a_fork_deleted_is_refused_at_start(
    thread_id, patched_get_db_connection, cleanup_tables
):
    failed = await _turn(thread_id, "error")

    async def fork_truncates_it():
        async with patched_get_db_connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "DELETE FROM conversation_responses WHERE conversation_response_id = %s",
                    (failed,),
                )

    with pytest.raises(HTTPException) as refused:
        await _retry(thread_id, failed, between=fork_truncates_it)

    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "stale_retry"
    assert refused.value.detail["latest_run_id"] is None


async def test_a_second_retry_of_a_run_another_retry_took_is_a_stale_retry(
    thread_id, cleanup_tables
):
    """Refused before START, whose attempt index would answer first and
    call it a concurrent attempt."""
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    failed = await _turn(thread_id, "error")
    first = await _retry(thread_id, failed)
    await finalize_run(
        run_id=first.run_id, thread_id=thread_id, outcome=RunOutcome(status="completed")
    )

    with pytest.raises(HTTPException) as refused:
        await _retry(thread_id, failed)

    assert refused.value.detail["code"] == "stale_retry"
    assert refused.value.detail["latest_run_id"] == first.run_id


async def test_a_retry_another_retry_overtook_after_both_were_validated_is_a_stale_retry(
    thread_id, cleanup_tables
):
    """Both retries pass validation; the first starts and settles before the
    second's START, whose insert meets the first on the retry and attempt
    indexes."""
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    failed = await _turn(thread_id, "error")
    first: list[str] = []

    async def other_retry_runs():
        handle = await _retry(thread_id, failed)
        await finalize_run(
            run_id=handle.run_id, thread_id=thread_id, outcome=RunOutcome(status="completed")
        )
        first.append(handle.run_id)

    with pytest.raises(HTTPException) as refused:
        await _retry(thread_id, failed, between=other_retry_runs)

    assert refused.value.detail["code"] == "stale_retry"
    assert refused.value.detail["latest_run_id"] == first[0]


async def test_a_retry_of_the_latest_failed_turn_still_starts(
    thread_id, cleanup_tables
):
    from src.server.database.runs.lifecycle import get_latest_attempt

    failed = await _turn(thread_id, "error")

    handle = await _retry(thread_id, failed)

    assert (handle.turn_index, handle.attempt_no) == (0, 2)
    latest = await get_latest_attempt(thread_id)
    assert str(latest["conversation_response_id"]) == handle.run_id
    assert str(latest["retry_of_run_id"]) == failed
