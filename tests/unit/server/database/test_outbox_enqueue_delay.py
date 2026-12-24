"""When a hook job is first due: after its delay, or, for a type a build
before it cannot run (an agent's message, an automation's stop notice), by
its payload's ``due_at``, which that build never reads, so across a deploy
its drainer never claims one and nacks it dead."""

import re
from unittest.mock import AsyncMock

import pytest

from src.server.database import agent_messages
from src.server.database.runs import outbox
from src.server.database.runs import report_holds
from src.server.database.runs._outbox_sql import PAYLOAD_DUE_TYPES, _PAYLOAD_DUE_TYPES_SQL
from src.server.database.runs.hook_jobs import HookJob
from src.server.database.runs.outbox import enqueue_hooks

_JOB = "00000000-0000-0000-0000-00000000000b"
_WRITTEN_DUE = (
    "'infinity'::timestamptz, %(payload)s::jsonb || jsonb_build_object('due_at', NOW())"
)


def _flat(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def _statements(mock_cursor) -> list[str]:
    return [_flat(c.args[0]) for c in mock_cursor.execute.call_args_list]


@pytest.mark.asyncio
async def test_the_delay_rides_into_next_retry_at(mock_connection, mock_cursor):
    mock_cursor.execute = AsyncMock()
    await enqueue_hooks(
        mock_connection,
        run_id="run-1",
        thread_id="thread-1",
        jobs=[
            HookJob(hook_type="push", idempotency_key="run-1:push", delay_seconds=8.0),
            HookJob(hook_type="user_feed", idempotency_key="run-1:user_feed"),
        ],
    )
    (push_sql, push_params), (feed_sql, feed_params) = [
        c.args for c in mock_cursor.execute.await_args_list
    ]
    assert "next_retry_at" in push_sql
    assert "clock_timestamp()" in push_sql and "make_interval" in push_sql
    assert push_params[-1] == 8.0
    # Without a delay the interval is NULL, so the row is due at once, as before.
    assert feed_params[-1] is None


def test_messages_and_stop_notices_are_due_by_their_payload():
    assert {"steer", "agent_message", "automation_stopped"} <= set(PAYLOAD_DUE_TYPES)


@pytest.mark.asyncio
async def test_a_message_is_written_due_by_its_payload(mock_db_connection, mock_cursor):
    mock_cursor.fetchone.return_value = (True, True)

    await agent_messages.enqueue_agent_message(
        receiver_thread_id="t-1", user_id="u-1", message_id="m-1", payload={"text": "hi"}
    )

    sql = _statements(mock_cursor)[0]
    assert "next_retry_at, payload ) SELECT" in sql
    assert f"NOW(), {_WRITTEN_DUE} FROM receiver" in sql


@pytest.mark.asyncio
async def test_a_stop_notice_is_written_due_by_its_payload(mock_cursor):
    await agent_messages.enqueue_automation_stopped(
        mock_cursor,
        {
            "automation_id": "a-1",
            "user_id": "u-1",
            "saved_from_thread_id": "00000000-0000-0000-0000-00000000000c",
            "disable_reason": "failures",
        },
    )

    insert = _statements(mock_cursor)[-1]
    assert insert.startswith("INSERT INTO hook_outbox")
    assert "next_retry_at, payload ) SELECT" in insert
    assert f"NOW(), {_WRITTEN_DUE} FROM conversation_threads t" in insert


@pytest.mark.asyncio
async def test_this_build_claims_one_by_its_payload_and_clears_the_due_time(
    mock_db_connection, mock_cursor
):
    await outbox.claim_outbox_jobs()

    discover, claim = _statements(mock_cursor)[0], _statements(mock_cursor)[-1]
    due = _flat(outbox._PAYLOAD_DUE_SQL)
    assert f"o.hook_type IN {_PAYLOAD_DUE_TYPES_SQL}" in due
    assert "o.next_retry_at = 'infinity'::timestamptz" in due
    assert "(o.payload->>'due_at')::timestamptz <= NOW()" in due
    # Both phases take it, as a steer.
    assert f"OR {due}" in discover and f"OR {due}" in claim
    # A claimed one is due by its lease; going back to pending writes due_at again.
    assert (
        f"WHEN h.hook_type IN {_PAYLOAD_DUE_TYPES_SQL} THEN h.payload - 'due_at'"
    ) in claim


@pytest.mark.asyncio
async def test_a_nack_backs_one_off_in_its_payload(mock_db_connection, mock_cursor):
    await outbox.nack_outbox_job(_JOB, attempts=1)

    sql = _statements(mock_cursor)[-1]
    spent = _flat(outbox._spent_sql())
    backoff = _flat(outbox._NACK_BACKOFF_SQL)
    assert (
        f"next_retry_at = CASE WHEN hook_type IN {_PAYLOAD_DUE_TYPES_SQL}"
        f" AND {spent} < %s THEN 'infinity'::timestamptz ELSE {backoff} END"
    ) in sql
    assert (
        f"payload = CASE WHEN hook_type IN {_PAYLOAD_DUE_TYPES_SQL} AND {spent} < %s"
        f" THEN ((payload) - 'due_at') || jsonb_build_object('due_at', {backoff})"
        " ELSE payload END"
    ) in sql
    # At the ceiling it goes dead as before.
    assert f"WHEN {spent} >= %s THEN 'dead'" in sql


@pytest.mark.asyncio
async def test_a_turns_hold_drops_the_due_time(mock_db_connection, mock_cursor):
    """Held means parked: a due_at left on would let the claim take a job a
    live turn already has in its messages."""
    await report_holds.hold_steered_report_jobs([_JOB], run_id=_JOB)

    assert (
        "payload = (COALESCE(payload, '{}'::jsonb) - 'due_at' - 'watched_gen')"
        " || jsonb_build_object('steered_run_id', %s::text)"
    ) in _statements(mock_cursor)[-1]
