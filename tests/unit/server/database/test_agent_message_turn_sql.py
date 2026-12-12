"""The turn a message_agent send landed in, read with the message: its own
hidden turn (the query row's ``report_source``), or the turn of the run that
took it in as a steer; none until delivered; the caller's workspaces only."""

from __future__ import annotations

import re
import uuid

import pytest

from src.server.database import agent_messages

_USER = "u-1"


def _sql(cur) -> str:
    return re.sub(r"\s+", " ", cur.execute.call_args.args[0])


@pytest.mark.asyncio
async def test_the_turn_is_the_own_turn_else_the_steered_runs(mock_db_connection, mock_cursor):
    mid = str(uuid.uuid4())
    mock_cursor.fetchall.return_value = [
        {"message_id": mid, "thread_id": "t", "as_report": False, "turn_index": 6}
    ]

    rows = await agent_messages.get_owned_messages([mid], _USER)

    assert rows[0]["turn_index"] == 6
    sql = _sql(mock_cursor)
    # One statement for all ids, the own turn ahead of the steered one.
    assert mock_cursor.execute.await_count == 1
    assert "COALESCE(own.turn_index, steered.turn_index) AS turn_index" in sql
    assert "q.metadata->'report_source'->>'message_id' = o.payload->>'message_id'" in sql
    assert "o.status = 'done'" in sql
    assert "r.conversation_response_id::text = o.payload->>'steered_run_id'" in sql


@pytest.mark.asyncio
async def test_only_the_callers_workspaces_are_read(mock_db_connection, mock_cursor):
    mock_cursor.fetchall.return_value = []
    mid = str(uuid.uuid4())

    assert await agent_messages.get_owned_messages([mid], _USER) == []

    assert "w.user_id = %(user)s" in _sql(mock_cursor)
    assert mock_cursor.execute.call_args.args[1]["user"] == _USER
    assert mock_cursor.execute.call_args.args[1]["keys"] == [f"agent_message:{mid}"]
