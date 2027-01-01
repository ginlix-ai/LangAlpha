"""
Tests for src/server/database/conversation.py

Verifies thread CRUD, query/response persistence, thread title updates,
thread sharing, and pagination logic.
"""

import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

import psycopg
import pytest


# ---------------------------------------------------------------------------
# The conversation module defines get_db_connection itself, so the root
# conftest mock_db_connection fixture (which patches exactly that path)
# is sufficient here.
# ---------------------------------------------------------------------------


def _make_unique_violation(constraint_name):
    """A raisable ``psycopg.errors.UniqueViolation`` whose ``diag.constraint_name``
    reports ``constraint_name`` (psycopg exposes the offending index name there).

    Sets ``diag`` as a subclass attribute so it shadows the base read-only
    property in the MRO — the production code reads it via ``getattr``.
    """

    class _UV(psycopg.errors.UniqueViolation):
        pass

    _UV.diag = SimpleNamespace(constraint_name=constraint_name)
    return _UV("duplicate key value violates unique constraint")


def _thread_row(
    thread_id=None,
    workspace_id=None,
    status="in_progress",
    title="Test Thread",
    **overrides,
):
    now = datetime.now(timezone.utc)
    row = {
        "conversation_thread_id": thread_id or str(uuid.uuid4()),
        "workspace_id": workspace_id or str(uuid.uuid4()),
        "current_status": status,
        "msg_type": "agent",
        "thread_index": 0,
        "title": title,
        "is_shared": False,
        "share_token": None,
        "share_permissions": None,
        "shared_at": None,
        "created_at": now,
        "updated_at": now,
    }
    row.update(overrides)
    return row


def _query_row(query_id=None, thread_id="t-1", turn_index=0, **overrides):
    now = datetime.now(timezone.utc)
    row = {
        "conversation_query_id": query_id or str(uuid.uuid4()),
        "conversation_thread_id": thread_id,
        "turn_index": turn_index,
        "content": "Hello",
        "type": "initial",
        "feedback_action": None,
        "metadata": {},
        "created_at": now,
    }
    row.update(overrides)
    return row


def _response_row(response_id=None, thread_id="t-1", turn_index=0, **overrides):
    now = datetime.now(timezone.utc)
    row = {
        "conversation_response_id": response_id or str(uuid.uuid4()),
        "conversation_thread_id": thread_id,
        "turn_index": turn_index,
        "status": "completed",
        "interrupt_reason": None,
        "metadata": {},
        "warnings": [],
        "errors": [],
        "execution_time": 1.5,
        "created_at": now,
    }
    row.update(overrides)
    return row


# ===========================================================================
# Thread Tests
# ===========================================================================


@pytest.mark.asyncio
async def test_create_thread(mock_db_connection, mock_cursor):
    """create_thread inserts a row and returns the new thread dict."""
    from src.server.database.conversation import create_thread

    row = _thread_row(thread_id="t-1", workspace_id="ws-1")
    mock_cursor.fetchone.side_effect = [row]

    result = await create_thread(
        conversation_thread_id="t-1",
        workspace_id="ws-1",
        current_status="in_progress",
        msg_type="agent",
    )

    assert result["conversation_thread_id"] == "t-1"
    assert result["workspace_id"] == "ws-1"


def _insert_values(sql, params):
    """The INSERT's columns paired with the values each one binds.

    A column's value expression can bind more than one: the switch's also
    binds the workspace its owner's default is read from.
    """
    columns = sql.split("INSERT INTO conversation_threads (", 1)[1].split(")", 1)[0]
    names = [c.strip() for c in columns.split(",")]
    values_sql = sql.split("VALUES (", 1)[1]
    expressions, depth, current = [], 0, ""
    for ch in values_sql:
        if ch == ")" and depth == 0:
            break
        depth += {"(": 1, ")": -1}.get(ch, 0)
        if ch == "," and depth == 0:
            expressions.append(current)
            current = ""
        else:
            current += ch
    expressions.append(current)
    # Placeholders and params stay aligned whichever optional columns are set.
    assert len(expressions) == len(names)
    assert sql.count("%s") == len(params)
    bound, rest = {}, list(params)
    for name, expression in zip(names, expressions):
        count = expression.count("%s")
        bound[name], rest = tuple(rest[:count]), rest[count:]
    return {name: b[0] if len(b) == 1 else b for name, b in bound.items()}


@pytest.mark.asyncio
@pytest.mark.parametrize("allowed", [True, False, None])
async def test_create_thread_binds_the_switch_with_its_workspace(
    mock_db_connection, mock_cursor, allowed
):
    """The switch is bound with the workspace whose owner's default decides
    whether it is stored or left NULL to follow that default (proven against
    PostgreSQL in tests/integration/test_thread_subagents_default_db.py)."""
    from src.server.database.conversation import create_thread

    mock_cursor.fetchone.side_effect = [_thread_row()]

    await create_thread(
        conversation_thread_id="t-1",
        workspace_id="ws-1",
        current_status="in_progress",
        platform="telegram",
        external_id="chat:42",
        metadata={"origin": {"type": "automation", "id": "a-1"}},
        subagents_allowed=allowed,
    )

    values = _insert_values(*mock_cursor.execute.call_args_list[-1].args)
    assert values["subagents_allowed"] == (allowed, "ws-1")
    assert values["platform"] == "telegram"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("named", "stored"),
    [({}, "agent"), ({"msg_type": "flash"}, "flash")],
    ids=["omitted", "named"],
)
async def test_create_thread_stamps_the_full_agent_unless_told_otherwise(
    mock_db_connection, mock_cursor, named, stored
):
    """No caller names the producer; the insert writes 'agent'."""
    from src.server.database.conversation import create_thread

    mock_cursor.fetchone.side_effect = [_thread_row()]

    await create_thread(
        conversation_thread_id="t-1",
        workspace_id="ws-1",
        current_status="in_progress",
        **named,
    )

    values = _insert_values(*mock_cursor.execute.call_args_list[-1].args)
    assert values["msg_type"] == stored


@pytest.mark.asyncio
async def test_a_thread_a_turn_creates_is_the_full_agents(
    mock_db_connection, mock_cursor
):
    """ensure_thread_exists, which every send passes through, creates the row
    as the full agent's without being told."""
    from src.server.database.conversation import ensure_thread_exists

    mock_cursor.fetchone.side_effect = [
        {"workspace_id": "ws-1"},
        None,
        _thread_row(),
    ]
    cache = SimpleNamespace(enabled=False, client=None)
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        created = await ensure_thread_exists(
            workspace_id="ws-1",
            conversation_thread_id="t-1",
            user_id="u-1",
            initial_query="hello",
        )

    assert created is True
    values = _insert_values(*mock_cursor.execute.call_args_list[-1].args)
    assert values["msg_type"] == "agent"


@pytest.mark.asyncio
async def test_create_thread_reads_its_index_under_the_workspace_lock_in_one_transaction(
    mock_db_connection, mock_connection, mock_cursor
):
    """The workspace's numbering is locked, then read by the insert, a
    statement of its own, in one transaction, so threads started at once each
    read the number the last one left (proven against PostgreSQL in
    tests/integration/test_thread_index_race_db.py)."""
    from src.server.database.conversation import create_thread
    from src.server.database.sql_fences import advisory_key

    in_transaction = False
    seen_in_transaction = []

    @asynccontextmanager
    async def _transaction():
        nonlocal in_transaction
        in_transaction = True
        yield
        in_transaction = False

    mock_connection.transaction = _transaction
    mock_cursor.execute.side_effect = lambda *a: seen_in_transaction.append(in_transaction)
    mock_cursor.fetchone.side_effect = [_thread_row()]

    await create_thread(conversation_thread_id="t-1", workspace_id="ws-1", current_status="in_progress")

    # On an autocommit connection the lock would end with its own statement.
    assert seen_in_transaction == [True, True]
    lock, insert = mock_cursor.execute.call_args_list
    assert lock.args == ("SELECT pg_advisory_xact_lock(%s)", (advisory_key("THREAD_INDEX", "ws-1"),))
    assert "MAX(thread_index)" in insert.args[0]
    assert _insert_values(*insert.args)["thread_index"] == "ws-1"


@pytest.mark.asyncio
async def test_update_thread_status(mock_db_connection, mock_cursor):
    """update_thread_status updates status and returns True."""
    from src.server.database.conversation import update_thread_status

    result = await update_thread_status("t-1", "completed")

    assert result is True
    sql = mock_cursor.execute.call_args[0][0]
    assert "current_status = %s" in sql
    params = mock_cursor.execute.call_args[0][1]
    assert params[0] == "completed"
    assert params[1] == "t-1"


@pytest.mark.asyncio
async def test_update_thread_status_with_checkpoint(mock_db_connection, mock_cursor):
    """update_thread_status with checkpoint_id includes it in the SQL."""
    from src.server.database.conversation import update_thread_status

    result = await update_thread_status("t-1", "interrupted", checkpoint_id="cp-42")

    assert result is True
    sql = mock_cursor.execute.call_args[0][0]
    assert "latest_checkpoint_id" in sql
    params = mock_cursor.execute.call_args[0][1]
    assert params[1] == "cp-42"


@pytest.mark.asyncio
async def test_get_thread_by_id_found(mock_db_connection, mock_cursor):
    """get_thread_by_id returns dict when thread exists."""
    from src.server.database.conversation import get_thread_by_id

    thread_id = str(uuid.uuid4())
    row = _thread_row(thread_id=thread_id)
    mock_cursor.fetchone.return_value = row

    result = await get_thread_by_id(thread_id)

    assert result is not None
    assert result["conversation_thread_id"] == thread_id


@pytest.mark.asyncio
async def test_get_thread_by_id_not_found(mock_db_connection, mock_cursor):
    """get_thread_by_id returns None when a valid id does not exist."""
    from src.server.database.conversation import get_thread_by_id

    mock_cursor.fetchone.return_value = None

    result = await get_thread_by_id(str(uuid.uuid4()))
    assert result is None


@pytest.mark.asyncio
async def test_get_thread_by_id_malformed_id_skips_database(
    mock_db_connection, mock_cursor
):
    from src.server.database.conversation import get_thread_by_id

    result = await get_thread_by_id("results")

    assert result is None
    mock_cursor.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_update_thread_fields_title(mock_db_connection, mock_cursor):
    """Title update sets title, bumps updated_at, returns the updated row."""
    from src.server.database.conversation import update_thread_fields

    row = _thread_row(title="New Title")
    mock_cursor.fetchone.return_value = row

    result = await update_thread_fields("t-1", title="New Title")

    assert result is not None
    assert result["title"] == "New Title"
    params = mock_cursor.execute.call_args[0][1]
    assert params[0] == "New Title"
    assert params[1] == "t-1"
    sql = mock_cursor.execute.call_args[0][0]
    # RETURNING includes platform so the endpoint response carries it.
    assert "platform" in sql
    assert "updated_at = NOW()" in sql


@pytest.mark.asyncio
async def test_update_thread_fields_pin_skips_updated_at(
    mock_db_connection, mock_cursor
):
    """Pin/archive must not bump updated_at — pinning may not reorder the
    recency sort (same contract as stamp_thread_seen)."""
    from src.server.database.conversation import update_thread_fields

    mock_cursor.fetchone.return_value = _thread_row()

    await update_thread_fields("t-1", is_pinned=True, archived=False)

    sql = mock_cursor.execute.call_args[0][0]
    assert "is_pinned = %s" in sql
    assert "archived_at = NULL" in sql
    assert "updated_at = NOW()" not in sql


@pytest.mark.asyncio
async def test_update_thread_fields_model_skips_updated_at(
    mock_db_connection, mock_cursor
):
    """Changing a thread's model must not reorder the thread lists."""
    from src.server.database.conversation import update_thread_fields

    mock_cursor.fetchone.return_value = _thread_row()

    await update_thread_fields("t-1", llm_model=None)

    sql, params = mock_cursor.execute.call_args[0]
    assert "llm_model = %s" in sql
    assert "updated_at" not in sql.split("RETURNING")[0]
    assert params == (None, "t-1")


@pytest.mark.asyncio
async def test_thread_model_writers_never_touch_updated_at(
    mock_db_connection, mock_cursor
):
    """Recording, clearing and moving a thread's model are not activity; a
    clear is conditional on the name read, so a newer pick survives it."""
    from src.server.database.conversation.thread_settings import (
        Pick,
        clear_thread_llm_model,
        remember_picks,
    )

    assert await remember_picks(
        "t-1", model=Pick("m-a", "m-a"), effort=Pick("high", "high")
    ) is None
    mock_cursor.execute.assert_not_called()
    mock_cursor.fetchone.return_value = None
    await remember_picks("t-1", model=Pick("m-a", None), effort=None)
    sql, params = mock_cursor.execute.call_args[0]
    assert "updated_at" not in sql
    assert params["model"] == "m-a" and params["seen_model"] is None

    mock_cursor.rowcount = 0
    assert await clear_thread_llm_model("t-1", "m-a") is False
    sql, params = mock_cursor.execute.call_args[0]
    assert "updated_at" not in sql
    assert "SET llm_model = NULL" in sql
    assert "llm_model = %s" in sql.split("WHERE")[1]
    assert params == ("t-1", "m-a")


@pytest.mark.asyncio
async def test_reassign_thread_models_moves_threads_off_the_old_default(
    mock_db_connection, mock_cursor
):
    """Only threads on exactly the old name move, whatever their type."""
    from src.server.database.conversation.thread_settings import (
        reassign_thread_llm_models,
    )

    mock_cursor.rowcount = 4
    moved = await reassign_thread_llm_models("u-1", "m-a", "m-b")

    assert moved == 4
    mock_cursor.execute.assert_called_once()
    sql, params = mock_cursor.execute.call_args[0]
    assert params == {"user_id": "u-1", "old": "m-a", "new": "m-b"}
    assert "t.llm_model = %(old)s" in sql
    assert "msg_type" not in sql
    assert "w.user_id = %(user_id)s" in sql
    assert "w.status != 'deleted'" in sql
    assert "updated_at" not in sql


@pytest.mark.asyncio
async def test_update_thread_fields_not_found(mock_db_connection, mock_cursor):
    """update_thread_fields returns None when thread not found."""
    from src.server.database.conversation import update_thread_fields

    mock_cursor.fetchone.return_value = None

    result = await update_thread_fields("nonexistent", title="Title")
    assert result is None


@pytest.mark.asyncio
async def test_delete_thread(mock_db_connection, mock_cursor):
    """delete_thread executes DELETE and returns True."""
    from src.server.database.conversation import delete_thread

    result = await delete_thread("t-1")

    assert result is True
    sql = mock_cursor.execute.call_args[0][0]
    assert "DELETE FROM conversation_threads" in sql


# ===========================================================================
# External-id stamping (update_thread_external_id) + create-race hardening
# ===========================================================================

_EXTERNAL_INDEX = "idx_conversation_threads_external"


@pytest.mark.asyncio
async def test_update_thread_external_id_success(mock_db_connection, mock_cursor):
    """Happy path: blind-by-thread_id UPDATE stamps platform + external_id.

    Ownership is enforced by the route before this is called, so the DB layer
    mirrors update_thread_title — a single UPDATE keyed on conversation_thread_id
    with no workspace join.
    """
    from src.server.database.conversation import update_thread_external_id

    row = _thread_row(
        thread_id="t-1", workspace_id="ws-1", platform="telegram", external_id="chat:42"
    )
    mock_cursor.fetchone.return_value = row

    result = await update_thread_external_id("t-1", "telegram", "chat:42")

    assert result is not None
    assert result["platform"] == "telegram"
    assert result["external_id"] == "chat:42"
    sql = mock_cursor.execute.call_args[0][0]
    assert "UPDATE conversation_threads" in sql
    # Blind by thread_id — no ownership join re-checked in SQL.
    assert "w.user_id" not in sql
    assert "FROM workspaces" not in sql
    params = mock_cursor.execute.call_args[0][1]
    assert params == ("telegram", "chat:42", "t-1")


@pytest.mark.asyncio
async def test_update_thread_external_id_idempotent_restamp(
    mock_db_connection, mock_cursor
):
    """Re-stamping identical values is a no-op-safe success: the row already
    holds them, so the unique index sees no conflicting peer."""
    from src.server.database.conversation import update_thread_external_id

    row = _thread_row(thread_id="t-1", platform="telegram", external_id="chat:42")
    mock_cursor.fetchone.return_value = row

    result = await update_thread_external_id("t-1", "telegram", "chat:42")

    assert result["external_id"] == "chat:42"


@pytest.mark.asyncio
async def test_update_thread_external_id_conflict_raises(
    mock_db_connection, mock_cursor
):
    """A collision on idx_conversation_threads_external → ExternalIdConflictError."""
    from src.server.database.conversation import (
        ExternalIdConflictError,
        update_thread_external_id,
    )

    mock_cursor.execute.side_effect = _make_unique_violation(_EXTERNAL_INDEX)

    with pytest.raises(ExternalIdConflictError) as exc_info:
        await update_thread_external_id("t-1", "telegram", "chat:42")

    assert exc_info.value.platform == "telegram"
    assert exc_info.value.external_id == "chat:42"


@pytest.mark.asyncio
async def test_update_thread_external_id_missing_returns_none(
    mock_db_connection, mock_cursor
):
    """UPDATE ... WHERE conversation_thread_id = %s matches no row → None
    (thread vanished; route maps to 404)."""
    from src.server.database.conversation import update_thread_external_id

    mock_cursor.fetchone.return_value = None

    result = await update_thread_external_id("t-1", "telegram", "chat:42")

    assert result is None


@pytest.mark.asyncio
async def test_update_thread_external_id_other_unique_violation_bubbles(
    mock_db_connection, mock_cursor
):
    """A unique violation on some OTHER index is not masked as a conflict."""
    from src.server.database.conversation import update_thread_external_id

    mock_cursor.execute.side_effect = _make_unique_violation("some_other_index")

    with pytest.raises(psycopg.errors.UniqueViolation):
        await update_thread_external_id("t-1", "telegram", "chat:42")


@pytest.mark.asyncio
async def test_create_thread_external_race_raises_conflict(
    mock_db_connection, mock_cursor
):
    """A create that loses the (platform, external_id) dedup index raises a typed
    ExternalIdConflictError — never silently resolved to the winner. Routes map it
    to a 409 / external_id_conflict SSE error the channel client recovers from by
    regenerating under a fresh external key."""
    from src.server.database.conversation import (
        ExternalIdConflictError,
        create_thread,
    )

    # execute: [lock, INSERT raises the external-index UV]. No re-lookup: the
    # conflict is raised straight away.
    mock_cursor.execute.side_effect = [None, _make_unique_violation(_EXTERNAL_INDEX)]

    with pytest.raises(ExternalIdConflictError) as exc_info:
        await create_thread(
            conversation_thread_id="new-thread",
            workspace_id="ws-1",
            current_status="in_progress",
            external_id="chat:42",
            platform="telegram",
        )

    assert exc_info.value.platform == "telegram"
    assert exc_info.value.external_id == "chat:42"


@pytest.mark.asyncio
async def test_create_thread_raises_any_other_unique_violation(mock_db_connection, mock_cursor):
    """Under the lock the index cannot collide, so a violation left is a real
    conflict (the thread id taken), raised rather than retried."""
    from src.server.database.conversation import create_thread

    mock_cursor.execute.side_effect = [None, _make_unique_violation("conversation_threads_pkey")]

    with pytest.raises(psycopg.errors.UniqueViolation):
        await create_thread(conversation_thread_id="t-1", workspace_id="ws-1", current_status="in_progress")
    assert mock_cursor.execute.call_count == 2


# ===========================================================================
# Query Tests
# ===========================================================================


@pytest.mark.asyncio
async def test_create_query_idempotent(mock_db_connection, mock_cursor):
    """create_query with idempotent=True uses ON CONFLICT DO UPDATE."""
    from src.server.database.conversation import create_query

    row = _query_row(query_id="q-1")
    mock_cursor.fetchone.return_value = row

    result = await create_query(
        conversation_query_id="q-1",
        conversation_thread_id="t-1",
        turn_index=0,
        content="Hello",
        query_type="initial",
    )

    assert result["conversation_query_id"] == "q-1"
    sql = mock_cursor.execute.call_args[0][0]
    assert "ON CONFLICT" in sql


@pytest.mark.asyncio
async def test_get_queries_for_thread(mock_db_connection, mock_cursor):
    """get_queries_for_thread returns queries list and total count."""
    from src.server.database.conversation import get_queries_for_thread

    q1 = _query_row(turn_index=0)
    q2 = _query_row(turn_index=1)
    mock_cursor.fetchone.return_value = {"total": 2}
    mock_cursor.fetchall.return_value = [q1, q2]

    queries, total = await get_queries_for_thread("t-1")

    assert total == 2
    assert len(queries) == 2


@pytest.mark.asyncio
async def test_get_latest_turn_index(mock_db_connection, mock_cursor):
    """get_latest_turn_index returns MAX(turn_index) for the thread."""
    from src.server.database.conversation import get_latest_turn_index

    mock_cursor.fetchone.return_value = {"latest_turn_index": 4}

    assert await get_latest_turn_index("11111111-1111-1111-1111-111111111111") == 4
    sql = mock_cursor.execute.call_args[0][0]
    assert "MAX(turn_index)" in sql


@pytest.mark.asyncio
async def test_get_latest_turn_index_no_turns_is_none(mock_db_connection, mock_cursor):
    """A thread with no persisted turns yields None (SQL MAX over zero rows)."""
    from src.server.database.conversation import get_latest_turn_index

    mock_cursor.fetchone.return_value = {"latest_turn_index": None}

    assert await get_latest_turn_index("11111111-1111-1111-1111-111111111111") is None


@pytest.mark.asyncio
async def test_get_latest_turn_index_non_uuid_is_none(mock_db_connection, mock_cursor):
    """A non-UUID id is rejected before the query (same guard as siblings)."""
    from src.server.database.conversation import get_latest_turn_index

    assert await get_latest_turn_index("not-a-uuid") is None
    mock_cursor.execute.assert_not_called()


@pytest.mark.asyncio
async def test_get_latest_turn_index_read_failure_is_none(mock_db_connection, mock_cursor):
    """A DB error degrades to None (no signal) instead of raising."""
    from src.server.database.conversation import get_latest_turn_index

    mock_cursor.execute.side_effect = RuntimeError("connection lost")

    assert await get_latest_turn_index("11111111-1111-1111-1111-111111111111") is None
    mock_cursor.execute.assert_awaited_once()


# ===========================================================================
# Response Tests
# ===========================================================================


@pytest.mark.asyncio
async def test_get_recent_responses_for_thread_limit(mock_db_connection, mock_cursor):
    """Selects newest-first via DESC + LIMIT, returns chronological order."""
    from src.server.database.conversation import get_recent_responses_for_thread

    # DB returns newest-first (turn_index DESC).
    mock_cursor.fetchall.return_value = [
        _response_row(turn_index=5),
        _response_row(turn_index=4),
    ]

    result = await get_recent_responses_for_thread("t-1", limit=2)

    # Reversed to chronological (oldest -> newest).
    assert [r["turn_index"] for r in result] == [4, 5]
    sql = mock_cursor.execute.call_args[0][0]
    assert "ORDER BY turn_index DESC" in sql
    assert "LIMIT" in sql
    # limit binds as a parameter
    assert 2 in mock_cursor.execute.call_args[0][1]


@pytest.mark.asyncio
async def test_get_recent_responses_for_thread_no_limit(mock_db_connection, mock_cursor):
    """limit=None omits LIMIT (full history)."""
    from src.server.database.conversation import get_recent_responses_for_thread

    mock_cursor.fetchall.return_value = [_response_row(turn_index=0)]

    result = await get_recent_responses_for_thread("t-1")

    assert len(result) == 1
    sql = mock_cursor.execute.call_args[0][0]
    assert "LIMIT" not in sql


@pytest.mark.asyncio
async def test_replay_data_excludes_subagent_usage_rows(
    mock_db_connection, mock_cursor
):
    """Replay's credit_usage source must match the main live event, not later
    task billing rows that share its response id."""
    from src.server.database.conversation import get_replay_thread_data

    thread_id = str(uuid.uuid4())
    mock_cursor.fetchone.side_effect = [
        {"user_id": "user-1"},
        {
            "conversation_thread_id": thread_id,
            "latest_checkpoint_id": "cp-1",
        },
    ]
    mock_cursor.fetchall.return_value = []

    await get_replay_thread_data(thread_id)

    (usage_sql,) = [
        c.args[0]
        for c in mock_cursor.execute.call_args_list
        if "FROM conversation_usages" in c.args[0]
    ]
    assert "SELECT conversation_response_id, msg_type" in usage_sql
    assert "msg_type <> 'task'" in usage_sql


@pytest.mark.asyncio
async def test_replay_data_reads_running_slots_before_settled_rows(
    mock_db_connection, mock_cursor
):
    """Each read is its own snapshot, so a run settling between them must land
    in the later one: the in_progress read goes first."""
    from src.server.database.conversation import get_replay_thread_data

    thread_id = str(uuid.uuid4())
    mock_cursor.fetchone.side_effect = [
        {"user_id": "user-1"},
        {"conversation_thread_id": thread_id, "latest_checkpoint_id": "cp-1"},
    ]
    mock_cursor.fetchall.return_value = []

    await get_replay_thread_data(thread_id)

    sql = [c.args[0] for c in mock_cursor.execute.call_args_list]
    running = next(i for i, s in enumerate(sql) if "status = 'in_progress'" in s)
    settled = next(i for i, s in enumerate(sql) if "status <> 'in_progress'" in s)
    assert running < settled


@pytest.mark.asyncio
async def test_get_replay_thread_data_malformed_id_skips_database(
    mock_db_connection, mock_cursor
):
    from src.server.database.conversation import get_replay_thread_data

    result = await get_replay_thread_data("results")

    assert result is None
    mock_cursor.execute.assert_not_awaited()


# ===========================================================================
# Workspace Threads / Pagination
# ===========================================================================


@pytest.mark.asyncio
async def test_get_workspace_threads(mock_db_connection, mock_cursor):
    """get_workspace_threads returns paginated threads and count."""
    from src.server.database.conversation import get_workspace_threads

    t1 = _thread_row()
    mock_cursor.fetchone.return_value = {"total": 1}
    mock_cursor.fetchall.return_value = [t1]

    threads, total = await get_workspace_threads("ws-1", limit=10, offset=0)

    assert total == 1
    assert len(threads) == 1


@pytest.mark.asyncio
async def test_get_workspace_threads_invalid_sort(mock_db_connection, mock_cursor):
    """get_workspace_threads falls back to 'updated_at' for invalid sort_by."""
    from src.server.database.conversation import get_workspace_threads

    mock_cursor.fetchone.return_value = {"total": 0}
    mock_cursor.fetchall.return_value = []

    threads, total = await get_workspace_threads(
        "ws-1", sort_by="invalid_field", sort_order="invalid"
    )

    assert total == 0
    # The SELECT query (second execute call) should use updated_at DESC
    select_sql = mock_cursor.execute.call_args_list[1][0][0]
    assert "updated_at" in select_sql
    assert "DESC" in select_sql


@pytest.mark.asyncio
async def test_thread_labels_drop_non_uuids_and_scope_to_the_owner(
    mock_db_connection, mock_cursor
):
    """One malformed watch member must not 22P02 the batch."""
    from src.server.database.conversation.threads_read import get_thread_labels

    member, workspace = (str(uuid.uuid4()) for _ in range(2))
    mock_cursor.fetchall.return_value = [
        {
            "conversation_thread_id": uuid.UUID(member),
            "workspace_id": uuid.UUID(workspace),
            "workspace_name": "Semis",
            "title": "NVDA margins",
            "handle": "nvda-margins",
        }
    ]

    rows = await get_thread_labels([member, "not-a-uuid"], "user-1")

    sql, params = mock_cursor.execute.call_args.args
    assert params == ([member], "user-1")
    assert "w.user_id = %s AND w.status != 'deleted'" in sql
    assert "ORDER BY t.created_at ASC" in sql
    # Ids leave as strings: the slice is JSON-encoded on the watch stream.
    assert rows == [
        {
            "thread_id": member,
            "workspace_id": workspace,
            "workspace_name": "Semis",
            "title": "NVDA margins",
            "handle": "nvda-margins",
        }
    ]


@pytest.mark.asyncio
async def test_thread_labels_with_no_valid_ids_skip_the_database(
    mock_db_connection, mock_cursor
):
    from src.server.database.conversation.threads_read import get_thread_labels

    assert await get_thread_labels(["nope"], "user-1") == []
    mock_cursor.execute.assert_not_awaited()


# ===========================================================================
# Thread sharing
# ===========================================================================


@pytest.mark.asyncio
async def test_update_thread_sharing(mock_db_connection, mock_cursor):
    """Sharing mints the token in the same UPDATE, only where there is none."""
    from src.server.database.conversation import update_thread_sharing
    from src.server.database.share_codes import is_share_code

    row = _thread_row(is_shared=True, share_token="tok-abc")
    row["share_permissions"] = None
    row["shared_at"] = None
    mock_cursor.fetchone.return_value = row

    result = await update_thread_sharing("t-1", is_shared=True)

    assert result is not None
    sql, params = mock_cursor.execute.call_args[0]
    assert "is_shared = %s" in sql
    assert "share_token = COALESCE(share_token, %s)" in sql
    assert is_share_code(params[1])

    await update_thread_sharing("t-1", is_shared=False)
    assert "share_token" not in mock_cursor.execute.call_args[0][0].split("RETURNING")[0]


@pytest.mark.asyncio
async def test_get_thread_by_share_token(mock_db_connection, mock_cursor):
    """get_thread_by_share_token returns thread when token matches."""
    from src.server.database.conversation import get_thread_by_share_token

    row = _thread_row(is_shared=True, share_token="tok-abc")
    row["workspace_name"] = "My WS"
    mock_cursor.fetchone.return_value = row

    result = await get_thread_by_share_token("tok-abc")

    assert result is not None
    sql = mock_cursor.execute.call_args[0][0]
    assert "share_token = %s" in sql
    assert "is_shared = TRUE" in sql


@pytest.mark.asyncio
async def test_a_share_token_opens_nothing_in_a_deleted_workspace(
    mock_db_connection, mock_cursor
):
    """Workspace delete is a tombstone, so the token lookup itself must skip
    it: every public thread route (metadata, replay, files, member grants)
    resolves through this one read."""
    from src.server.database.conversation import get_thread_by_share_token

    mock_cursor.fetchone.return_value = None

    await get_thread_by_share_token("tok-abc")

    sql = mock_cursor.execute.call_args[0][0]
    assert "w.status <> 'deleted'" in sql


@pytest.mark.asyncio
async def test_get_thread_by_share_token_not_found(mock_db_connection, mock_cursor):
    """get_thread_by_share_token returns None when no match."""
    from src.server.database.conversation import get_thread_by_share_token

    mock_cursor.fetchone.return_value = None

    result = await get_thread_by_share_token("nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_get_thread_checkpoint_id(mock_db_connection, mock_cursor):
    """get_thread_checkpoint_id returns the stored checkpoint_id."""
    from src.server.database.conversation import get_thread_checkpoint_id

    mock_cursor.fetchone.return_value = {"latest_checkpoint_id": "cp-99"}

    result = await get_thread_checkpoint_id("t-1")
    assert result == "cp-99"


@pytest.mark.asyncio
async def test_get_thread_checkpoint_id_none(mock_db_connection, mock_cursor):
    """get_thread_checkpoint_id returns None when thread not found."""
    from src.server.database.conversation import get_thread_checkpoint_id

    mock_cursor.fetchone.return_value = None

    result = await get_thread_checkpoint_id("nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_get_thread_owner_id_invalid_uuid_short_circuits(
    mock_db_connection, mock_cursor
):
    """A non-UUID thread_id returns None without touching the DB.

    Regression: a directory name (e.g. ``results``) reaching ``WHERE
    conversation_thread_id = %s`` against the uuid column raised psycopg
    InvalidTextRepresentation (22P02), which require_thread_owner surfaced as a
    spurious 500. The guard must short-circuit to None (→ clean 404) before any
    query.
    """
    from src.server.database.conversation import get_thread_owner_id

    for bad_id in ("results", "my_notes.md", "", None):
        assert await get_thread_owner_id(bad_id) is None

    mock_cursor.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_get_thread_owner_id_normalizes_noncanonical_uuid(
    mock_db_connection, mock_cursor
):
    """A Python-parseable but non-canonical thread_id is bound to the query in
    canonical form, never raw.

    Regression: ``uuid.UUID()`` accepts forms postgres' uuid type rejects (e.g.
    ``urn:uuid:...``); a validate-only guard let those reach postgres →
    InvalidTextRepresentation (22P02) → spurious 500. The guard must normalize
    and bind the canonical string.
    """
    from src.server.database.conversation import get_thread_owner_id

    canonical = "12345678-1234-5678-1234-567812345678"
    mock_cursor.fetchone.return_value = None
    for variant in (f"urn:uuid:{canonical}", "{%s}" % canonical, canonical.upper()):
        mock_cursor.execute.reset_mock()
        await get_thread_owner_id(variant)
        params = mock_cursor.execute.call_args[0][1]
        assert params == (canonical,), f"{variant!r} bound {params!r}, not canonical"


@pytest.mark.asyncio
async def test_get_thread_owner_id_returns_user_id_from_auth_meta(
    mock_db_connection, mock_cursor
):
    """get_thread_owner_id delegates to get_thread_auth_meta and returns user_id.

    The delegation issues the superset (user_id + is_shared) query but preserves
    the scalar return contract: just the owning user_id (or None).
    """
    from src.server.database.conversation import get_thread_owner_id

    canonical = "12345678-1234-5678-1234-567812345678"
    mock_cursor.fetchone.return_value = {"user_id": "owner-42", "is_shared": True}

    assert await get_thread_owner_id(canonical) == "owner-42"
