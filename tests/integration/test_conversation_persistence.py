"""Integration tests for conversation persistence (threads, queries, responses)."""

from __future__ import annotations

import uuid

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


class TestCreateThread:
    """Test thread creation."""

    async def test_create_thread_basic(
        self, seed_workspace, patched_get_db_connection
    ):
        from src.server.database.conversation import create_thread

        thread_id = str(uuid.uuid4())
        ws_id = str(seed_workspace["workspace_id"])

        thread = await create_thread(
            conversation_thread_id=thread_id,
            workspace_id=ws_id,
            current_status="in_progress",
            msg_type="agent",
            title="Hello world",
        )

        assert str(thread["conversation_thread_id"]) == thread_id
        assert str(thread["workspace_id"]) == ws_id
        assert thread["current_status"] == "in_progress"
        assert thread["msg_type"] == "agent"
        assert thread["title"] == "Hello world"
        assert thread["thread_index"] == 0

    async def test_create_thread_auto_increments_index(
        self, seed_workspace, patched_get_db_connection
    ):
        from src.server.database.conversation import create_thread

        ws_id = str(seed_workspace["workspace_id"])

        t1 = await create_thread(
            conversation_thread_id=str(uuid.uuid4()),
            workspace_id=ws_id,
            current_status="completed",
            msg_type="agent",
        )
        t2 = await create_thread(
            conversation_thread_id=str(uuid.uuid4()),
            workspace_id=ws_id,
            current_status="in_progress",
            msg_type="agent",
        )

        assert t1["thread_index"] == 0
        assert t2["thread_index"] == 1

    async def test_create_thread_with_external_id(
        self, seed_workspace, patched_get_db_connection
    ):
        from src.server.database.conversation import create_thread

        ws_id = str(seed_workspace["workspace_id"])
        thread = await create_thread(
            conversation_thread_id=str(uuid.uuid4()),
            workspace_id=ws_id,
            current_status="in_progress",
            msg_type="agent",
            external_id="telegram:12345:42",
            platform="telegram",
        )

        assert thread["external_id"] == "telegram:12345:42"
        assert thread["platform"] == "telegram"


class TestEnsureThreadExists:
    """Test the ensure_thread_exists helper."""

    async def test_creates_new_thread(
        self, seed_workspace, seed_user, patched_get_db_connection
    ):
        from src.server.database.conversation import (
            ensure_thread_exists,
            get_workspace_threads,
        )

        ws_id = str(seed_workspace["workspace_id"])
        thread_id = str(uuid.uuid4())

        await ensure_thread_exists(
            workspace_id=ws_id,
            conversation_thread_id=thread_id,
            user_id=seed_user["user_id"],
            initial_query="What is AAPL trading at?",
        )

        threads, total = await get_workspace_threads(ws_id)
        assert total == 1
        assert str(threads[0]["conversation_thread_id"]) == thread_id
        assert threads[0]["title"] == "What is AAPL trading at?"
        # Running only once START admits a run.
        assert threads[0]["current_status"] == "completed"

    async def test_finds_an_existing_thread_and_keeps_its_status(
        self, seed_workspace, seed_user, patched_get_db_connection
    ):
        from src.server.database.conversation import (
            create_thread,
            ensure_thread_exists,
            get_workspace_threads,
        )

        ws_id = str(seed_workspace["workspace_id"])
        thread_id = str(uuid.uuid4())

        # Create thread first
        await create_thread(
            conversation_thread_id=thread_id,
            workspace_id=ws_id,
            current_status="completed",
            msg_type="agent",
        )

        # The send may yet be refused: START marks the thread running.
        created = await ensure_thread_exists(
            workspace_id=ws_id,
            conversation_thread_id=thread_id,
            user_id=seed_user["user_id"],
            initial_query="Follow up",
        )

        assert created is False
        threads, total = await get_workspace_threads(ws_id)
        assert total == 1
        assert threads[0]["current_status"] == "completed"


async def test_a_send_to_a_side_chat_keeps_it_from_the_sweep_and_its_status(
    seed_workspace, seed_user, patched_get_db_connection
):
    """An empty side chat idle for a day is swept as abandoned. The send that
    prepares it refreshes it, so it lives until START, and leaves its status
    to START."""
    from src.server.database.conversation import create_thread
    from src.server.handlers.chat.request_prep import ensure_thread
    from src.server.models.chat import ChatRequest

    ws_id = str(seed_workspace["workspace_id"])
    thread_id = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread_id,
        workspace_id=ws_id,
        current_status="completed",
        msg_type="agent",
    )
    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "UPDATE conversation_threads SET updated_at = NOW() - INTERVAL '2 days'"
            " WHERE conversation_thread_id = %s",
            (thread_id,),
        )

    await ensure_thread(
        ChatRequest(workspace_id=ws_id, messages=[], require_side_chat=True),
        thread_id,
        ws_id,
        seed_user["user_id"],
    )

    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT current_status, updated_at > NOW() - INTERVAL '1 minute'"
            " FROM conversation_threads WHERE conversation_thread_id = %s",
            (thread_id,),
        )
        row = await cur.fetchone()
    status, fresh = row.values() if isinstance(row, dict) else row
    assert (status, fresh) == ("completed", True)


@pytest.mark.parametrize("refused", [False, True])
async def test_handoff_settings_commit_with_start(seed_workspace, refused):
    from src.server.database.conversation import create_thread, get_thread_auth_meta
    from src.server.database.conversation.thread_settings import Pick, Tuning, remember_picks
    from src.server.database.runs.lifecycle import start_run

    thread_id = str(uuid.uuid4())
    await create_thread(
        thread_id, str(seed_workspace["workspace_id"]), "completed", speed="fast"
    )

    async def save(conn):
        tuning = await remember_picks(
            thread_id, model=Pick("m-a", None), effort=Pick("none", None), conn=conn
        )
        assert tuning == Tuning("m-a", "none", "fast")
        # Neither stale pick can replace a newer edit or emit a false hint.
        assert await remember_picks(
            thread_id, model=Pick("m-b", None), effort=Pick("high", None), conn=conn
        ) is None
        if refused:
            raise RuntimeError("refused at START")

    start = start_run(
        run_id=str(uuid.uuid4()), thread_id=thread_id,
        request_key=str(uuid.uuid4()), before_commit=save,
    )
    if refused:
        with pytest.raises(RuntimeError, match="refused at START"):
            await start
    else:
        await start

    row = await get_thread_auth_meta(thread_id)
    assert (row["llm_model"], row["reasoning_effort"]) == (
        (None, None) if refused else ("m-a", "none")
    )


@pytest.mark.parametrize("changed", ["model", "effort"])
async def test_handoff_preserves_a_newer_edit_only_on_its_field(seed_workspace, changed):
    from src.server.database.conversation import create_thread, get_thread_auth_meta
    from src.server.database.conversation.thread_settings import Pick, Tuning, remember_picks

    thread_id = str(uuid.uuid4())
    await create_thread(thread_id, str(seed_workspace["workspace_id"]), "completed", speed="standard")
    await remember_picks(
        thread_id,
        model=Pick("edited", None) if changed == "model" else None,
        effort=Pick("low", None) if changed == "effort" else None,
    )
    tuning = await remember_picks(
        thread_id, model=Pick("proposed", None), effort=Pick("xhigh", None)
    )
    row = await get_thread_auth_meta(thread_id)
    assert row["llm_model"] == ("edited" if changed == "model" else "proposed")
    assert row["reasoning_effort"] == ("low" if changed == "effort" else "xhigh")
    assert tuning == Tuning(row["llm_model"], row["reasoning_effort"], "standard")


class TestQueryCRUD:
    """Test query creation and retrieval."""

    async def test_create_and_get_queries(
        self, seed_workspace, patched_get_db_connection
    ):
        from src.server.database.conversation import (
            create_query,
            create_thread,
            get_queries_for_thread,
        )

        ws_id = str(seed_workspace["workspace_id"])
        thread_id = str(uuid.uuid4())
        await create_thread(
            conversation_thread_id=thread_id,
            workspace_id=ws_id,
            current_status="in_progress",
            msg_type="agent",
        )

        # Insert two queries
        await create_query(
            conversation_query_id=str(uuid.uuid4()),
            conversation_thread_id=thread_id,
            turn_index=0,
            content="What is the PE ratio of AAPL?",
            query_type="initial",
        )
        await create_query(
            conversation_query_id=str(uuid.uuid4()),
            conversation_thread_id=thread_id,
            turn_index=1,
            content="Compare it with MSFT",
            query_type="follow_up",
        )

        queries, total = await get_queries_for_thread(thread_id)
        assert total == 2
        assert queries[0]["content"] == "What is the PE ratio of AAPL?"
        assert queries[0]["type"] == "initial"
        assert queries[1]["content"] == "Compare it with MSFT"
        assert queries[1]["type"] == "follow_up"

    async def test_idempotent_query_insert(
        self, seed_workspace, patched_get_db_connection
    ):
        import pytest

        from src.server.database.conversation import (
            QueryConflictError,
            create_query,
            create_thread,
            get_queries_for_thread,
        )

        ws_id = str(seed_workspace["workspace_id"])
        thread_id = str(uuid.uuid4())
        await create_thread(
            conversation_thread_id=thread_id,
            workspace_id=ws_id,
            current_status="in_progress",
            msg_type="agent",
        )

        query_id = str(uuid.uuid4())
        await create_query(
            conversation_query_id=query_id,
            conversation_thread_id=thread_id,
            turn_index=0,
            content="Original",
            query_type="initial",
            idempotent=True,
        )

        # Same (thread, turn_index, content) is a true no-op.
        await create_query(
            conversation_query_id=str(uuid.uuid4()),
            conversation_thread_id=thread_id,
            turn_index=0,
            content="Original",
            query_type="initial",
            idempotent=True,
        )

        # Same (thread, turn_index) with different content raises — the
        # content-gated upsert refuses to silently overwrite a concurrent
        # write's row.
        with pytest.raises(QueryConflictError):
            await create_query(
                conversation_query_id=str(uuid.uuid4()),
                conversation_thread_id=thread_id,
                turn_index=0,
                content="Updated",
                query_type="initial",
                idempotent=True,
            )

        queries, total = await get_queries_for_thread(thread_id)
        assert total == 1
        assert queries[0]["content"] == "Original"


class TestResponseCRUD:
    """Test response creation and retrieval."""

    async def test_create_and_get_responses(
        self, seed_workspace, patched_get_db_connection, seed_response
    ):
        from src.server.database.conversation import (
            create_thread,
            get_recent_responses_for_thread,
        )

        ws_id = str(seed_workspace["workspace_id"])
        thread_id = str(uuid.uuid4())
        await create_thread(
            conversation_thread_id=thread_id,
            workspace_id=ws_id,
            current_status="in_progress",
            msg_type="agent",
        )

        await seed_response(
            conversation_response_id=str(uuid.uuid4()),
            conversation_thread_id=thread_id,
            turn_index=0,
            status="completed",
            execution_time=2.5,
        )

        responses = await get_recent_responses_for_thread(thread_id)
        assert len(responses) == 1
        assert responses[0]["status"] == "completed"
        assert responses[0]["execution_time"] == pytest.approx(2.5)


class TestThreadLifecycle:
    """Test thread update and delete operations."""

    async def test_update_thread_status(
        self, seed_workspace, patched_get_db_connection
    ):
        from src.server.database.conversation import (
            create_thread,
            update_thread_status,
        )

        ws_id = str(seed_workspace["workspace_id"])
        thread_id = str(uuid.uuid4())
        await create_thread(
            conversation_thread_id=thread_id,
            workspace_id=ws_id,
            current_status="in_progress",
            msg_type="agent",
        )

        result = await update_thread_status(thread_id, "completed")
        assert result is True

    async def test_update_thread_title(
        self, seed_workspace, patched_get_db_connection
    ):
        from src.server.database.conversation import (
            create_thread,
            update_thread_fields,
        )

        ws_id = str(seed_workspace["workspace_id"])
        thread_id = str(uuid.uuid4())
        await create_thread(
            conversation_thread_id=thread_id,
            workspace_id=ws_id,
            current_status="in_progress",
            msg_type="agent",
            title="Original title",
        )

        updated = await update_thread_fields(thread_id, title="Updated title")
        assert updated is not None
        assert updated["title"] == "Updated title"

    async def test_delete_thread_cascades(
        self, seed_workspace, patched_get_db_connection, seed_response
    ):
        from src.server.database.conversation import (
            create_query,
            create_thread,
            delete_thread,
            get_queries_for_thread,
            get_recent_responses_for_thread,
        )

        ws_id = str(seed_workspace["workspace_id"])
        thread_id = str(uuid.uuid4())
        await create_thread(
            conversation_thread_id=thread_id,
            workspace_id=ws_id,
            current_status="in_progress",
            msg_type="agent",
        )

        await create_query(
            conversation_query_id=str(uuid.uuid4()),
            conversation_thread_id=thread_id,
            turn_index=0,
            content="Test query",
            query_type="initial",
        )
        await seed_response(
            conversation_response_id=str(uuid.uuid4()),
            conversation_thread_id=thread_id,
            turn_index=0,
            status="completed",
        )

        deleted = await delete_thread(thread_id)
        assert deleted is True

        # Queries and responses should be cascade-deleted
        queries, q_total = await get_queries_for_thread(thread_id)
        responses = await get_recent_responses_for_thread(thread_id)
        assert q_total == 0
        assert responses == []
