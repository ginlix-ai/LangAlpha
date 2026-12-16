"""Side chats and their visible transcript ranges against real PostgreSQL."""

from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.graph import START, StateGraph

from harness.agent.state import DeltaAgentState

from src.server.database.runs.lifecycle import ForkSpec
from tests.integration.fork_fixtures import (
    run_turn as _run,
    start_turn as _start,
    checkpointed_thread,  # noqa: F401
)
from tests.integration.thread_fixtures import LEE, MAYA, app_rows, seed_shared_threads

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest.mark.parametrize("running", [False, True])
async def test_side_chat_takes_the_latest_step_without_advancing_the_parent(
    thread,
    seed_workspace,
    seed_user,
    running,
):
    from src.server.database.conversation.threads_read import get_workspace_threads
    from src.server.services.forks import ForkRequest, fork_thread
    from src.server.services.forks.model import SIDE_CHAT, LatestStep
    from src.server.services.history.reader import CheckpointHistoryReader

    if running:
        run_id, index = await _start(thread.id, "still working")
        await thread.graph.ainvoke(
            {"messages": [HumanMessage(content="still working")]},
            {
                "configurable": {"thread_id": thread.id},
                "metadata": {"run_id": run_id, "turn_index": index},
            },
        )
    before = await thread.graph.aget_state({"configurable": {"thread_id": thread.id}})
    CheckpointHistoryReader.reset_instance()
    try:
        side = await fork_thread(
            ForkRequest(
                source_thread_id=thread.id,
                user_id=seed_user["user_id"],
                cut=LatestStep(),
                kind=SIDE_CHAT,
            )
        )
        assert side.turns_borrowed == 0
        rows, total = await get_workspace_threads(str(seed_workspace["workspace_id"]))
        assert total == 1
        assert str(rows[0]["conversation_thread_id"]) == thread.id
        run_id, index = await _start(side.thread_id, "aside")
        assert index == 0
        await _run(thread.graph, side.thread_id, run_id, index, "aside")
        after = await thread.graph.aget_state(
            {"configurable": {"thread_id": side.thread_id}}
        )
        assert after.values["messages"][:-2] == before.values["messages"]
        assert after.values["messages"][-2].content == "aside"
        parent = await thread.graph.aget_state(
            {"configurable": {"thread_id": thread.id}}
        )
        assert parent.values == before.values
        await thread.saver.adelete_thread(side.thread_id)
    finally:
        CheckpointHistoryReader.reset_instance()


async def test_side_chat_cleanup_only_discards_abandoned_forks(
    thread, seed_user, db_conn
):
    from src.server.database import thread_fork
    from src.server.database.conversation.threads_read import (
        get_side_chats,
        get_thread_by_id,
    )
    from src.server.services.forks import ForkRequest, fork_thread
    from src.server.services.forks.cleanup import SideChatSweeper
    from src.server.services.forks.model import ThroughTurn
    from src.server.services.forks.model import SIDE_CHAT, LatestStep
    from src.server.services.history.reader import CheckpointHistoryReader

    CheckpointHistoryReader.reset_instance()
    try:
        side = await fork_thread(
            ForkRequest(
                source_thread_id=thread.id,
                user_id=seed_user["user_id"],
                cut=LatestStep(),
                kind=SIDE_CHAT,
            )
        )
        saved = await fork_thread(
            ForkRequest(
                source_thread_id=thread.id,
                user_id=seed_user["user_id"],
                cut=LatestStep(),
                kind=SIDE_CHAT,
            )
        )
        run_id, index = await _start(saved.thread_id, "keep me")
        await _run(thread.graph, saved.thread_id, run_id, index, "keep me")
        parent = await get_thread_by_id(thread.id)
        assert (
            await get_side_chats(
                thread.id, str(parent["workspace_id"]), str(uuid.uuid4())
            )
            == []
        )
        assert not await thread_fork.abandoned_side_chats()
        await db_conn.execute(
            "UPDATE conversation_threads SET updated_at = NOW() - INTERVAL '2 days' "
            "WHERE conversation_thread_id IN (%s, %s, %s)",
            (thread.id, side.thread_id, saved.thread_id),
        )
        await db_conn.commit()
        assert await thread_fork.abandoned_side_chats() == [side.thread_id]
        with (
            patch("src.server.services.thread_delete.prune_thread_dirs_soon") as prune,
            patch("src.server.services.thread_delete.publish_thread_deleted") as event,
        ):
            await SideChatSweeper().sweep_once()
        prune.assert_called_once_with(str(parent["workspace_id"]))
        assert event.await_args.kwargs["private_to"] == str(seed_user["user_id"])
        assert event.await_args.kwargs["thread_id"] == side.thread_id
        assert await get_thread_by_id(side.thread_id) is None
        assert await get_thread_by_id(thread.id) is not None
        assert (
            await thread.saver.aget_tuple(
                {"configurable": {"thread_id": side.thread_id}}
            )
            is None
        )
        kept = await fork_thread(
            ForkRequest(
                source_thread_id=saved.thread_id,
                user_id=seed_user["user_id"],
                cut=ThroughTurn(0),
            )
        )
        await db_conn.execute(
            "DELETE FROM conversation_threads WHERE conversation_thread_id = %s",
            (thread.id,),
        )
        await db_conn.commit()
        assert not await thread_fork.abandoned_side_chats()
        await SideChatSweeper().sweep_once()
        assert await get_thread_by_id(saved.thread_id) is not None
        await db_conn.execute(
            "DELETE FROM conversation_threads WHERE conversation_thread_id = %s",
            (kept.thread_id,),
        )
        await db_conn.commit()
        await SideChatSweeper().sweep_once()
        assert await get_thread_by_id(saved.thread_id) is None
    finally:
        CheckpointHistoryReader.reset_instance()


@pytest.mark.parametrize("new_run", [False, True])
@pytest.mark.parametrize("steer", [False, True])
async def test_side_chat_never_inherits_an_unanswered_tool_call(
    thread, seed_user, steer, new_run
):
    from src.server.services.forks import ForkRequest, fork_thread
    from src.server.services.forks.model import SIDE_CHAT, LatestStep
    from src.server.services.history.reader import CheckpointHistoryReader

    run_id, turn_index = await _start(thread.id, "look it up")
    action = AIMessage(
        content="", tool_calls=[{"name": "lookup", "args": {}, "id": "call-1"}]
    )
    graph = (
        StateGraph(DeltaAgentState)
        .add_node(
            "ask",
            lambda state: {
                "messages": [action, HumanMessage(content="steer")]
                if steer
                else [action]
            },
        )
        .add_edge(START, "ask")
        .compile(checkpointer=thread.saver)
    )
    await graph.ainvoke(
        {"messages": [HumanMessage(content="look it up")]},
        {
            "configurable": {"thread_id": thread.id},
            "metadata": {"run_id": run_id, "turn_index": turn_index},
        },
    )
    if new_run:
        from src.server.database.runs.lifecycle import RunOutcome, finalize_run
        from src.server.utils.checkpoint_helpers import newest_checkpoint

        await finalize_run(
            run_id=run_id, thread_id=thread.id, outcome=RunOutcome(status="cancelled"),
            newest=await newest_checkpoint(thread.saver, thread.id),
        )
        await _start(thread.id, "no checkpoint yet")
    CheckpointHistoryReader.reset_instance()
    try:
        side = await fork_thread(
            ForkRequest(
                source_thread_id=thread.id,
                user_id=seed_user["user_id"],
                cut=LatestStep(),
                kind=SIDE_CHAT,
            )
        )
        snapshot = await graph.aget_state(
            {"configurable": {"thread_id": side.thread_id}}
        )
        assert snapshot.values["messages"][-1].content == "look it up"
        await thread.saver.adelete_thread(side.thread_id)
    finally:
        CheckpointHistoryReader.reset_instance()


def _threads_client(user_id: str):
    from httpx import ASGITransport, AsyncClient

    from src.server.app.threads import router
    from src.server.utils.api import get_current_user_id
    from tests.conftest import create_test_app

    app = create_test_app(router)
    app.dependency_overrides[get_current_user_id] = lambda: user_id
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test/api/v1/threads/")


async def test_side_chat_http_lifecycle(thread, seed_user, seed_workspace, transcript_rows, db_conn):
    from src.server.database import thread_handles
    from src.server.database.conversation.threads_read import get_thread_by_id
    from src.server.services.history.reader import CheckpointHistoryReader

    CheckpointHistoryReader.reset_instance()
    try:
        with (
            patch("src.server.app.threads.fork.HOST_MODE", "oss"),
            patch("src.config.env.SIDE_CHAT_CREATION_ENABLED", True),
            patch("src.server.services.transcripts._cache", return_value=None),
            patch("src.server.services.thread_delete.prune_thread_dirs_soon"),
            patch(
                "src.server.services.thread_delete.publish_thread_deleted",
                new_callable=AsyncMock,
            ),
        ):
            async with _threads_client(str(seed_user["user_id"])) as client:
                with patch("src.config.env.SIDE_CHAT_CREATION_ENABLED", False):
                    assert (await client.post(f"{thread.id}/side-chat")).status_code == 503
                body = {"creation_key": str(uuid.uuid4())}
                created = await client.post(f"{thread.id.upper()}/side-chat", json=body)
                with patch("src.server.services.forks.service.take_snapshot", side_effect=AssertionError):
                    retry = await client.post(f"{thread.id}/side-chat", json=body)
                assert retry.json() == created.json()
                assert created.status_code == 201, created.text
                side_id = created.json()["thread_id"]
                assert side_id != thread.id

                assert not await thread_handles.current_handles([side_id])
                assert not await thread_handles.unhandled([side_id])
                assert not await thread_handles.visible(
                    seed_user["user_id"], shared_workspace_ids=[], thread_id=side_id
                )
                listing = f"{thread.id}/side-chats"
                assert (await client.get(listing)).json() == []
                run_id, index = await _start(side_id, "just an aside")
                await _run(thread.graph, side_id, run_id, index, "just an aside")
                assert (await client.get(listing)).json() == [
                    {"thread_id": side_id, "title": "just an aside"}
                ]
                index = await client.get(f"{thread.id}/transcript?list_turns=true")
                assert index.status_code == 200, index.text
                assert index.json()["to_turn"] == 3  # q1 never reached the graph
                assert "Turn 3  turn-0003.jsonl" in index.json()["text"]
                context = f"{listing}/{side_id}/context"
                upper = f"{thread.id.upper()}/side-chats"
                assert (await client.get(upper)).json() == (await client.get(listing)).json()
                attachment = await client.post(f"{upper}/{side_id.upper()}/context")
                assert attachment.status_code == 200, attachment.text
                sent = attachment.json()
                assert (sent["from_turn"], sent["to_turn"], sent["kind"]) == (
                    1,
                    1,
                    "reference",
                )
                assert sent["bookmark"]
                url = f"{side_id.upper()}/transcript?from_turn=1&to_turn=1"
                assert (await client.get(f"{url}&through=changed")).status_code == 410
                output = await client.get(f"{url}&through={sent['bookmark']}")
                assert output.status_code == 200, output.text
                text = output.json()["text"]
                assert "Turn 1\nuser: just an aside" in text and "assistant:" in text
                assert "q0" not in text and "q3" not in text
                assert (
                    await client.get(f"{side_id}/transcript?from_turn=0")
                ).status_code == 422
                assert (
                    await client.post(f"{listing}/{thread.id}/context")
                ).status_code == 404
                again = f"{context}?after={sent['bookmark']}"
                with patch("src.config.env.SIDE_CHAT_CREATION_ENABLED", False):
                    assert (await client.post(again)).json() == {"kind": "no_new_turns"}
                    keys = [str(uuid.uuid4()) for _ in range(101)]
                    missing = await client.post(again, json={"share_keys": keys})
                    assert missing.json()["kind"] == "not_shared"
                    assert sorted(missing.json()["missing"]) == sorted(keys)
                from src.server.database.runs import steers
                from src.server.services import transcript_output as output

                key = keys[0]
                await db_conn.execute(
                    """UPDATE conversation_queries SET metadata = jsonb_build_object('question_receipt', %s::text)
                        WHERE conversation_thread_id = %s AND turn_index = 0""",
                    (steers.steer_receipt(f"{seed_user['user_id']}:{key}"), thread.id),
                )
                receipt = {"share_keys": [key]}
                assert (await client.post(again, json=receipt)).json() == {"kind": "no_new_turns"}
                check = steers.missing_shares

                async def finish_during_check(*args):
                    missing = await check(*args)
                    run_id, index = await _start(side_id, "follow up")
                    await _run(thread.graph, side_id, run_id, index, "follow up")
                    return missing

                with patch.object(steers, "missing_shares", side_effect=finish_during_check):
                    changed = await client.post(again, json=receipt)
                assert changed.status_code == 409, changed.text
                new = (await client.post(again, json=receipt)).json()
                assert (new["from_turn"], new["to_turn"]) == (2, 2)

                # The side checkpoint stays unchanged while another device
                # removes the parent's share during the file read.
                original = output.read_turn_files

                async def edit_during_read(files, **kwargs):
                    await db_conn.execute(
                        """UPDATE conversation_queries SET metadata = metadata - 'question_receipt'
                            WHERE conversation_thread_id = %s AND turn_index = 0""",
                        (thread.id,),
                    )
                    return await original(files, **kwargs)

                with patch.object(output, "read_turn_files", side_effect=edit_during_read) as read:
                    stale = await client.post(again, json=receipt)
                    read.assert_awaited_once()
                assert stale.json() == {"kind": "not_shared", "missing": [key]}
                with patch.object(output, "_MAX_TEXT", 1):
                    retry = await client.post(again, json=receipt)
                    assert retry.json() == stale.json()

                reset = (await client.post(f"{context}?after=outdated")).json()
                assert reset["from_turn"] == 1
                assert reset["reset_prefixes"] == [sent["bookmark"]]
                nested = await client.post(f"{side_id}/side-chat")
                assert nested.status_code == 400
                assert nested.json()["detail"]["code"] == "nested_side_chat"
                closed = await client.delete(side_id)
                assert closed.status_code == 200, closed.text
                assert (await client.get(listing)).json() == []
                assert await get_thread_by_id(side_id) is None
                assert await get_thread_by_id(thread.id) is not None

                # Simulate deletion after the old pane passed route authorization.
                from src.server.handlers.chat.request_prep import ensure_thread, make_thread
                from src.server.models.chat import ChatRequest

                stale = ChatRequest(require_side_chat=True)
                args = (stale, side_id, str(seed_workspace["workspace_id"]), str(seed_user["user_id"]))
                assert not await make_thread(*args)
                await ensure_thread(*args, initial_query="stale follow-up")
                assert await get_thread_by_id(side_id) is None
    finally:
        CheckpointHistoryReader.reset_instance()


async def test_first_read_bounds_manifest_export(thread, seed_user, transcript_rows, monkeypatch):
    import asyncio

    from fastapi import HTTPException
    from src.server.services import transcript_output as output

    called = False

    async def stalled(*args):
        nonlocal called
        called = True
        await asyncio.Event().wait()

    monkeypatch.setattr(output.transcripts, "export_thread", stalled)
    monkeypatch.setattr(output, "_READ_SECONDS", 0.3)
    async with asyncio.timeout(3):
        with pytest.raises(HTTPException) as error:
            await output.read_transcript(thread.id, str(seed_user["user_id"]))
    assert called and error.value.status_code == 503


async def test_transcript_range_crosses_a_regular_fork_at_its_file_boundary(
    thread, seed_user, transcript_rows, monkeypatch
):
    from src.server.services import transcripts
    from src.server.services.forks import ForkRequest, fork_thread
    from src.server.services.forks.model import ThroughTurn
    from src.server.services.history.reader import CheckpointHistoryReader
    from src.server.services.transcript_output import read_transcript

    monkeypatch.setattr(transcripts, "_cache", lambda: None)
    user = seed_user["user_id"]
    CheckpointHistoryReader.reset_instance()
    try:
        child = await fork_thread(
            ForkRequest(
                source_thread_id=thread.id,
                user_id=user,
                cut=ThroughTurn(2),
            )
        )
        run_id, index = await _start(child.thread_id, "new branch")
        assert index == 3  # The ledger counts the failed turn.
        await _run(thread.graph, child.thread_id, run_id, index, "new branch")
        result = await read_transcript(child.thread_id, user, first=2, last=3)
        assert "Turn 2\nuser: q2" in result.text
        assert "Turn 3\nuser: new branch" in result.text
        assert "q0" not in result.text and "q3" not in result.text

        # File 2 is ledger turn 2, because ledger turn 1 never checkpointed.
        from src.server.services.history.branch import branch_turns
        from src.server.services.transcript_output import db

        full = await fork_thread(ForkRequest(source_thread_id=thread.id, user_id=user, cut=ThroughTurn(3)))
        tip = (await db.thread_checkpoint(thread.id)).checkpoint_id
        cut = (await branch_turns(thread.id, tip, borrow=None)).turns[-1].edit_checkpoint_id
        spec = ForkSpec(from_turn=3, checkpoint_id=cut, branch_tip=tip)
        run_id, index = await _start(thread.id, "replace last", fork=spec)
        await _run(thread.graph, thread.id, run_id, index, "replace last", checkpoint_id=cut)
        kept = await read_transcript(full.thread_id, user, first=1, last=2)
        assert "user: q0" in kept.text and "user: q2" in kept.text
        with pytest.raises(HTTPException) as missing:
            await read_transcript(full.thread_id, user, first=3, last=3)
        assert missing.value.status_code == 410
    finally:
        CheckpointHistoryReader.reset_instance()


@pytest.fixture
def shared_thread_rows(patched_get_db_connection, monkeypatch):
    with monkeypatch.context() as rows:
        app_rows(rows)
        yield


async def test_only_the_author_can_attach_a_private_aside_to_a_shared_parent(
    thread, db_conn, transcript_rows, shared_thread_rows, monkeypatch
):
    from src.server.services import transcripts
    from src.server.services.forks import ForkRequest, fork_thread
    from src.server.services.forks.model import LatestStep, SIDE_CHAT
    from src.server.services.history.reader import CheckpointHistoryReader
    from src.server.database.conversation.threads_write import update_thread_sharing
    from src.server.services.transcript_output import read_transcript, side_chat_attachment
    from src.server.services.shared_workspaces import access, thread_visibility

    monkeypatch.setattr(
        access, "caller_seat", AsyncMock(return_value=access.Seat("org"))
    )
    monkeypatch.setattr(transcripts, "_cache", lambda: None)
    seeded = await seed_shared_threads(db_conn)
    parent = seeded["shared"]
    CheckpointHistoryReader.reset_instance()
    try:
        side = await fork_thread(
            ForkRequest(
                source_thread_id=parent,
                user_id=LEE,
                cut=LatestStep(),
                kind=SIDE_CHAT,
            )
        )
        run_id, index = await _start(side.thread_id, "private question")
        await _run(thread.graph, side.thread_id, run_id, index, "private question")
        with pytest.raises(HTTPException) as share:
            await thread_visibility.set_shared(side.thread_id, LEE, True)
        assert share.value.status_code == 404
        assert await update_thread_sharing(side.thread_id, True) is None
        with pytest.raises(HTTPException) as direct:
            await read_transcript(side.thread_id, MAYA, first=1)
        assert direct.value.status_code == 404
        attachment = await side_chat_attachment(parent, side.thread_id, LEE)
        assert attachment.kind == "quote"
        assert "Turn 1\nuser: private question" in attachment.text
        assert "assistant: reply" in attachment.text
        with pytest.raises(HTTPException) as refused:
            await side_chat_attachment(parent, side.thread_id, MAYA)
        assert refused.value.status_code == 404

        from src.server.database import thread_fork
        from src.server.database.conversation.viewer_threads import workspace_threads_for_member

        empty = await fork_thread(
            ForkRequest(source_thread_id=parent, user_id=LEE, cut=LatestStep(), kind=SIDE_CHAT)
        )

        creation_key = str(uuid.uuid4())
        own = await fork_thread(
            ForkRequest(
                source_thread_id=parent, user_id=MAYA, cut=LatestStep(),
                kind=SIDE_CHAT, creation_key=creation_key,
            )
        )
        run, turn = await _start(own.thread_id, "already admitted")

        async def listed_for(member, target=side.thread_id):
            page, _ = await workspace_threads_for_member(seeded["ws"], member)
            return any(str(row["conversation_thread_id"]) == target for row in page)

        assert not await listed_for(LEE)
        with (
            patch("src.server.services.thread_delete.prune_thread_dirs_soon"),
            patch("src.server.services.thread_delete.publish_thread_deleted", new_callable=AsyncMock),
            patch("src.server.ports.thread_lifecycle_feed.publish_user_event", new_callable=AsyncMock) as notify,
        ):
            async with _threads_client(MAYA) as client:
                deleted = await client.delete(parent)
            assert deleted.status_code == 200, deleted.text
            notify.assert_awaited_once()
            author, event = notify.await_args.args
            assert author == LEE
            assert event["type"] == "thread_list_changed" and event["workspace_id"] == seeded["ws"]
        # A new first send can reuse the parent's UUID in the same workspace.
        from src.server.database.conversation import create_thread
        from src.server.database.conversation.threads_read import get_side_chats

        await create_thread(
            parent, seeded["ws"], "completed", created_by=MAYA, shared_with_workspace=True,
        )
        assert not await thread_fork.existing_side_chat(
            db_conn, seeded["ws"], parent, MAYA, creation_key
        )
        assert not await get_side_chats(parent, seeded["ws"], LEE)
        # The deleting member's run may finish. Neither a steer nor a
        # subsequent turn may enter the chat awaiting the hourly sweep.
        from src.server.database.runs import steers

        with pytest.raises(thread_fork.SideChatClosedError):
            await steers.admit_steer(
                thread_id=own.thread_id, run_id=run, payload={"content": "late"},
                idempotency_key=f"steer:{uuid.uuid4()}",
            )
        await _run(thread.graph, own.thread_id, run, turn, "already admitted")
        with pytest.raises(thread_fork.SideChatClosedError):
            await _start(own.thread_id, "too late")
        assert own.thread_id in await thread_fork.abandoned_side_chats()
        assert not await get_side_chats(parent, seeded["ws"], MAYA)
        with pytest.raises(HTTPException) as closed:
            await side_chat_attachment(parent, own.thread_id, MAYA)
        assert closed.value.status_code == 404
        run, turn = await _start(side.thread_id, "still mine")
        await _run(thread.graph, side.thread_id, run, turn, "still mine")
        assert await listed_for(LEE)
        assert not await listed_for(LEE, empty.thread_id)
        assert not await listed_for(MAYA)
        assert side.thread_id not in await thread_fork.abandoned_side_chats()
        assert await update_thread_sharing(side.thread_id, True) is None
        with pytest.raises(HTTPException) as gone:
            await side_chat_attachment(parent, side.thread_id, LEE)
        assert gone.value.status_code == 404

        # A recipient could ask the fork's agent about its copied checkpoint
        # even if the borrowed transcript files are unavailable to them.
        from src.server.services.forks.model import ThroughTurn

        source = side.thread_id
        for turn in range(2):
            branch = await fork_thread(
                ForkRequest(source_thread_id=source, user_id=LEE, cut=ThroughTurn(turn))
            )
            source = branch.thread_id
            with pytest.raises(HTTPException) as share:
                await thread_visibility.set_shared(source, LEE, True)
            assert share.value.status_code == 404
            assert await update_thread_sharing(source, True) is None
            run_id, index = await _start(source, "follow-up")
            await _run(thread.graph, source, run_id, index, "follow-up")
    finally:
        CheckpointHistoryReader.reset_instance()


async def test_forks_of_a_side_chat_only_borrow_visible_files(
    thread, seed_user, transcript_rows, monkeypatch
):
    from src.server.services import transcripts
    from src.server.services.forks import ForkRequest, fork_thread
    from src.server.services.forks.model import SIDE_CHAT, LatestStep, ThroughTurn
    from src.server.services.history.reader import CheckpointHistoryReader
    from src.server.services.transcript_output import read_transcript

    monkeypatch.setattr(transcripts, "_cache", lambda: None)
    from src.server.database.thread_transcripts import thread_checkpoint
    from src.server.services.forks.start import ThreadStart

    user = seed_user["user_id"]
    CheckpointHistoryReader.reset_instance()
    try:
        parent = await fork_thread(
            ForkRequest(source_thread_id=thread.id, user_id=user, cut=ThroughTurn(3))
        )
        side = await fork_thread(
            ForkRequest(
                source_thread_id=parent.thread_id,
                user_id=user,
                cut=LatestStep(),
                kind=SIDE_CHAT,
            )
        )
        branch = side.thread_id
        for turn in range(1, 4):
            if turn > 1:
                fork = await fork_thread(
                    ForkRequest(
                        source_thread_id=branch,
                        user_id=user,
                        cut=ThroughTurn(turn - 2),
                    )
                )
                branch = fork.thread_id
            start = ThreadStart.parse((await thread_checkpoint(branch)).fork)
            assert {thread.id, parent.thread_id} <= set(start.history_sources)
            assert not {thread.id, parent.thread_id}.intersection(f.thread_id for f in start.borrowed)
            question = f"visible {turn}"
            run_id, index = await _start(branch, question)
            await _run(thread.graph, branch, run_id, index, question)
            result = await read_transcript(branch, user, first=1)
            assert result.to_turn == turn
            for n in range(1, turn + 1):
                assert f"Turn {n}\nuser: visible {n}" in result.text
            assert "q0" not in result.text
    finally:
        CheckpointHistoryReader.reset_instance()


@pytest.mark.parametrize(("limit", "spare"), [("_MAX_BYTES", 0), ("_MAX_TEXT", 0), ("_MAX_TEXT", 8)])
async def test_attachment_stops_at_last_readable_turn(
    thread, seed_user, transcript_rows, monkeypatch, limit, spare
):
    from src.server.services import transcripts, transcript_output as output
    from src.server.services.forks import ForkRequest, fork_thread
    from src.server.services.forks.model import SIDE_CHAT, LatestStep
    from src.server.services.history.reader import CheckpointHistoryReader

    monkeypatch.setattr(transcripts, "_cache", lambda: None)
    user = seed_user["user_id"]
    CheckpointHistoryReader.reset_instance()
    try:
        side = await fork_thread(
            ForkRequest(
                source_thread_id=thread.id,
                user_id=user,
                cut=LatestStep(),
                kind=SIDE_CHAT,
            )
        )
        sid = side.thread_id
        for question in ("first", "later"):
            run_id, index = await _start(sid, question)
            await _run(thread.graph, sid, run_id, index, question)
        row = await output.db.thread_checkpoint(sid)
        entries = await transcripts.saved_turns(sid, row)
        lengths = [
            (await output.read_transcript(sid, user, first=i, last=i)).text
            for i in (1, 2)
        ]
        capacity = (
            max(e["bytes"] for e in entries)
            if limit == "_MAX_BYTES"
            else len(lengths[0]) + spare
        )
        # A second batch has to keep its original turn numbers.
        monkeypatch.setattr(output, "_BATCH_BYTES", 1)
        both = await output.read_transcript(sid, user, first=1, last=2)
        assert both.text == "\n\n".join(lengths)
        monkeypatch.setattr(output, limit, capacity)
        with pytest.raises(HTTPException) as oversized:
            await output.read_transcript(sid, user, first=1, last=2)
        assert oversized.value.status_code == 413
        with patch.object(output, "read_turn_files", wraps=output.read_turn_files) as read:
            first = await output.side_chat_attachment(thread.id, sid, user)
            read.assert_awaited_once()
        assert (first.kind, first.from_turn, first.to_turn, first.more) == (
            "reference",
            1,
            1,
            True,
        )
        second = await output.side_chat_attachment(thread.id, sid, user, first.bookmark)
        assert (second.from_turn, second.to_turn, second.more) == (2, 2, False)
        for part, expected in zip((first, second), lengths, strict=True):
            result = await output.read_transcript(
                sid, user, first=part.from_turn, last=part.to_turn
            )
            assert result.text == expected
        if spare == 8:
            # Both files fit in one batch, but even turn 2's heading won't fit.
            from src.server.database.workspace_file_blobs import BlobFetchError
            from src.server.services import transcript_files

            original = transcript_files.stored_db.load_transcript_contents

            async def missing_second(files):
                return await original([f for f in files if f.path != entries[1]["file"]])

            with (
                patch.object(transcript_files.stored_db, "load_transcript_contents", side_effect=missing_second) as read,
                patch.object(transcript_files, "_download", side_effect=BlobFetchError("gone")),
            ):
                monkeypatch.setattr(output, "_BATCH_BYTES", sum(e["bytes"] for e in entries))
                assert await output.side_chat_attachment(thread.id, sid, user) == first
                read.assert_awaited_once()
                assert len(read.await_args.args[0]) == 2
                with pytest.raises(HTTPException) as oversized:
                    await output.read_transcript(sid, user, first=1, last=2)
                assert oversized.value.status_code == 413
                monkeypatch.setattr(output, limit, capacity + 1)
                with pytest.raises(HTTPException) as missing:
                    await output.side_chat_attachment(thread.id, sid, user)
                assert missing.value.status_code == 409
        monkeypatch.setattr(output, limit, 1)
        with pytest.raises(HTTPException) as refused:
            await output.side_chat_attachment(thread.id, sid, user)
        assert refused.value.status_code == 413
    finally:
        CheckpointHistoryReader.reset_instance()


async def test_fork_keeps_unchanged_files_when_source_regenerates(
    thread, seed_user, transcript_rows, monkeypatch
):
    from src.server.services import transcripts, transcript_output as output
    from src.server.services.forks import ForkRequest, fork_thread
    from src.server.services.forks.model import SIDE_CHAT, LatestStep, ThroughTurn
    from src.server.services.history.reader import CheckpointHistoryReader

    monkeypatch.setattr(transcripts, "_cache", lambda: None)
    user = seed_user["user_id"]
    CheckpointHistoryReader.reset_instance()
    try:
        side = await fork_thread(
            ForkRequest(
                source_thread_id=thread.id,
                user_id=user,
                cut=LatestStep(),
                kind=SIDE_CHAT,
            )
        )
        sid = side.thread_id
        for question in ("first", "later"):
            run_id, index = await _start(sid, question)
            await _run(thread.graph, sid, run_id, index, question)
            if index == 0:
                first_tip = (await output.db.thread_checkpoint(sid)).checkpoint_id
        child = await fork_thread(
            ForkRequest(source_thread_id=sid, user_id=user, cut=ThroughTurn(1))
        )
        # A new run for the second turn breaks only that part of the segment.
        tip = (await output.db.thread_checkpoint(sid)).checkpoint_id
        spec = ForkSpec(from_turn=1, checkpoint_id=first_tip, branch_tip=tip)
        run_id, index = await _start(sid, "replacement", fork=spec)
        await _run(
            thread.graph, sid, run_id, index, "replacement", checkpoint_id=first_tip
        )
        first = await output.read_transcript(child.thread_id, user, first=1, last=1)
        assert "Turn 1\nuser: first" in first.text
        with pytest.raises(HTTPException) as changed:
            await output.read_transcript(child.thread_id, user, first=2, last=2)
        assert changed.value.status_code == 410
    finally:
        CheckpointHistoryReader.reset_instance()


@pytest.mark.parametrize("partial", [False, True])
async def test_live_save_returns_only_the_checkpoint_prefix(thread, transcript_rows, partial):
    from harness.agent.transcript import TranscriptTarget, Window
    from src.server.database.thread_transcripts import thread_checkpoint
    from src.server.services import transcripts
    from src.server.services.history.reader import CheckpointHistoryReader

    CheckpointHistoryReader.reset_instance()
    try:
        row = await thread_checkpoint(thread.id)
        state = await thread.graph.aget_state({"configurable": {"thread_id": thread.id}})
        messages = list(state.values["messages"])
        if partial:
            messages.append(HumanMessage(content="still writing", id="partial"))
        assert await transcripts.save_live(
            TranscriptTarget(thread.id), messages, window=Window.of(state.values)
        )
        entries = await transcripts.saved_turns(thread.id, row)
        assert [entry["turn"] for entry in entries] == [1, 2, 3]
    finally:
        CheckpointHistoryReader.reset_instance()


async def test_sweep_waits_for_the_borrower_commit_without_a_writer_guard(
    thread, seed_user, test_db_pool
):
    import asyncio

    from src.server.database import thread_fork
    from src.server.database.conversation.threads_read import get_thread_by_id
    from src.server.services import writer_guard
    from src.server.services.forks import ForkRequest, fork_thread
    from src.server.services.forks.cleanup import SideChatSweeper
    from src.server.services.forks.model import LatestStep, SIDE_CHAT, ThroughTurn
    from src.server.services.history.reader import CheckpointHistoryReader

    user = seed_user["user_id"]
    CheckpointHistoryReader.reset_instance()
    hold = thread_fork.hold_thread_row
    locked = asyncio.get_running_loop().create_future()
    release = asyncio.Event()

    async def wait_before_commit(conn, source):
        await hold(conn, source)
        locked.set_result(conn.info.backend_pid)
        await release.wait()

    try:
        side = await fork_thread(
            ForkRequest(source_thread_id=thread.id, user_id=user, cut=LatestStep(), kind=SIDE_CHAT)
        )
        run_id, index = await _start(side.thread_id, "keep me")
        await _run(thread.graph, side.thread_id, run_id, index, "keep me")
        async with test_db_pool.connection() as db:
            await db.execute("DELETE FROM conversation_threads WHERE conversation_thread_id = %s", (thread.id,))

        check = thread_fork.abandoned_owner
        checking = asyncio.Event()
        checked = {}

        async def recheck(thread_id, conn):
            checking.set()
            checked[thread_id] = await check(thread_id, conn)
            return checked[thread_id]

        with (
            patch.object(writer_guard, "guard_enabled", return_value=False),
            patch.object(thread_fork, "hold_thread_row", wait_before_commit),
            patch.object(thread_fork, "abandoned_owner", recheck),
        ):
            async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
                tasks.create_task(fork_thread(
                    ForkRequest(source_thread_id=side.thread_id, user_id=user, cut=ThroughTurn(0))
                ))
                borrower_pid = await locked
                tasks.create_task(SideChatSweeper().sweep_once())
                await checking.wait()
                async with test_db_pool.connection() as db:
                    while not await (await db.execute(
                        """SELECT 1 FROM pg_stat_activity
                           WHERE %s = ANY(pg_blocking_pids(pid))""",
                        (borrower_pid,),
                    )).fetchone():
                        await asyncio.sleep(0.01)
                release.set()
        assert checked[side.thread_id] is None
        assert await get_thread_by_id(side.thread_id) is not None
    finally:
        CheckpointHistoryReader.reset_instance()

_SHARE = "<details>\n<summary>[Side chat · Aside]</summary>\n\n```\nquote\n```\n</details>"


async def test_steer_receipt_follows_the_retained_message(thread, db_conn, seed_user):
    from src.server.database.runs import steers

    user = seed_user["user_id"]
    key = str(uuid.uuid4())
    run, turn = await _start(thread.id, "question")

    async def kept():
        return not await steers.missing_shares(thread.id, [key], user)

    assert not await kept()
    admitted = await steers.admit_steer(
        thread_id=thread.id, run_id=run,
        payload={"user_id": user, "request_key": key, "content": _SHARE},
        idempotency_key=f"steer:{key}",
    )
    assert await kept()
    assert await steers.missing_shares(thread.id, [key], "another") == [key]
    other = str(uuid.uuid4())
    async with _threads_client(user) as client:
        response = await client.post(
            f"{thread.id}/missing-shares", json={"share_keys": [key, other]}
        )
        assert response.status_code == 200, response.text
        assert response.json() == [other]
    async with _threads_client("another") as client:
        response = await client.post(
            f"{thread.id}/missing-shares", json={"share_keys": [key]}
        )
        assert response.status_code == 403

    # Detached recovery and failed archive reads both finalize without
    # steering_inputs. Delivery itself must survive outbox expiry.
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    jobs = [admitted["job_id"]]
    assert await steers.hold_jobs(jobs, owner=("run", run)) == jobs
    assert await steers.confirm_jobs(jobs, owner=("run", run)) == jobs
    await finalize_run(
        thread_id=thread.id, run_id=run,
        outcome=RunOutcome(status="completed", metadata={"user_id": user}),
    )
    await db_conn.execute("DELETE FROM hook_outbox WHERE idempotency_key = %s", (f"steer:{key}",))
    assert await kept()
    await db_conn.execute(
        "DELETE FROM conversation_responses WHERE conversation_response_id = %s", (run,)
    )
    assert not await kept()
    # Promoted steers live on the question even without a response.
    await db_conn.execute(
        """UPDATE conversation_queries
              SET metadata = jsonb_build_object('question_receipt', %s::text)
            WHERE conversation_thread_id = %s AND turn_index = %s""",
        (steers.steer_receipt(f"{user}:{key}"), thread.id, turn),
    )
    assert await kept()
    await db_conn.execute(
        "DELETE FROM conversation_queries WHERE conversation_thread_id = %s AND turn_index = %s",
        (thread.id, turn),
    )
    assert not await kept()


async def test_regenerate_retains_only_steers_in_the_input(thread, db_conn, seed_user, transcript_rows):
    from src.server.database.thread_transcripts import thread_checkpoint
    from src.server.database.runs import steers
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run
    from src.server.services.report_back.steer import take_steers_ahead

    user = seed_user["user_id"]
    ahead, later = str(uuid.uuid4()), str(uuid.uuid4())

    async def queue(run, key, content=_SHARE):
        admitted = await steers.admit_steer(
            thread_id=thread.id, run_id=run,
            payload={"user_id": user, "request_key": key, "content": content},
            idempotency_key=f"steer:{key}",
        )
        return admitted["job_id"]

    async def finish(run):
        await finalize_run(
            thread_id=thread.id, run_id=run,
            outcome=RunOutcome(status="completed", metadata={"user_id": user}),
        )

    first, _ = await _start(thread.id, "previous turn")
    queued = await queue(first, ahead)
    await finish(first)
    run, turn = await _start(thread.id, "next question")
    assert [job.job_id for job in await take_steers_ahead(thread.id, run)] == [queued]
    mid = await queue(run, later)
    plain_key = str(uuid.uuid4())
    plain = await queue(run, plain_key, "ordinary steering")
    assert set(await steers.hold_jobs([mid, plain], owner=("run", run))) == {mid, plain}
    jobs = [queued, mid, plain]
    assert set(await steers.confirm_jobs(jobs, owner=("run", run))) == set(jobs)
    await finish(run)
    await db_conn.execute("DELETE FROM hook_outbox WHERE conversation_thread_id = %s", (thread.id,))
    assert await steers.missing_shares(thread.id, [plain_key], user) == [plain_key]
    keys = [ahead, later]
    assert await steers.missing_shares(thread.id, keys, user) == []
    for preserve in (True, False):
        fork = ForkSpec(
            from_turn=turn, checkpoint_id=str(uuid.uuid4()),
            branch_tip=(await thread_checkpoint(thread.id)).checkpoint_id,
            preserve_query_at_fork=preserve,
        )
        replacement, _ = await _start(thread.id, "replacement", fork=fork, query=not preserve)
        assert await steers.missing_shares(thread.id, keys, user) == ([later] if preserve else keys)
        assert await steers.missing_shares(thread.id, keys, "another") == keys
        await finish(replacement)
