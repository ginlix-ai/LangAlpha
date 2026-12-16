"""A checkpointed thread with a missing run, and helpers for extending its branch."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import patch

import pytest_asyncio
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import START, StateGraph

from harness.agent.state import DeltaAgentState

DEAD_TURN = 1


def reply_graph(saver):
    def reply(state):
        n = len(state["messages"])
        return {"messages": [AIMessage(content=f"reply {n}", id=f"ai-{uuid.uuid4()}")]}

    return (
        StateGraph(DeltaAgentState)
        .add_node("reply", reply)
        .add_edge(START, "reply")
        .compile(checkpointer=saver)
    )


async def start_turn(
    thread_id,
    text,
    *,
    fork=None,
    turn_index=None,
    query=True,
    query_type="initial",
    request_key=None,
    conn=None,
):
    from src.server.database.runs.lifecycle import QuerySpec, start_run

    run_id = str(uuid.uuid4())
    row = await start_run(
        run_id=run_id,
        thread_id=thread_id,
        request_key=request_key or str(uuid.uuid4()),
        turn_index=turn_index,
        query=(
            QuerySpec(query_id=str(uuid.uuid4()), content=text, query_type=query_type)
            if query
            else None
        ),
        fork=fork,
        metadata={"msg_type": "agent"},
        conn=conn,
    )
    return run_id, row["turn_index"]


async def run_turn(
    graph, thread_id, run_id, turn_index, text, *, checkpoint_id=None, conn=None
):
    """The graph half of a turn: stamped the way ``build_graph_config`` stamps
    a run, then committed the way the finalize commits it."""
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run
    from src.server.utils.checkpoint_helpers import newest_checkpoint

    configurable = {"thread_id": thread_id}
    if checkpoint_id:
        configurable["checkpoint_id"] = checkpoint_id
    config = {
        "configurable": configurable,
        "metadata": {"run_id": run_id, "turn_index": turn_index},
    }
    payload = {"messages": [HumanMessage(content=text)]} if text else None
    await graph.ainvoke(payload, config)
    await finalize_run(
        run_id=run_id,
        thread_id=thread_id,
        outcome=RunOutcome(status="completed"),
        newest=await newest_checkpoint(graph.checkpointer, thread_id),
        conn=conn,
    )


@pytest_asyncio.fixture(name="thread", loop_scope="session")
async def checkpointed_thread(seed_workspace, test_db_pool, patched_get_db_connection):
    """Turns 0, 2 and 3 ran; turn 1's run failed before the graph wrote
    anything. Turn 2's slice is stored, as the turn finalize stores it."""
    from src.server.database.conversation import create_thread
    from src.server.database.conversation import turn_slices as slices_db
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    saver = AsyncPostgresSaver(test_db_pool)
    graph = reply_graph(saver)
    thread_id = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread_id,
        workspace_id=str(seed_workspace["workspace_id"]),
        current_status="completed",
        msg_type="agent",
    )
    runs = {}
    for text in ("q0", "q1", "q2", "q3"):
        run_id, turn_index = await start_turn(thread_id, text)
        runs[turn_index] = run_id
        if turn_index == DEAD_TURN:
            await finalize_run(
                run_id=run_id, thread_id=thread_id, outcome=RunOutcome(status="error")
            )
        else:
            await run_turn(graph, thread_id, run_id, turn_index, text)
    await slices_db.upsert_turn_slices(
        [
            slices_db.TurnRow(
                runs[2],
                thread_id,
                slices_db.StoredSlice("in-2", "tail-2", "k", "msgpack", b"\x80"),
            )
        ]
    )
    from src.server import runtime

    with (
        patch(
            "src.server.handlers.checkpoint_handler.get_checkpointer",
            return_value=saver,
        ),
        patch.object(runtime, "checkpointer", saver),
    ):
        yield SimpleNamespace(id=thread_id, graph=graph, saver=saver, runs=runs)
    await saver.adelete_thread(thread_id)
