"""The branch walk on real Postgres agrees with the in-process walk.

The table path restates ``is_turn_boundary`` and ``_resumed_by_later_run`` in
SQL, and the ``alist`` walk other savers take runs them in Python. A boundary
rule added to only one side shows up here as the two paths disagreeing.
"""

from __future__ import annotations

import asyncio
import random
import uuid
from unittest.mock import AsyncMock

import psycopg
import pytest
import pytest_asyncio
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import START, StateGraph
from langgraph.types import Command, interrupt

from harness.agent.state import DeltaAgentState
from src.server.database.conversation import turn_slices as slices_db
from src.server.handlers import checkpoint_handler
from src.server.services.history import branch
from src.server.services.history.reader import turn_anchors
from src.server.utils import checkpoint_helpers
from src.server.utils.checkpoint_helpers import (
    CheckpointBranchTipNotFound,
    _walk_via_alist,
    _walk_via_tables,
    run_tail_id,
    walk_current_branch_boundaries,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest_asyncio.fixture(loop_scope="session")
async def saver(test_db_pool):
    return AsyncPostgresSaver(test_db_pool)  # binds the running loop


def _graph(saver, *, asks=True):
    """``ask`` waits on the user and ``reply`` follows. ``asks=False`` is
    another agent holding the same node, one that runs without asking."""

    def ask(state):
        if not asks:
            return {"messages": [AIMessage(content="refused", id="ai-refused")]}
        answer = interrupt({"action_requests": [{"description": "go?"}]})
        return {"messages": [AIMessage(content=f"asked: {answer}", id="ai-asked")]}

    def reply(state):
        return {"messages": [AIMessage(content="reply", id=f"ai-{len(state['messages'])}")]}

    return (
        StateGraph(DeltaAgentState)
        .add_node("ask", ask)
        .add_node("reply", reply)
        .add_edge(START, "ask")
        .add_edge("ask", "reply")
        .compile(checkpointer=saver)
    )


def _cfg(thread_id, *, run_id=None, checkpoint_id=None):
    cfg = {"configurable": {"thread_id": thread_id}}
    if checkpoint_id:
        cfg["configurable"]["checkpoint_id"] = checkpoint_id
    if run_id:
        cfg["metadata"] = {"run_id": run_id}
    return cfg


async def _interrupted_turn(graph, thread_id):
    await graph.ainvoke(
        {"messages": [HumanMessage(content="q0", id="h-0")]},
        _cfg(thread_id, run_id="run-0"),
    )
    state = await graph.aget_state(_cfg(thread_id))
    return state.config["configurable"]["checkpoint_id"], state.interrupts[0].id


async def _both_walks(saver, thread_id, tip=None, strict=False):
    """Walk both paths, assert they agree, and return the boundary ids."""
    tables = await _walk_via_tables(saver, thread_id, tip, strict, "")
    assert tables == await _walk_via_alist(saver, thread_id, tip, strict, "")
    return [b.checkpoint_id for b in tables[0]]


async def test_resume_of_cancelled_calls_is_its_own_boundary(saver):
    thread = str(uuid.uuid4())
    graph = _graph(saver)
    interrupt_tip, interrupt_id = await _interrupted_turn(graph, thread)
    await graph.aupdate_state(
        _cfg(thread),
        {"messages": [AIMessage(content="Not run", id="ai-cancelled")]},
        as_node="ask",
    )
    await graph.ainvoke(Command(resume={interrupt_id: "yes"}), _cfg(thread, run_id="run-1"))

    boundaries = await _both_walks(saver, thread)
    assert len(boundaries) == 2
    assert boundaries[1] == interrupt_tip


async def test_a_retry_at_an_update_the_thread_moved_past_keeps_its_turns(saver):
    """langgraph 1.2.16 opens such a retry with a fork checkpoint, which the
    later-run rule reads past as it does the update beneath it."""
    thread = str(uuid.uuid4())
    graph = _graph(saver)
    interrupt_tip, interrupt_id = await _interrupted_turn(graph, thread)
    await graph.aupdate_state(
        _cfg(thread),
        {"messages": [AIMessage(content="Not run", id="ai-cancelled")]},
        as_node="ask",
    )
    update = (await graph.aget_state(_cfg(thread))).config["configurable"]["checkpoint_id"]
    await graph.ainvoke(Command(resume={interrupt_id: "yes"}), _cfg(thread, run_id="run-1"))
    assert (await _both_walks(saver, thread))[1] == interrupt_tip

    await graph.ainvoke(None, _cfg(thread, run_id="run-2", checkpoint_id=update))

    boundaries = await _both_walks(saver, thread)
    assert len(boundaries) == 2
    assert boundaries[1] == interrupt_tip


async def test_resume_by_an_agent_that_does_not_ask_is_its_own_boundary(saver):
    thread = str(uuid.uuid4())
    interrupt_tip, interrupt_id = await _interrupted_turn(_graph(saver), thread)
    await _graph(saver, asks=False).ainvoke(
        Command(resume={interrupt_id: "yes"}), _cfg(thread, run_id="run-1")
    )

    assert (await _both_walks(saver, thread))[1:] == [interrupt_tip]


async def test_interrupt_continued_by_its_own_run_is_no_boundary(saver):
    thread = str(uuid.uuid4())
    graph = _graph(saver)
    await _interrupted_turn(graph, thread)
    await graph.aupdate_state(
        _cfg(thread, run_id="run-0"),
        {"messages": [AIMessage(content="note", id="ai-note")]},
        as_node="ask",
    )
    await graph.ainvoke(None, _cfg(thread, run_id="run-0"))

    assert len(await _both_walks(saver, thread)) == 1


async def test_new_message_over_an_unanswered_interrupt_is_one_boundary(saver):
    thread = str(uuid.uuid4())
    graph = _graph(saver)
    interrupt_tip, _ = await _interrupted_turn(graph, thread)
    await graph.ainvoke(
        {"messages": [HumanMessage(content="q1", id="h-1")]},
        _cfg(thread, run_id="run-1"),
    )

    boundaries = await _both_walks(saver, thread)
    assert len(boundaries) == 2
    assert interrupt_tip not in boundaries


async def test_answered_interrupt_and_an_interrupt_at_the_tip(saver):
    thread = str(uuid.uuid4())
    graph = _graph(saver)
    _, interrupt_id = await _interrupted_turn(graph, thread)
    assert len(await _both_walks(saver, thread)) == 1  # nothing after it yet

    await graph.ainvoke(Command(resume={interrupt_id: "yes"}), _cfg(thread, run_id="run-1"))
    assert len(await _both_walks(saver, thread)) == 2  # the resume writes __resume__
    boundaries, _ = await _walk_via_tables(saver, thread, None, False, "")
    assert not boundaries[1].is_input
    assert boundaries[1].interrupts == [
        {"id": interrupt_id, "value": {"action_requests": [{"description": "go?"}]}}
    ]


async def test_asks_raised_in_one_step_list_in_the_savers_order(saver):
    """checkpoint-postgres 3.2 loads a step's writes by task path, not task id,
    so the SQL walk has to sort the same way or list parallel asks shuffled."""
    names = ["alpha", "bravo", "charlie", "delta"]

    def asker(name):
        def node(state):
            return {"messages": [AIMessage(content=interrupt(name), id=f"ai-{name}")]}

        return node

    builder = StateGraph(DeltaAgentState)
    for name in names:
        builder.add_node(name, asker(name)).add_edge(START, name)
    graph = builder.compile(checkpointer=saver)
    # Task ids are random per checkpoint, so several threads all but ensure
    # one where task-id order is not task-path order.
    for _ in range(4):
        thread = str(uuid.uuid4())
        await graph.ainvoke(
            {"messages": [HumanMessage(content="q0", id="h-0")]}, _cfg(thread)
        )
        state = await graph.aget_state(_cfg(thread))
        resume = {i.id: "ok" for i in state.interrupts}
        await graph.ainvoke(Command(resume=resume), _cfg(thread))
        await _both_walks(saver, thread)


async def test_an_answered_turn_regenerates_with_its_answer(saver, monkeypatch):
    """The answered turn's regenerate checkpoint holds the answer, so the
    reply reruns and nothing asks. At the resume boundary itself langgraph
    drops the answer and asks again, beside the turn's kept answer row."""
    thread = str(uuid.uuid4())
    graph = _graph(saver)
    interrupt_tip, interrupt_id = await _interrupted_turn(graph, thread)
    await graph.ainvoke(Command(resume={interrupt_id: "yes"}), _cfg(thread, run_id="run-1"))
    await _both_walks(saver, thread)  # the two walks find the same answered step

    monkeypatch.setattr(branch, "get_checkpointer", lambda: saver)
    monkeypatch.setattr(
        branch.queries_db,
        "get_query_turn_indexes",
        AsyncMock(return_value=[0, 1]),
    )
    turns = (await checkpoint_handler.get_thread_turns(thread)).turns
    regenerate_at = turns[1].regenerate_checkpoint_id
    assert regenerate_at != interrupt_tip

    await graph.ainvoke(None, _cfg(thread, run_id="run-2", checkpoint_id=regenerate_at))
    state = await graph.aget_state(_cfg(thread))
    assert not state.interrupts
    assert [m.content for m in state.values["messages"]].count("asked: yes") == 1

    await graph.ainvoke(None, _cfg(thread, run_id="run-3", checkpoint_id=interrupt_tip))
    assert (await graph.aget_state(_cfg(thread))).interrupts


def _two_question_graph(saver):
    """The answered step's next step asks again: an order approved at the
    gate whose tools step then asks the user something."""

    def gate(state):
        answer = interrupt({"action_requests": [{"description": "place it?"}]})
        return {"messages": [AIMessage(content=f"gate: {answer}", id="ai-gate")]}

    def ask(state):
        answer = interrupt({"action_requests": [{"description": "which one?"}]})
        return {"messages": [AIMessage(content=f"asked: {answer}", id="ai-asked")]}

    def reply(state):
        return {"messages": [AIMessage(content="reply", id=f"ai-{len(state['messages'])}")]}

    return (
        StateGraph(DeltaAgentState)
        .add_node("gate", gate)
        .add_node("ask", ask)
        .add_node("reply", reply)
        .add_edge(START, "gate")
        .add_edge("gate", "ask")
        .add_edge("ask", "reply")
        .compile(checkpointer=saver)
    )


async def test_an_answered_step_that_asked_again_keeps_its_boundary(
    saver, monkeypatch
):
    """Turn 1's answered step finished on the checkpoint turn 2's answer is
    written on. A fork there deletes turn 2 and leaves that answer behind,
    so turn 1 regenerates at its own boundary and no regenerate checkpoint
    opens another turn."""
    thread = str(uuid.uuid4())
    graph = _two_question_graph(saver)
    gate_tip, gate_id = await _interrupted_turn(graph, thread)
    await graph.ainvoke(Command(resume={gate_id: "yes"}), _cfg(thread, run_id="run-1"))
    ask_state = await graph.aget_state(_cfg(thread))
    ask_tip = ask_state.config["configurable"]["checkpoint_id"]
    await graph.ainvoke(
        Command(resume={ask_state.interrupts[0].id: "this"}), _cfg(thread, run_id="run-2")
    )
    assert (await _both_walks(saver, thread))[1:] == [gate_tip, ask_tip]

    monkeypatch.setattr(branch, "get_checkpointer", lambda: saver)
    monkeypatch.setattr(
        branch.queries_db,
        "get_query_turn_indexes",
        AsyncMock(return_value=[0, 1, 2]),
    )
    turns = (await checkpoint_handler.get_thread_turns(thread)).turns
    assert [t.regenerate_checkpoint_id for t in turns][1] == gate_tip
    assert turns[2].regenerate_checkpoint_id not in (gate_tip, ask_tip)


async def test_a_fork_walks_only_its_own_branch(saver):
    thread = str(uuid.uuid4())
    graph = _graph(saver, asks=False)
    await graph.ainvoke({"messages": [HumanMessage(content="q0", id="h-0")]}, _cfg(thread))
    first_turn_tip = (await graph.aget_state(_cfg(thread))).config["configurable"]["checkpoint_id"]
    await graph.ainvoke({"messages": [HumanMessage(content="q1", id="h-1")]}, _cfg(thread))
    old_tip = (await graph.aget_state(_cfg(thread))).config["configurable"]["checkpoint_id"]
    await graph.ainvoke(
        {"messages": [HumanMessage(content="q1 edited", id="h-1b")]},
        _cfg(thread, checkpoint_id=first_turn_tip),
    )

    newest = await _both_walks(saver, thread)
    old = await _both_walks(saver, thread, tip=old_tip, strict=True)
    assert len(newest) == len(old) == 2
    assert newest[0] == old[0] and newest[1] != old[1]

    with pytest.raises(CheckpointBranchTipNotFound):
        await _walk_via_tables(saver, thread, "missing", True, "")
    with pytest.raises(CheckpointBranchTipNotFound):
        await _walk_via_alist(saver, thread, "missing", True, "")


async def test_a_failed_sql_walk_raises_rather_than_walking_in_process(
    saver, monkeypatch
):
    """Schema drift (a renamed column, say) fails the read where it happened
    instead of decoding the whole thread on the event loop."""
    thread = str(uuid.uuid4())
    graph = _graph(saver, asks=False)
    await graph.ainvoke({"messages": [HumanMessage(content="q0", id="h-0")]}, _cfg(thread))
    monkeypatch.setattr(
        checkpoint_helpers,
        "_BRANCH_BOUNDARIES_SQL",
        checkpoint_helpers._BRANCH_BOUNDARIES_SQL.replace(
            "parent_checkpoint_id", "parent_id"
        ),
    )

    async def no_alist(*args, **kwargs):
        raise AssertionError("walked in process")

    monkeypatch.setattr(checkpoint_helpers, "_walk_via_alist", no_alist)
    with pytest.raises(psycopg.errors.UndefinedColumn):
        await walk_current_branch_boundaries(saver, thread)


# --- the walk steps over a settled turn by its stored slice ---


@pytest.fixture
def spans(monkeypatch):
    """The thread's stored slices as the walk reads them, last checkpoint to
    first; a test fills it."""
    stored: dict[str, str] = {}
    monkeypatch.setattr(slices_db, "get_turn_spans", AsyncMock(return_value=stored))
    return stored


async def _settle(saver, thread_id, spans):
    """Store each turn's slice bounds, as replay does once a turn settles."""
    boundaries, tip = await _walk_via_alist(saver, thread_id, None, False, "")
    anchors = turn_anchors(boundaries, tip)
    spans.update({a.tail_checkpoint_id: a.input_checkpoint_id for a in anchors})
    return anchors


async def _message_turns(graph, thread_id, count):
    for n in range(count):
        await graph.ainvoke(
            {"messages": [HumanMessage(content=f"q{n}", id=f"h-{n}")]},
            _cfg(thread_id, run_id=f"run-{n}"),
        )


async def _inside(saver, thread_id, anchor):
    """The checkpoints of a turn between its first and its last."""
    async with saver._cursor() as cur:
        await cur.execute(
            "SELECT checkpoint_id FROM checkpoints WHERE thread_id = %s "
            "AND checkpoint_id > %s AND checkpoint_id < %s ORDER BY checkpoint_id",
            (thread_id, anchor.input_checkpoint_id, anchor.tail_checkpoint_id),
        )
        return [r["checkpoint_id"] for r in await cur.fetchall()]


async def test_a_settled_turn_is_stepped_over(saver, spans):
    """The first turn's inner checkpoints are taken away, so only a walk that
    never visits them still reaches its message."""
    thread = str(uuid.uuid4())
    await _message_turns(_graph(saver, asks=False), thread, 3)
    anchors = await _settle(saver, thread, spans)
    whole = await _walk_via_tables(saver, thread, None, False, "")
    async with saver._cursor() as cur:
        await cur.execute(
            "DELETE FROM checkpoints WHERE thread_id = %s AND checkpoint_id = ANY(%s)",
            (thread, [c for a in anchors for c in await _inside(saver, thread, a)]),
        )

    assert await _walk_via_tables(saver, thread, None, False, "") == whole
    assert len(whole[0]) == 3


async def test_an_answer_written_inside_a_settled_turn_is_still_a_boundary(
    saver, spans
):
    """A rerun from the middle of an old turn can ask and be answered on that
    turn's own checkpoint, after its slice was stored."""
    thread = str(uuid.uuid4())
    await _message_turns(_graph(saver, asks=False), thread, 2)
    anchors = await _settle(saver, thread, spans)
    inner = (await _inside(saver, thread, anchors[0]))[0]
    await saver.aput_writes(
        {"configurable": {"thread_id": thread, "checkpoint_ns": "", "checkpoint_id": inner}},
        [("__resume__", ["yes"])],
        str(uuid.uuid4()),
    )

    assert await _both_walks(saver, thread) == [
        anchors[0].input_checkpoint_id,
        inner,
        anchors[1].input_checkpoint_id,
    ]


@pytest.mark.parametrize(
    "wrong", ["earlier turn", "replaced branch", "later", "gone", "not a message", "reversed"]
)
async def test_a_wrong_slice_never_changes_the_walk(saver, spans, wrong):
    thread = str(uuid.uuid4())
    graph = _graph(saver, asks=False)
    await _message_turns(graph, thread, 3)
    old = await _settle(saver, thread, {})
    await graph.ainvoke(
        {"messages": [HumanMessage(content="q2 edited", id="h-2b")]},
        _cfg(thread, run_id="run-3", checkpoint_id=old[1].tail_checkpoint_id),
    )
    now = await _settle(saver, thread, {})
    tail = now[1].tail_checkpoint_id
    spans[tail] = {
        "earlier turn": now[0].input_checkpoint_id,
        "replaced branch": old[2].input_checkpoint_id,
        "later": now[2].input_checkpoint_id,
        "gone": str(uuid.uuid4()),
        "not a message": (await _inside(saver, thread, now[0]))[0],
        "reversed": tail,
    }[wrong]
    # The replaced turn's input, claimed by the turn that took its place.
    spans[now[2].tail_checkpoint_id] = old[2].input_checkpoint_id

    assert await _both_walks(saver, thread) == [a.input_checkpoint_id for a in now]


async def test_a_run_that_sent_its_message_twice_keeps_the_one_on_the_branch(
    saver, spans
):
    """A span is held to the rows it covers, not to the run that wrote them:
    a run started over leaves two messages under one id, on two branches."""
    thread = str(uuid.uuid4())
    graph = _graph(saver, asks=False)
    await _message_turns(graph, thread, 2)
    before = await _settle(saver, thread, {})
    await graph.ainvoke(
        {"messages": [HumanMessage(content="q1", id="h-1")]},
        _cfg(thread, run_id="run-1", checkpoint_id=before[0].tail_checkpoint_id),
    )
    now = await _settle(saver, thread, {})
    spans[now[1].tail_checkpoint_id] = before[1].input_checkpoint_id

    assert await _both_walks(saver, thread) == [a.input_checkpoint_id for a in now]


async def _never(thread_id: str) -> dict[str, str]:
    await asyncio.Event().wait()
    raise AssertionError("unreachable")


@pytest.mark.parametrize(
    "read",
    [AsyncMock(side_effect=psycopg.OperationalError("the connection is closed")), _never],
    ids=["refused", "stuck"],
)
async def test_unreadable_slices_leave_the_whole_walk(saver, monkeypatch, read):
    """The slices are in the app's database, which the checkpoints may not
    share."""
    thread = str(uuid.uuid4())
    await _message_turns(_graph(saver, asks=False), thread, 2)
    monkeypatch.setattr(slices_db, "get_turn_spans", read)
    monkeypatch.setattr(checkpoint_helpers, "_SPANS_WAIT_S", 0.05)

    assert len(await _both_walks(saver, thread)) == 2


@pytest.mark.parametrize("seed", range(4))
async def test_random_histories_walk_the_same_with_slices(saver, spans, seed):
    """Messages, questions, answers, edits, regenerates and updates beside a
    run, with every slice ever stored kept: the walk agrees with the
    in-process one, which reads no slice, from the tip and from older ones."""
    rnd = random.Random(seed)
    thread = str(uuid.uuid4())
    asking, plain = _graph(saver), _graph(saver, asks=False)
    ids: list[str] = []
    for n in range(10):
        graph = plain if rnd.random() < 0.6 else asking
        state = await asking.aget_state(_cfg(thread))
        cfg = _cfg(thread, run_id=f"run-{n}")
        message = {"messages": [HumanMessage(content=f"q{n}", id=f"h-{n}")]}
        roll = rnd.random()
        if state.interrupts and roll < 0.6:
            await graph.ainvoke(Command(resume="yes"), cfg)
        elif ids and roll > 0.65:
            cfg["configurable"]["checkpoint_id"] = rnd.choice(ids)
            await graph.ainvoke(None if roll > 0.82 else message, cfg)
        else:
            await graph.ainvoke(message, cfg)
        if rnd.random() < 0.2:
            await graph.aupdate_state(
                _cfg(thread),
                {"messages": [AIMessage(content="note", id=f"ai-note-{n}")]},
                as_node="ask",
            )
        await _settle(saver, thread, spans)
        async with saver._cursor() as cur:
            await cur.execute(
                "SELECT checkpoint_id FROM checkpoints WHERE thread_id = %s ORDER BY 1",
                (thread,),
            )
            ids = [r["checkpoint_id"] for r in await cur.fetchall()]
        for tip in (None, *rnd.sample(ids, min(3, len(ids)))):
            await _both_walks(saver, thread, tip=tip)


async def test_a_thread_that_never_asked_is_not_read_for_questions(saver, monkeypatch):
    """That read makes up for the one of the stored slices."""
    thread = str(uuid.uuid4())
    await _message_turns(_graph(saver, asks=False), thread, 2)
    monkeypatch.setattr(checkpoint_helpers, "_BOUNDARY_INTERRUPTS_SQL", "SELECT no_such_column")

    assert len(await _both_walks(saver, thread)) == 2


async def test_a_runs_last_checkpoint_is_found_under_a_later_turn(saver):
    thread = str(uuid.uuid4())
    await _message_turns(_graph(saver, asks=False), thread, 3)
    anchors = await _settle(saver, thread, {})

    assert [await run_tail_id(saver, thread, f"run-{n}") for n in range(3)] == [
        a.tail_checkpoint_id for a in anchors
    ]
    assert await run_tail_id(saver, thread, "run-of-another-thread") is None
