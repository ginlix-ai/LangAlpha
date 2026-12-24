"""The server's side of the window: replay reads the same turns from a trimmed
thread, the coverage the agent asks before a trim, the trimmed runs read back
for a transcript with no stored copy to carry them, and the commit pointer a
manual compaction moves.

The thread is ``window_harness``'s scenario, run with the trim and without
it on the real graph and checkpointer, read by the real history reader."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, replace
from unittest.mock import patch

import pytest
from langchain_core.messages import (
    AIMessage,
    AnyMessage,
    HumanMessage,
    RemoveMessage,
    ToolMessage,
)
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.graph.message import REMOVE_ALL_MESSAGES
from langgraph.types import Send
from langsmith import tracing_context

from harness.agent.state import DeltaAgentState
from harness.agent.transcript import (
    EarlierTurnsMissing,
    TranscriptTarget,
    Window,
    build_directory,
)
from harness.agent.transcript.render import split_runs
from src.server.services.history import slices
from src.server.database.conversation import turn_slices as slices_db
from src.server.services import transcripts
from src.server.services.history.replay import pages as replay
from src.server.services.history import window as window_module
from src.server.services.history.reader import CheckpointHistoryReader
from tests.unit.middleware.compaction import window_harness as h
from tests.unit.server.services.history.replay_builders import (
    thread_rows,
    SliceStore,
    _cache_probe,
    _query,
    _response,
)

pytestmark = pytest.mark.asyncio

TURNS = len(h.SCENARIO)


@dataclass
class Thread:
    run: h.ThreadRun
    saver: InMemorySaver

    @property
    def tip(self) -> str:
        return self.run.tails[-1]

    @property
    def base(self) -> int:
        return self.run.held[-1][1]

    def messages(self, runs: int) -> list[AnyMessage]:
        """The messages of the thread's first ``runs`` runs."""
        whole = h.whole_threads(self.run)[-1]
        return [m for run in split_runs(whole)[:runs] for m in run]

    def head(self, runs: int) -> Window:
        """The thread's first ``runs`` runs, as a trim of them would leave
        its head."""
        return Window().extend(self.messages(runs))

    async def trimmed(self) -> Window:
        """What the window left trimmed at the tip."""
        values = (await self.run.graph.aget_state(h.config())).values
        return Window.of(values)


@pytest.fixture(scope="module")
def threads() -> tuple[Thread, Thread]:
    async def run() -> tuple[Thread, Thread]:
        off, on = InMemorySaver(), InMemorySaver()
        return (
            Thread(await h.run_scenario(off, window=False), off),
            Thread(await h.run_scenario(on, window=True), on),
        )

    return asyncio.run(run())


def _serve(monkeypatch: pytest.MonkeyPatch, thread: Thread, store: SliceStore) -> None:
    """The real reader over ``thread``'s checkpoints, and ``store`` for the
    slice tables, the anchor-keyed reads the window makes included."""
    reader = CheckpointHistoryReader(thread.saver)
    monkeypatch.setattr(
        CheckpointHistoryReader, "get_instance", classmethod(lambda cls: reader)
    )
    for name in (
        "get_turn_lines",
        "get_turn_slices",
        "has_turn_slices",
        "get_slices_at",
        "upsert_turn_slices",
        "update_turns",
        "get_run_slices",
        "upsert_run_slices",
    ):
        monkeypatch.setattr(slices_db, name, getattr(store, name))

    async def pointer(thread_id):
        return thread.tip

    monkeypatch.setattr(window_module, "get_thread_checkpoint_id", pointer)


async def _page(monkeypatch, thread: Thread, store: SliceStore) -> str:
    _serve(monkeypatch, thread, store)
    page = await replay.build_replay_page(
        thread_rows([_query(i, content=f"Question {i + 1}") for i in range(TURNS)], {i: _response(i) for i in range(TURNS)}, thread_id=h.THREAD),
        thread.tip,
    )
    return h.Normalizer()(json.dumps([line.item() for line in page.lines], default=str))


def _text(messages) -> str:
    return h.Normalizer()(h.dump(list(messages)))


# ------------------------------------------------------------ replay


async def test_replay_reads_a_trimmed_thread_as_the_whole_one(
    monkeypatch, threads
) -> None:
    off, on = threads
    _cache_probe(monkeypatch)
    stores = SliceStore(), SliceStore()
    cold = (
        await _page(monkeypatch, off, stores[0]),
        await _page(monkeypatch, on, stores[1]),
    )
    assert cold[1] == cold[0]
    assert len(stores[1].turns) == TURNS
    warm = (
        await _page(monkeypatch, off, stores[0]),
        await _page(monkeypatch, on, stores[1]),
    )
    assert warm == cold


# ------------------------------------------------------------ coverage


async def test_the_agent_and_the_server_name_the_same_head(threads) -> None:
    _, on = threads
    trimmed = await on.trimmed()
    assert trimmed.runs == on.base > 0
    assert trimmed == on.head(on.base)


async def test_coverage_holds_once_the_slices_are_stored(monkeypatch, threads) -> None:
    _, on = threads
    _cache_probe(monkeypatch)
    store = SliceStore()
    _serve(monkeypatch, on, store)
    assert await window_module.runs_held(h.THREAD, Window(), on.messages(on.base)) is None
    await _page(monkeypatch, on, store)
    assert await window_module.runs_held(
        h.THREAD, Window(), on.messages(on.base)
    ) == on.head(on.base)
    whole = on.head(TURNS)
    assert await window_module.runs_held(h.THREAD, Window(), on.messages(TURNS)) == whole
    # A window already trimmed asks for one more run.
    second = on.messages(2)[len(on.messages(1)) :]
    assert await window_module.runs_held(h.THREAD, on.head(1), second) == on.head(2)
    beyond = [HumanMessage("One more question", id="h-beyond")]
    assert await window_module.runs_held(h.THREAD, whole, beyond) is None
    other = [HumanMessage("Question 1, edited", id="h-1")]
    assert await window_module.runs_held(h.THREAD, Window(), other) is None


async def test_a_slice_from_another_branch_does_not_count(monkeypatch, threads) -> None:
    _, on = threads
    _cache_probe(monkeypatch)
    store = SliceStore()
    await _page(monkeypatch, on, store)
    row = store.turns["resp-1"]
    row["tail_checkpoint_id"] = "another-branch"
    assert await window_module.runs_held(h.THREAD, Window(), on.messages(1)) == on.head(1)
    assert await window_module.runs_held(h.THREAD, Window(), on.messages(2)) is None


async def test_a_slice_replay_would_not_serve_does_not_count(
    monkeypatch, threads
) -> None:
    """A trim leaves the slices as the trimmed runs' only copy, so a slice
    counts only while replay would read it: under the running slice key, and
    decodable. The read back takes such a turn from its checkpoints."""
    _, on = threads
    _cache_probe(monkeypatch)
    store = SliceStore()
    await _page(monkeypatch, on, store)
    head, trimmed = on.head(on.base), on.messages(on.base)
    extracted = await window_module.earlier_runs(h.THREAD, on.tip, head)
    row = store.turns["resp-0"]
    assert await window_module.runs_held(h.THREAD, Window(), trimmed) == head

    key, row["slice_key"] = row["slice_key"], "an-older-key"
    assert await window_module.runs_held(h.THREAD, Window(), trimmed) is None
    row["slice_key"], row["slice"] = key, b"undecodable"
    assert await window_module.runs_held(h.THREAD, Window(), trimmed) is None
    read_back = await window_module.earlier_runs(h.THREAD, on.tip, head)
    assert read_back is not None and _text(read_back) == _text(extracted)


# ------------------------------------------------------------ the trimmed runs


async def test_the_trimmed_runs_read_back_as_they_were(monkeypatch, threads) -> None:
    """From stored slices where they are, from the checkpoints where not."""
    off, on = threads
    _cache_probe(monkeypatch)
    store = SliceStore()
    _serve(monkeypatch, on, store)
    extracted = await window_module.earlier_runs(h.THREAD, on.tip, await on.trimmed())
    await _page(monkeypatch, on, store)
    stored = await window_module.earlier_runs(h.THREAD, on.tip, await on.trimmed())
    assert extracted is not None and stored is not None
    assert _text(stored) == _text(extracted)

    whole_off = (await off.run.graph.aget_state(h.config())).values["messages"]
    trimmed_off = [m for run in split_runs(whole_off)[: on.base] for m in run]
    assert _text(stored) == _text(trimmed_off)
    window = (await on.run.graph.aget_state(h.config())).values["messages"]
    assert (
        build_directory([*stored, *window], window=Window()).manifest
        == build_directory(h.whole_threads(on.run)[-1], window=Window()).manifest
    )


def _job(on: Thread, window, previous: str | None = None) -> transcripts._Job:
    return transcripts._Job(
        TranscriptTarget(h.THREAD),
        list(window),
        {},
        "fp",
        on.tip,
        previous,
        on.head(on.base),
    )


async def test_a_render_with_no_copy_reads_the_trimmed_runs(
    monkeypatch, threads
) -> None:
    _, on = threads
    _cache_probe(monkeypatch)
    store = SliceStore()
    await _page(monkeypatch, on, store)
    window = (await on.run.graph.aget_state(h.config())).values["messages"]
    rendered = await transcripts._render_job(_job(on, window), inline=True)
    whole = build_directory(h.whole_threads(on.run)[-1], header={}, window=Window())
    assert rendered.copy.manifest == whole.manifest


async def test_a_copy_from_another_branch_is_rendered_over(monkeypatch, threads) -> None:
    """A truncation keeps a live copy labelled with the fork point, which can
    hold the other branch's turns under the same numbers: its entries for
    the trimmed runs are not carried, and the runs are read back instead."""
    _, on = threads
    _cache_probe(monkeypatch)
    store = SliceStore()
    await _page(monkeypatch, on, store)
    whole = h.whole_threads(on.run)[-1]
    other = [
        m.model_copy(update={"content": "Question 1, asked on another branch"})
        if m.id == "h-1"
        else m
        for m in whole
    ]
    copy = build_directory(other, header={}, window=Window())
    window = (await on.run.graph.aget_state(h.config())).values["messages"]
    rendered = await transcripts._render_job(_job(on, window, copy.manifest), inline=True)
    assert rendered.copy.manifest == build_directory(whole, header={}, window=Window()).manifest


async def test_a_render_that_cannot_read_them_fails(monkeypatch, threads) -> None:
    _, on = threads
    _serve(monkeypatch, on, SliceStore())

    async def unreadable(thread_id, tip, head, *, after=Window()):
        return None

    monkeypatch.setattr(window_module, "earlier_runs", unreadable)
    window = (await on.run.graph.aget_state(h.config())).values["messages"]
    with pytest.raises(EarlierTurnsMissing):
        await transcripts._render_job(_job(on, window), inline=True)


async def test_the_read_back_must_be_the_trimmed_messages(monkeypatch, threads) -> None:
    _, on = threads
    _serve(monkeypatch, on, SliceStore())
    reader = CheckpointHistoryReader.get_instance()
    real_slices = reader.aget_turn_slices

    async def merged(thread_id, anchors):
        turns = await real_slices(thread_id, anchors)
        for turn in turns[1:]:
            turn.messages[:] = [m for m in turn.messages if m.type != "human"]
        return turns

    monkeypatch.setattr(reader, "aget_turn_slices", merged)
    assert await window_module.earlier_runs(h.THREAD, on.tip, on.head(on.base)) is None


# ------------------------------------------------------------ thread shapes

SHAPED = "5e1f0000-0000-4000-8000-0000000005a9"


async def _shaped(monkeypatch, requests: list[tuple[list, list | None]]):
    """A thread of one turn per request, ``(input, reply)``, a reply of None
    being a turn killed before it ran, with every turn's slice stored as
    replay stores it. Returns the messages at the tip."""
    saver = InMemorySaver()
    replies = [reply for _, reply in requests]

    def answer(state):
        reply = replies.pop(0)
        return {"messages": reply} if reply else {}

    graph = (
        StateGraph(DeltaAgentState)
        .add_node("answer", answer)
        .add_edge(START, "answer")
        .compile(checkpointer=saver)
    )
    with tracing_context(enabled=False):
        for i, (given, _) in enumerate(requests):
            config = {
                "configurable": {"thread_id": SHAPED},
                "metadata": {"turn_index": i, "run_id": f"run-{i}"},
            }
            await graph.ainvoke({"messages": given}, config)
    state = await graph.aget_state({"configurable": {"thread_id": SHAPED}})
    tip = state.config["configurable"]["checkpoint_id"]
    assert await _store_slices(monkeypatch, saver, SHAPED, tip) == len(requests)
    return tip, list(state.values["messages"])


async def _store_slices(monkeypatch, saver, thread_id: str, tip: str) -> int:
    """Every turn's slice stored as replay stores it, read as ``saver``
    loads it now, and the window's reads pointed at them. Returns how many."""
    reader = CheckpointHistoryReader(saver)
    monkeypatch.setattr(CheckpointHistoryReader, "get_instance", classmethod(lambda cls: reader))
    anchors, _ = await reader.aget_turn_anchors(thread_id, tip)
    rows = [
        slices_db.StoredSlice(
            a.input_checkpoint_id,
            a.tail_checkpoint_id,
            slices.SLICE_KEY,
            *slices.encode(reader.serde, turn),
        )
        for a, turn in zip(anchors, await reader.aget_turn_slices(thread_id, anchors))
    ]

    async def held(thread_id, key):
        return bool(rows)

    async def at(thread_id, key, inputs):
        return [row for row in rows if row.input_checkpoint_id in inputs]

    async def pointer(thread_id):
        return tip

    monkeypatch.setattr(slices_db, "has_turn_slices", held)
    monkeypatch.setattr(slices_db, "get_slices_at", at)
    monkeypatch.setattr(window_module, "get_thread_checkpoint_id", pointer)
    return len(rows)


async def test_turns_that_open_no_run_or_several(monkeypatch) -> None:
    """Counted by turns, each of these misplaces the runs: a request that
    opens with an assistant message (its message belongs to the run
    before), one killed before it ran, and two questions in one request."""
    tip, messages = await _shaped(
        monkeypatch,
        [
            ([AIMessage("Welcome.", id="a-0"), HumanMessage("Q1", id="h-1")], [AIMessage("A1", id="a-1")]),
            ([], None),
            ([HumanMessage("Q2", id="h-2"), HumanMessage("Q3", id="h-3")], [AIMessage("A3", id="a-3")]),
            ([AIMessage("Also:", id="a-3b"), HumanMessage("Q4", id="h-4")], [AIMessage("A4", id="a-4")]),
            ([HumanMessage("Q5", id="h-5")], [AIMessage("A5", id="a-5")]),
        ],
    )
    runs = split_runs(messages)
    assert [[m.id for m in run] for run in runs[:4]] == [
        ["a-0", "h-1", "a-1"],
        ["h-2"],
        ["h-3", "a-3", "a-3b"],
        ["h-4", "a-4"],
    ]
    for n in range(1, 5):
        trimmed = [m for run in runs[:n] for m in run]
        head = Window().extend(trimmed)
        assert head.runs == n
        assert await window_module.runs_held(SHAPED, Window(), trimmed) == head, n
        read_back = await window_module.earlier_runs(SHAPED, tip, head)
        assert [m.id for m in read_back or ()] == [m.id for m in trimmed], n


async def test_a_thread_the_old_summarizer_compacted_is_not_trimmed(monkeypatch) -> None:
    """Its summary replaced the messages before it in the checkpoint, while
    the slices still hold them: no trim may leave the summary's turn to
    them."""
    summary = HumanMessage("Summary of the conversation to date: Q1 and Q2.", id="s-1")
    tip, messages = await _shaped(
        monkeypatch,
        [
            ([HumanMessage("Q1", id="h-1")], [AIMessage("A1", id="a-1")]),
            ([HumanMessage("Q2", id="h-2")], [AIMessage("A2", id="a-2")]),
            (
                [HumanMessage("Q3", id="h-3")],
                [
                    RemoveMessage(id=REMOVE_ALL_MESSAGES),
                    summary,
                    AIMessage("A2", id="a-2"),
                    HumanMessage("Q3", id="h-3"),
                    AIMessage("A3", id="a-3"),
                ],
            ),
            ([HumanMessage("Q4", id="h-4")], [AIMessage("A4", id="a-4")]),
        ],
    )
    assert [m.id for m in messages] == ["s-1", "a-2", "h-3", "a-3", "h-4", "a-4"]
    head = Window().extend(messages[:4])
    assert await window_module.runs_held(SHAPED, Window(), messages[:4]) is None
    assert await window_module.earlier_runs(SHAPED, tip, head) is None


FANNED = "fa0e0000-0000-4000-8000-0000000000fa"


def _fanned_graph(saver):
    """Each turn makes six tool calls at once, each answered by its own task:
    the six orders of task ids one in 720 sorts as the calls."""

    def model(state):
        last, turn = state["messages"][-1], len(split_runs(state["messages"]))
        if last.type != "human":
            return {"messages": [AIMessage(f"Answer {turn}", id=f"ai-{turn}-end")]}
        calls = [
            {"name": "Read", "args": {"k": k}, "id": f"c-{turn}-{k}", "type": "tool_call"}
            for k in range(6)
        ]
        return {"messages": [AIMessage("", id=f"ai-{turn}", tool_calls=calls)]}

    def route(state):
        calls = getattr(state["messages"][-1], "tool_calls", None)
        return [Send("tool", call) for call in calls] if calls else END

    def tool(call):
        return {"messages": [ToolMessage(f"read {call['id']}", tool_call_id=call["id"])]}

    return (
        StateGraph(DeltaAgentState)
        .add_node("model", model)
        .add_node("tool", tool)
        .add_edge(START, "model")
        .add_conditional_edges("model", route, ["tool", END])
        .add_edge("tool", "model")
        .compile(checkpointer=saver)
    )


async def _fanned_under_the_old_saver(monkeypatch):
    """Four fanned turns run under a saver that replays a step's writes by
    task id, every slice stored then: the graph, the tip, the messages in the
    order the old saver loaded them, and in the order they load now."""
    import langgraph.checkpoint.memory as memory_saver

    def by_task_id(task_path, task_id="", idx=0):
        return (task_id, idx)

    saver = InMemorySaver()
    graph = _fanned_graph(saver)
    config = {"configurable": {"thread_id": FANNED}}
    with patch.object(memory_saver, "writes_sort_key", by_task_id), tracing_context(enabled=False):
        for i in range(4):
            meta = {"turn_index": i, "run_id": f"run-{i}"}
            await graph.ainvoke(
                {"messages": [HumanMessage(f"Q{i + 1}", id=f"h-{i + 1}")]},
                {**config, "metadata": meta},
            )
        state = await graph.aget_state(config)
        tip, stored = state.config["configurable"]["checkpoint_id"], state.values["messages"]
        assert await _store_slices(monkeypatch, saver, FANNED, tip) == 4
    loaded = (await graph.aget_state(config)).values["messages"]
    return saver, tip, stored, loaded


async def test_a_thread_trimmed_before_the_saver_reordered_its_answers(monkeypatch) -> None:
    """checkpoint-postgres 3.1 (and the in-memory saver of its day) replayed
    a step's writes by task id, 3.2 as they were applied. A thread trimmed
    under the old saver keeps a window and slices in task id order and now
    loads its newer turns in call order: its next trim holds whether the
    slices are the ones cut then or cut again now, and the read back serves
    it."""
    saver, tip, stored, loaded = await _fanned_under_the_old_saver(monkeypatch)
    runs = split_runs(loaded)
    first, cut = len(runs[0]), sum(len(run) for run in runs[:3])
    old = Window(version=1).extend(stored[:first])
    assert [m.id for m in loaded[:cut]] != [m.id for m in stored[:cut]]
    # What the check asked before the digest took answers in call order.
    assert old.extend(loaded[first:cut]).digest != Window(version=1).extend(stored[:cut]).digest

    head = await window_module.runs_held(FANNED, old, loaded[first:cut])
    assert head == Window().extend(loaded[:cut])
    read_back = await window_module.earlier_runs(FANNED, tip, head)
    assert [m.id for m in read_back or ()] == [m.id for m in stored[:cut]]

    assert await _store_slices(monkeypatch, saver, FANNED, tip) == 4
    assert await window_module.runs_held(FANNED, old, loaded[first:cut]) == head
    read_back = await window_module.earlier_runs(FANNED, tip, head)
    assert [m.id for m in read_back or ()] == [m.id for m in loaded[:cut]]


async def test_a_window_hashed_in_load_order_reads_back_before_its_next_trim(
    monkeypatch,
) -> None:
    """A thread whose last trim hashed its answers in the order the old saver
    loaded them, and whose slices were cut again since in call order, reads
    its trimmed runs back for a transcript before any later trim rehashes
    the window: as many messages, in as many runs, opened by the same
    requests. A count or a request that differs is still refused."""
    saver, tip, stored, loaded = await _fanned_under_the_old_saver(monkeypatch)
    cut = sum(len(run) for run in split_runs(loaded)[:3])
    stale = Window(version=1).extend(stored[:cut])
    assert await _store_slices(monkeypatch, saver, FANNED, tip) == 4
    assert stale.digest != Window(version=1).extend(loaded[:cut]).digest

    read_back = await window_module.earlier_runs(FANNED, tip, stale)
    assert [m.id for m in read_back or ()] == [m.id for m in loaded[:cut]]

    two_runs = replace(stale, runs=2)
    assert await window_module.earlier_runs(FANNED, tip, two_runs) is None
    renamed = replace(stale, earlier={**stale.earlier, 2: "Another question"})
    assert await window_module.earlier_runs(FANNED, tip, renamed) is None


# ------------------------------------------------------------ manual writes


async def test_a_manual_write_moves_the_commit_pointer(monkeypatch) -> None:
    from src.server.database.conversation import threads_write
    from src.server.handlers.thread_maintenance import _update_graph_state

    graph = (
        StateGraph(MessagesState)
        .add_node("echo", lambda state: {"messages": [AIMessage("ok")]})
        .add_edge(START, "echo")
        .compile(checkpointer=InMemorySaver())
    )
    config = {"configurable": {"thread_id": "t"}}
    with tracing_context(enabled=False):
        await graph.ainvoke({"messages": [HumanMessage("q")]}, config)
    state = await graph.aget_state(config)
    moved = []

    async def advance(thread_id, *, from_checkpoint_id, to_checkpoint_id):
        moved.append((thread_id, from_checkpoint_id, to_checkpoint_id))
        return False

    monkeypatch.setattr(threads_write, "advance_thread_checkpoint_id", advance)
    await _update_graph_state(graph, state, {"messages": [AIMessage("x")]}, "t", "compact")
    written = await graph.aget_state(config)
    built_on = state.config["configurable"]["checkpoint_id"]
    assert written.parent_config["configurable"]["checkpoint_id"] == built_on
    assert moved == [("t", built_on, written.config["configurable"]["checkpoint_id"])]
