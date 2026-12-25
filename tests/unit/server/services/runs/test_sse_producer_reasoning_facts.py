"""How long the main agent thought, kept for replay.

The checkpoint keeps a turn's reasoning but not its duration, so the producer
records each closed reasoning block's ``elapsed_ms`` and the finalize stores
them on the run's row. A model call streams under a chunk id the checkpoint
never sees, so a close is attributed only when the node's update names the
message it committed, and a call that committed nothing takes its closes with
it. Each test drives the real ``stream_workflow`` loop over a scripted graph.
"""

import json
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from langchain_core.messages import AIMessage, AIMessageChunk, HumanMessage, ToolMessage
from langgraph.types import Overwrite

from src.server.services.runs import sse_producer
from src.server.services.runs.sse_producer import RunSSEProducer

_RUNNER = "src.server.services.thread_mutation.ThreadMutationRunner.get_instance"
_SUMMARIZE_NODE = "SummarizationMiddleware.before_model"


class _Clock:
    def __init__(self):
        self.now = 100.0

    def monotonic(self):
        return self.now

    def advance(self, seconds):
        return lambda: setattr(self, "now", self.now + seconds)


class _ScriptedGraph:
    """Yields each ``(namespace, stream_mode, payload)`` tuple of the script
    and runs each callable in place, so a test can move the clock or look at
    the producer between two events."""

    def __init__(self, script):
        self._script = script

    def astream(
        self,
        _input_state,
        config=None,
        stream_mode=None,
        subgraphs=None,
        durability=None,
    ):
        async def _gen():
            for step in self._script:
                if callable(step):
                    step()
                else:
                    yield step

        return _gen()


@pytest.fixture
def clock(monkeypatch):
    # Swap the module's ``time`` rather than ``time.monotonic`` itself, which
    # the event loop reads too.
    fake = _Clock()
    monkeypatch.setattr(
        sse_producer, "time", SimpleNamespace(monotonic=fake.monotonic, time=time.time)
    )
    return fake


def _producer():
    return RunSSEProducer(thread_id="t-facts", run_id="r-facts")


async def _run(handler, script):
    return [
        event
        async for event in handler.stream_workflow(
            _ScriptedGraph(script), input_state={}, config={}
        )
    ]


def _think(chunk_id, *, ns=(), node="model"):
    chunk = AIMessageChunk(
        content="",
        id=chunk_id,
        additional_kwargs={"reasoning_content": "Weighing the filing."},
    )
    return (ns, "messages", (chunk, {"langgraph_node": node}))


def _say(chunk_id, *, ns=(), node="model"):
    chunk = AIMessageChunk(content="The answer.", id=chunk_id)
    return (ns, "messages", (chunk, {"langgraph_node": node}))


def _update(node, messages, *, ns=()):
    return (ns, "updates", {node: {"messages": messages}})


def _committed(message_id):
    return AIMessage(content="The answer.", id=message_id)


def _reasoning_closes(events):
    """The ``complete`` reasoning signals the stream emitted, as payloads."""
    closes = []
    for event in events:
        data = json.loads(event.split("data: ", 1)[1])
        if (
            data.get("content_type") == "reasoning_signal"
            and data.get("content") == "complete"
        ):
            closes.append((event.split("\n")[1], data))
    return closes


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "messages",
    [
        [HumanMessage(content="What changed?", id="h-1"), _committed("msg_123")],
        Overwrite(
            [
                _committed("msg_old"),
                HumanMessage(content="And now?"),
                _committed("msg_123"),
            ]
        ),
        _committed("msg_123"),
    ],
    ids=["list", "overwrite", "single"],
)
async def test_a_close_lands_on_the_message_the_node_committed(clock, messages):
    handler = _producer()
    await _run(
        handler,
        [
            _think("lc_run--abc"),
            clock.advance(0.25),
            _say("lc_run--abc"),
            _update("model", messages),
        ],
    )
    assert handler.record().reasoning_ms == {"msg_123": [250]}


@pytest.mark.asyncio
async def test_two_thinking_blocks_in_one_call_land_in_order(clock):
    handler = _producer()
    await _run(
        handler,
        [
            _think("lc_run--abc"),
            clock.advance(0.25),
            _say("lc_run--abc"),
            _think("lc_run--abc"),
            clock.advance(0.5),
            _say("lc_run--abc"),
            _update("model", [_committed("msg_123")]),
        ],
    )
    assert handler.record().reasoning_ms == {"msg_123": [250, 500]}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("retry", "expected"),
    [
        (
            lambda clock: [
                _think("lc_run--second"),
                clock.advance(0.5),
                _say("lc_run--second"),
            ],
            {"msg_2": [500]},
        ),
        (lambda clock: [_say("lc_run--second")], {}),
    ],
    ids=["retry_thought", "retry_did_not_think"],
)
async def test_a_replaced_attempt_takes_its_closes_with_it(clock, retry, expected):
    """A retry inside the node streams under a new chunk id; only the newest
    call's thinking belongs to the message the node commits."""
    handler = _producer()
    await _run(
        handler,
        [
            _think("lc_run--first"),
            clock.advance(0.25),
            _say("lc_run--first"),
            *retry(clock),
            _update("model", [_committed("msg_2")]),
        ],
    )
    assert handler.record().reasoning_ms == expected


@pytest.mark.asyncio
async def test_another_nodes_update_leaves_the_closes_waiting(clock):
    handler = _producer()
    seen = []
    await _run(
        handler,
        [
            _think("lc_run--abc"),
            clock.advance(0.25),
            _say("lc_run--abc"),
            _update(
                "tools", [ToolMessage(content="42", tool_call_id="call-1", id="tool-1")]
            ),
            lambda: seen.append(handler.record().reasoning_ms),
            _update("model", [_committed("msg_123")]),
        ],
    )
    assert seen == [{}]
    assert handler.record().reasoning_ms == {"msg_123": [250]}


@pytest.mark.asyncio
async def test_a_subagents_thinking_records_nothing(clock):
    ns = ("task:k7",)
    handler = _producer()
    events = await _run(
        handler,
        [
            _think("lc_run--sub", ns=ns),
            clock.advance(0.25),
            _say("lc_run--sub", ns=ns),
            _update("model", [_committed("msg_sub")], ns=ns),
            _say("lc_run--main"),
            _update("model", [_committed("msg_main")]),
        ],
    )
    # The block still closed with its duration on the wire; it just is not
    # the main reply's thinking, not even the reply the main agent commits
    # after it.
    assert [
        (line, data["agent"], data["elapsed_ms"])
        for line, data in _reasoning_closes(events)
    ] == [("event: message_chunk", "task:k7", 250)]
    assert handler.record().reasoning_ms == {}


@pytest.mark.asyncio
async def test_a_compactions_thinking_records_nothing(clock):
    summarize = {"type": "context_window", "action": "summarize"}
    handler = _producer()
    with patch(_RUNNER, return_value=MagicMock()):
        events = await _run(
            handler,
            [
                ((), "custom", {**summarize, "signal": "start"}),
                _think("lc_run--sum", node=_SUMMARIZE_NODE),
                clock.advance(0.25),
                _say("lc_run--sum", node=_SUMMARIZE_NODE),
                ((), "custom", {**summarize, "signal": "complete"}),
                _update(_SUMMARIZE_NODE, [_committed("msg_sum")]),
            ],
        )
    assert [(line, data["elapsed_ms"]) for line, data in _reasoning_closes(events)] == [
        ("event: compaction_chunk", 250)
    ]
    assert handler.record().reasoning_ms == {}


@pytest.mark.asyncio
async def test_nothing_measured_is_an_empty_record(clock):
    assert _producer().record().reasoning_ms == {}

    handler = _producer()
    await _run(
        handler, [_say("lc_run--abc"), _update("model", [_committed("msg_123")])]
    )
    assert handler.record().reasoning_ms == {}


def _claude(chunk_id, thinking="", *, tool=None, **block):
    """A thinking delta as LangChain builds it, or a call's opening block."""
    if tool:
        chunk = AIMessageChunk(
            content=[{"type": "tool_use", "id": "c1", "name": tool, "input": {}, "index": 1}],
            tool_call_chunks=[{"name": tool, "args": "", "id": "c1", "index": 1, "type": "tool_call_chunk"}],
            id=chunk_id,
        )
    else:
        chunk = AIMessageChunk(
            content=[{"type": "thinking", "thinking": thinking, "index": 0, **block}], id=chunk_id
        )
    return ((), "messages", (chunk, {"langgraph_node": "model"}))


@pytest.mark.asyncio
async def test_a_thought_whose_summary_comes_last_is_timed_and_counted_from_its_start(clock):
    """Claude 5.6 streams no thinking text until the thinking is over, so the
    block's empty start opens the thought and the call after it closes it,
    not the finish, which waits for the call's arguments."""
    handler = _producer()
    events = await _run(
        handler,
        [
            _claude("lc_run--a"),
            clock.advance(6),
            _claude("lc_run--a", estimated_tokens=150),
            clock.advance(8),
            _claude("lc_run--a", estimated_tokens=200),
            _claude("lc_run--a", "Checked each case."),
            _claude("lc_run--a", signature="sig"),
            _claude("lc_run--a", tool="Write"),
            clock.advance(30),
            _update("model", [_committed("msg_1")]),
        ],
    )
    sent = [json.loads(e.split("data: ", 1)[1]) for e in events]
    signals = [
        (d["content"], d.get("tokens"))
        for d in sent
        if d.get("content_type") == "reasoning_signal"
    ]

    assert signals == [("start", None), ("progress", 150), ("progress", 350), ("complete", None)]
    assert handler.record().reasoning_ms == {"msg_1": [14000]}


@pytest.mark.asyncio
@pytest.mark.parametrize("thinks_again", [True, False])
async def test_a_dead_attempts_open_thought_counts_toward_no_other_reply(clock, thinks_again):
    """An attempt that dies while it thinks sends no finish, so its thought is
    still open when the next one streams."""

    def pending(chunk_id, tokens):
        block = {"type": "thinking", "thinking": "", "index": 0, "estimated_tokens": tokens}
        return ((), "messages", (AIMessageChunk(content=[block], id=chunk_id), {"langgraph_node": "model"}))

    handler = _producer()
    again = [pending("lc_run--second", 40), clock.advance(4)] if thinks_again else []
    events = await _run(
        handler,
        [
            pending("lc_run--first", 130),
            clock.advance(10),
            *again,
            _say("lc_run--second"),
            _update("model", [_committed("msg_2")]),
        ],
    )

    tokens = [json.loads(e.split("data: ", 1)[1]).get("tokens") for e in events]
    assert [t for t in tokens if t] == ([130, 40] if thinks_again else [130])
    assert handler.record().reasoning_ms == ({"msg_2": [4000]} if thinks_again else {})
