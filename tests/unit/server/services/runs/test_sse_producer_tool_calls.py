"""Streamed tool calls go out as the graph runs them.

Every route names a call (and gives its id) once, then streams its arguments
in pieces that carry neither. The client keeps a call as it is sent, so a call
sent before its arguments are whole keeps what it had until a reload. The
producer names every piece it forwards, and sends each call once, from the
message the model node commits: the calls the graph runs, however the stream
ended.

The main cases run a real agent graph whose model streams a provider's chunks
as LangChain's adapters build them, through the producer's own stream loop.
"""

from __future__ import annotations

import json

import pytest
from langchain.agents import create_agent
from langchain.agents.middleware import AgentMiddleware
from langchain.agents.middleware.types import ExtendedModelResponse
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, AIMessageChunk, HumanMessage
from langchain_core.outputs import ChatGenerationChunk
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from src.server.services.runs.sse_producer import RunSSEProducer


@tool
def WebSearch(q: str) -> str:
    """Search the web."""
    return f"results for {q}"


@tool
def send_message(target: str, text: str) -> str:
    """Send a message."""
    return "sent"


@tool
def list_message_targets() -> str:
    """List where a message can go."""
    return "thread:gc"


class _Scripted(BaseChatModel):
    """Streams one scripted list of chunks per model call."""

    scripts: list
    calls: int = 0

    @property
    def _llm_type(self) -> str:
        return "scripted"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, *args, **kwargs):
        raise NotImplementedError

    async def _astream(self, messages, stop=None, run_manager=None, **kwargs):
        script = self.scripts[min(self.calls, len(self.scripts) - 1)]
        self.calls += 1
        for chunk in script:
            yield ChatGenerationChunk(message=chunk)


_ANSWER = [AIMessageChunk(content="Done."), AIMessageChunk(content="", response_metadata={"finish_reason": "stop"})]


class _AlsoWrites(AgentMiddleware):
    """Writes a message beside the model's answer, as a middleware's command
    does: the model node then writes the messages channel twice."""

    async def awrap_model_call(self, request, handler):
        response = await handler(request)
        return ExtendedModelResponse(
            model_response=response, command=Command(update={"messages": [HumanMessage("noted")]})
        )


async def _turn(*chunks, middleware=()):
    """Run one turn whose first model call streams ``chunks``. The frames the
    producer sent, and the calls the graph ran."""
    graph = create_agent(
        _Scripted(scripts=[list(chunks), _ANSWER]),
        [WebSearch, send_message, list_message_targets],
        middleware=list(middleware),
        checkpointer=InMemorySaver(),
    )
    config = {"configurable": {"thread_id": "t"}}
    producer = RunSSEProducer(thread_id="t", run_id="r")
    frames = []
    async for frame in producer.stream_workflow(
        graph, input_state={"messages": [{"role": "user", "content": "go"}]}, config=config
    ):
        lines = frame.split("\n")
        frames.append((lines[1].removeprefix("event: "), json.loads(lines[2].removeprefix("data: "))))
    state = await graph.aget_state(config)
    ran = [
        (call["name"], call["id"], call["args"])
        for message in state.values["messages"]
        if isinstance(message, AIMessage)
        for call in message.tool_calls
    ]
    assert not producer.streamed_calls._writing and not producer.streamed_calls._due
    return frames, ran


# OpenAI Responses puts the response's id on its first chunk only
# (response.created); LangChain gives the rest its run id, and the committed
# message takes the response's.
def _response_created():
    return AIMessageChunk(content=[], id="resp_1", response_metadata={"id": "resp_1"})


def _cards(frames):
    return [(c["name"], c["id"], c["args"]) for event, data in frames if event == "tool_calls" for c in data["tool_calls"]]


def _finishes(frames):
    return [data["finish_reason"] for event, data in frames if event == "message_chunk" and "finish_reason" in data]


def _piece(name, args, call_id, index):
    return {"name": name, "args": args, "id": call_id, "index": index, "type": "tool_call_chunk"}


def _delta(index, args, name=None, call_id=None, **metadata):
    return AIMessageChunk(content="", tool_call_chunks=[_piece(name, args, call_id, index)], response_metadata=metadata)


def _finish(**metadata):
    return AIMessageChunk(content="", response_metadata=metadata or {"finish_reason": "tool_calls"})


def _tool_use(index, name, call_id, tool_input=None):
    return AIMessageChunk(
        content=[{"type": "tool_use", "id": call_id, "name": name, "input": tool_input or {}, "index": index}],
        tool_call_chunks=[_piece(name, json.dumps(tool_input) if tool_input else "", call_id, index)],
    )


def _json_delta(index, partial_json):
    return AIMessageChunk(
        content=[{"type": "input_json_delta", "partial_json": partial_json, "index": index}],
        tool_call_chunks=[_piece(None, partial_json, None, index)],
    )


def _function_call(index, arguments, name=None, call_id=None):
    item = {"type": "function_call", "arguments": arguments, "index": index}
    if name:
        item.update(name=name, call_id=call_id)
    return AIMessageChunk(content=[item], tool_call_chunks=[_piece(name, arguments, call_id, index)])


STREAMS = {
    "chat, parallel calls, one with no parameters": [
        _delta(0, "", name="list_message_targets", call_id="c0"),
        _delta(1, "", name="send_message", call_id="c1"),
        _delta(1, '{"target": "thread:gc", '),
        _delta(1, '"text": "Hi all"}'),
        _finish(),
    ],
    "chat, the finish on the last delta": [
        _delta(0, '{"q": "x"}', name="WebSearch", call_id="c1", finish_reason="tool_calls"),
    ],
    "chat, no finish reason at all": [
        _delta(0, "", name="WebSearch", call_id="c1"),
        _delta(0, '{"q": "x"}'),
    ],
    "chat, a role-only chunk, then name and arguments in one delta": [
        AIMessageChunk(content=""),
        AIMessageChunk(content="", tool_call_chunks=[_piece("WebSearch", "", "c1", 0), _piece(None, '{"q": "x"}', None, 0)]),
        _finish(),
    ],
    "chat, cut off by the token limit": [
        _delta(0, '{"q": "half', name="WebSearch", call_id="c1"),
        _finish(finish_reason="length"),
    ],
    "chat, a name in two pieces": [
        _delta(0, "", name="Web", call_id="c1"),
        _delta(0, '{"q": "x"}', name="Search"),
        _finish(),
    ],
    "chat, arguments that are not an object": [
        _delta(0, "[]", name="WebSearch", call_id="c1"),
        _finish(),
    ],
    "gemini, no index, ends with STOP": [
        _delta(None, '{"q": "x"}', name="WebSearch", call_id="c1"),
        _finish(finish_reason="STOP"),
    ],
    "claude, a tool with no parameters": [
        _tool_use(0, "list_message_targets", "toolu_1"),
        _json_delta(0, ""),
        _finish(stop_reason="tool_use"),
    ],
    "claude, the input on the block's start": [
        _tool_use(0, "send_message", "toolu_1", tool_input={"target": "thread:gc", "text": "Hi"}),
        _finish(stop_reason="tool_use"),
    ],
    "claude, cut off by the token limit": [
        _tool_use(0, "WebSearch", "toolu_1"),
        _json_delta(0, '{"q": "half'),
        _finish(stop_reason="max_tokens"),
    ],
    "responses, a tool with no parameters": [
        _response_created(),
        _function_call(0, "", name="list_message_targets", call_id="call_1"),
        _finish(status="completed"),
    ],
    "responses, incomplete": [
        _response_created(),
        _function_call(0, '{"q": "half', name="WebSearch", call_id="call_1"),
        _finish(status="incomplete"),
    ],
}


@pytest.mark.parametrize("chunks", STREAMS.values(), ids=STREAMS.keys())
@pytest.mark.asyncio
async def test_the_calls_sent_are_the_calls_the_graph_runs(chunks):
    frames, ran = await _turn(*chunks)

    assert _cards(frames) == ran
    # Each card goes out once, before its message's finish, which the client
    # takes to mean its calls have landed, and before its result.
    events = [event for event, _ in frames]
    if ran:
        last_card = max(i for i, event in enumerate(events) if event == "tool_calls")
        finish = next(
            (i for i, (event, data) in enumerate(frames) if event == "message_chunk" and "finish_reason" in data),
            len(events),
        )
        assert last_card < finish
        assert last_card < events.index("tool_call_result")


@pytest.mark.parametrize(
    "chunks",
    [
        [_delta(None, "[]", name="WebSearch", call_id="c1"), _finish(finish_reason="STOP")],
        [_response_created(), _function_call(0, "[]", name="WebSearch", call_id="call_1"), _finish(status="completed")],
    ],
    ids=["gemini", "responses"],
)
@pytest.mark.asyncio
async def test_a_message_whose_calls_are_all_rejected_finishes_as_its_provider_said(chunks):
    # The graph runs none of them, and the turn ends on that message.
    frames, ran = await _turn(*chunks)

    assert not ran and not _cards(frames)
    assert _finishes(frames) == ["stop"]


@pytest.mark.asyncio
async def test_a_model_node_that_writes_twice_still_sends_its_calls():
    # LangGraph lists a node's writes when it writes a channel twice.
    frames, ran = await _turn(*STREAMS["chat, parallel calls, one with no parameters"], middleware=[_AlsoWrites()])

    assert ran and _cards(frames) == ran


@pytest.mark.parametrize(
    "chunks",
    [STREAMS[name] for name in ("chat, cut off by the token limit", "gemini, no index, ends with STOP", "claude, cut off by the token limit", "responses, incomplete")],
)
@pytest.mark.asyncio
async def test_a_message_that_ends_in_calls_finishes_as_tool_calls(chunks):
    # The client keeps a message that finished in calls streaming while they
    # run; the next model call's answer finishes on its own.
    frames, _ = await _turn(*chunks)

    assert _finishes(frames) == ["tool_calls", "stop"]


@pytest.mark.asyncio
async def test_every_piece_goes_out_named():
    # A call's pieces in a row leave joined, as one frame.
    frames, _ = await _turn(*STREAMS["chat, parallel calls, one with no parameters"])

    assert [
        (c["name"], c["id"], c["args"]) for event, data in frames if event == "tool_call_chunks" for c in data["tool_call_chunks"]
    ] == [
        ("list_message_targets", "c0", ""),
        ("send_message", "c1", '{"target": "thread:gc", "text": "Hi all"}'),
    ]


@pytest.mark.asyncio
async def test_a_name_cut_in_two_runs_on_as_the_graph_joins_it():
    producer = RunSSEProducer(thread_id="t", run_id="r")
    frames = await _emit(
        producer,
        _chunk("m1", 0, "", name="send_", call_id="c1"),
        _chunk("m1", 0, '{"text": "hi"}', name="message"),
        _chunk("m1", 0, ""),
    )

    assert [c["name"] for f in frames if f.event == "tool_call_chunks" for c in f.data["tool_call_chunks"]] == [
        "send_", "send_message", "send_message",
    ]


def _chunk(msg_id, index, args, name=None, call_id=None, **metadata):
    chunk = _delta(index, args, name=name, call_id=call_id, **metadata)
    chunk.id = msg_id
    return chunk


async def _emit(producer, *chunks):
    frames = []
    for chunk in chunks:
        async for frame in producer._process_message_chunk(chunk, "agent", {"langgraph_node": "model"}):
            frames.append(frame)
    return frames


def _commit(producer, msg_id, *calls):
    message = AIMessage(content="", id=msg_id, tool_calls=[
        {"name": name, "args": args, "id": call_id, "type": "tool_call"} for name, call_id, args in calls
    ])
    return producer._committed_calls({"model": {"messages": [message]}})


@pytest.mark.asyncio
async def test_a_retry_commits_its_own_call_and_the_dead_one_none():
    # The first attempt dies mid-arguments and never commits; the retry may
    # reuse its index, and even its id.
    producer = RunSSEProducer(thread_id="t", run_id="r")
    pieces = await _emit(
        producer,
        _chunk("dead", 0, '{"text": "old', name="send_message", call_id="call_0"),
        _chunk("retry", 0, "", name="send_message", call_id="call_0"),
        _chunk("retry", 0, '{"text": "new"}'),
        AIMessageChunk(content="", id="retry", response_metadata={"finish_reason": "tool_calls"}),
    )
    committed = _commit(producer, "retry", ("send_message", "call_0", {"text": "new"}))

    assert [c["name"] for f in pieces if f.event == "tool_call_chunks" for c in f.data["tool_call_chunks"]] == ["send_message"] * 3
    assert not [f for f in pieces if "finish_reason" in f.data]
    assert [(f.event, f.data.get("tool_calls"), f.data.get("finish_reason")) for f in committed] == [
        ("tool_calls", [{"name": "send_message", "args": {"text": "new"}, "id": "call_0", "type": "tool_call"}], "tool_calls"),
        ("message_chunk", None, "tool_calls"),
    ]
    assert not producer.streamed_calls._due


@pytest.mark.asyncio
async def test_a_failed_model_call_finishes_as_an_error_and_commits_nothing():
    producer = RunSSEProducer(thread_id="t", run_id="r")
    frames = await _emit(
        producer,
        _chunk("m1", 0, '{"q": "x"}', name="WebSearch", call_id="c1"),
        AIMessageChunk(content="", id="m1", response_metadata={"status": "failed"}),
    )

    assert [f.data["finish_reason"] for f in frames if "finish_reason" in f.data] == ["error"]
    assert not producer.streamed_calls._due


@pytest.mark.asyncio
async def test_a_complete_message_sends_its_calls_once():
    # A model that does not stream: its message arrives whole, and its commit
    # restates it.
    producer = RunSSEProducer(thread_id="t", run_id="r")
    message = AIMessage(
        content=[{"type": "tool_use", "id": "toolu_1", "name": "WebSearch", "input": {"q": "x"}}],
        id="m1",
        tool_calls=[{"name": "WebSearch", "args": {"q": "x"}, "id": "toolu_1", "type": "tool_call"}],
        response_metadata={"stop_reason": "tool_use"},
    )
    frames = await _emit(producer, message, message)
    frames += producer._committed_calls({"model": {"messages": [message]}})

    assert [(c["name"], c["args"]) for f in frames if f.event == "tool_calls" for c in f.data["tool_calls"]] == [
        ("WebSearch", {"q": "x"})
    ]


@pytest.mark.asyncio
async def test_a_commit_goes_to_the_lane_that_streamed_it():
    # Providers number call ids per message, so two lanes can stream call_0.
    producer = RunSSEProducer(thread_id="t", run_id="r")
    for lane, msg_id, name in (("model:task-a", "a1", "WebSearch"), ("model:task-b", "b1", "send_message")):
        async for _ in producer._process_message_chunk(
            _chunk(msg_id, 0, "{}", name=name, call_id="call_0"), lane, {"langgraph_node": "model"}
        ):
            pass
    cards = _commit(producer, "b1", ("send_message", "call_0", {}))

    assert [f.data["agent"] for f in cards] == ["model:task-b"]
    assert list(producer.streamed_calls._due) == ["model:task-a"]



@pytest.mark.asyncio
async def test_the_calls_of_a_reply_cut_off_say_so():
    frames, _ = await _turn(
        _delta(0, '{"q": "whole"}', name="WebSearch", call_id="c1"),
        _delta(1, '{"q": "half', name="WebSearch", call_id="c2"),
        _finish(finish_reason="length"),
    )

    assert [data.get("early_end") for event, data in frames if event == "tool_calls"] == ["length", "length"]


@pytest.mark.parametrize(
    ("metadata", "finish"),
    [
        ({"stop_reason": "max_tokens", "normalized_finish_reason": "length"}, "length"),
        ({"finish_reason": "MAX_TOKENS", "normalized_finish_reason": "length"}, "length"),
        ({"status": "incomplete", "normalized_finish_reason": "length"}, "length"),
        ({"stop_reason": "refusal", "normalized_finish_reason": "refusal"}, "refusal"),
        ({"finish_reason": "content_filter"}, "refusal"),
    ],
)
@pytest.mark.asyncio
async def test_an_answer_that_stopped_short_finishes_in_one_vocabulary(metadata, finish):
    frames, _ = await _turn(AIMessageChunk(content="Half an ans"), _finish(**metadata))

    assert _finishes(frames) == [finish]


@pytest.mark.asyncio
async def test_a_reply_that_never_streamed_names_its_end_the_same_way():
    producer = RunSSEProducer(thread_id="t", run_id="r")
    message = AIMessage(
        "", id="m1", tool_calls=[{"name": "WebSearch", "args": {"q": "half"}, "id": "c1", "type": "tool_call"}],
        response_metadata={"finish_reason": "length"},
    )
    [frame] = [f async for f in producer._process_message_chunk(message, "main", {"langgraph_node": "model"})]

    assert (frame.event, frame.data["finish_reason"], frame.data["early_end"]) == ("tool_calls", "tool_calls", "length")


@pytest.mark.asyncio
async def test_a_tools_own_model_never_ends_the_reply():
    producer = RunSSEProducer(thread_id="t", run_id="r")
    chunk = AIMessageChunk("", id="inner", response_metadata={"finish_reason": "length"})

    assert [f async for f in producer._process_message_chunk(chunk, "main", {"langgraph_node": "tools"})] == []


@pytest.mark.asyncio
async def test_a_prompt_the_provider_blocked_ends_as_declined():
    """Gemini sends no candidate for one, so nothing carries a finish reason."""
    blocked = {"model_provider": "google_genai", "prompt_feedback": {"block_reason": "SAFETY"}}
    frames, _ = await _turn(AIMessageChunk("", id="m1", response_metadata=blocked))

    assert _finishes(frames) == ["refusal"]


@pytest.mark.asyncio
async def test_a_finish_on_a_thoughts_last_piece_follows_the_thought():
    producer = RunSSEProducer(thread_id="t", run_id="r")
    chunk = AIMessageChunk(
        [{"type": "thinking", "thinking": "Weighing it"}], id="m1",
        response_metadata={"finish_reason": "MAX_TOKENS", "normalized_finish_reason": "length"},
    )
    frames = [f.data async for f in producer._process_message_chunk(chunk, "main", {"langgraph_node": "model"})]

    assert [(d.get("content"), d.get("finish_reason")) for d in frames] == [
        ("start", None), ("Weighing it", None), ("complete", None), (None, "length"),
    ]
