"""A turn that ends while its chat is open hears whether the chat draws it on
its ``run_end``, read off the row the finalize just stamped, so the live view
and a reload take one verdict: the one ``_silence`` wrote and a replay's
``user_message`` reads back (``drew_nothing``)."""

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langchain_core.messages import AIMessage, AIMessageChunk, HumanMessage, RemoveMessage, ToolMessage
from langgraph.graph.message import REMOVE_ALL_MESSAGES

from src.server.services.history.projector import messages_to_history_events
from src.server.services.history.replay.items import _user_message_item
from src.server.services.runs.executor import LocalRunExecutor
from src.server.services.runs.finalization import assemble_finalize_artifacts
from src.server.services.runs.sse_producer import RunSSEProducer

_KEY = ("t-bot", "r-bot")
_POSTED = {"type": "conversation_message"}


def _handler(*results, shown_only_if_posted=True, quiet=None, steered=None):
    """A run's stream handler that saw the main agent's tool ``results``
    (artifact or None each), the quiet ending ``quiet`` and a delivery of
    ``steered`` of the person's messages."""
    handler = RunSSEProducer(
        thread_id=_KEY[0], run_id=_KEY[1], shown_only_if_posted=shown_only_if_posted
    )
    for i, artifact in enumerate(results):
        handler._note_post(ToolMessage(content="ok", tool_call_id=f"c-{i}", artifact=artifact))
    if steered is not None:
        handler._note_steering({"count": steered, "messages": [], "timestamp": 1.0})
    handler.quiet = quiet
    return handler


async def _settled_row(handler, status):
    """The row the finalize CAS writes for the run."""
    outcome = await assemble_finalize_artifacts(
        _KEY,
        metadata={},
        status=status,
        phase=status,
        interrupt_reason=None,
        pause_message=None,
        error=None,
        handler=handler,
        cancelled_by_user=False,
        workspace_id=None,
        recorded_as=None,
    )
    return {
        "conversation_response_id": _KEY[1],
        "status": status,
        "metadata": outcome.metadata,
        "replay_facts": None,
    }


def _cache(calls: list) -> MagicMock:
    cache = MagicMock()
    cache.enabled = True
    cache.client = MagicMock()
    cache.client.set = AsyncMock(return_value=True)
    cache.client.xadd = AsyncMock(side_effect=lambda key, fields, **kw: calls.append(fields))

    class _Pipe:
        def __init__(self):
            self.xadd = lambda key, fields, **kw: calls.append(fields)
            self.expire = lambda *a, **kw: None

        async def execute(self):
            return []

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    cache.client.pipeline = MagicMock(side_effect=lambda **kw: _Pipe())
    return cache


async def _run_end(row) -> dict:
    """The ``run_end`` frame the executor writes once ``row`` is committed."""
    with patch(
        "src.server.services.runs.executor.get_max_concurrent_workflows", return_value=10
    ), patch(
        "src.server.services.runs.executor.get_event_storage_backend", return_value="redis"
    ):
        executor = LocalRunExecutor()
    executor.event_storage_backend = "redis"
    calls: list = []
    with patch(
        "src.server.services.runs.stream_writer.get_cache_client", return_value=_cache(calls)
    ), patch(
        "src.server.database.conversation.usage.get_thread_token_totals",
        new_callable=AsyncMock, return_value=None,
    ), patch(
        "src.server.services.thread_status.read_next_summary",
        new_callable=AsyncMock, return_value=None,
    ), patch(
        "src.server.services.runs.stream_writer.steering_returned_frame",
        new_callable=AsyncMock, return_value=None,
    ), patch(
        "src.server.services.runs.finalization.get_run_settled",
        new_callable=AsyncMock, return_value=row,
    ):
        await executor.append_run_end_event(_KEY[0], _KEY[1], row["status"])
    wire = next(
        f[b"event"].decode("utf-8") for f in calls if b"event: run_end" in f[b"event"]
    )
    return json.loads(wire.split("data: ", 1)[1])


def _replayed(row) -> bool:
    item = _user_message_item(
        _KEY[0], {"type": "wakeup", "turn_index": 1, "content": "", "metadata": {}}, row
    )
    return item["data"]["posted_nothing"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "handler, status, drawn",
    [
        # A wake that posted nothing is news to nobody.
        (lambda: _handler(None), "completed", False),
        # Case 1: a quiet ending that changed the schedule is news.
        (lambda: _handler(None, quiet={"changed": True}), "completed", True),
        (lambda: _handler(None, quiet={"changed": False}), "completed", False),
        # Case 2: a pause (an approval, a question, a credit pause) waits on
        # the person; a resume or retry is never the server's to keep quiet;
        # a settle with no handler announces the turn.
        (lambda: _handler(None), "interrupted", True),
        (lambda: _handler(None, shown_only_if_posted=False), "completed", True),
        (lambda: None, "completed", True),
        (lambda: _handler(None), "error", True),
        (lambda: _handler(None), "cancelled", True),
        # Case 3: a steer the turn never took in leaves it the server's; one it
        # took in makes it the person's.
        (lambda: _handler(None, steered=0), "completed", False),
        (lambda: _handler(None, steered=1), "completed", True),
        (lambda: _handler(_POSTED), "completed", True),
    ],
)
async def test_run_end_carries_the_verdict_the_finalize_stamped(handler, status, drawn):
    row = await _settled_row(handler(), status)
    frame = await _run_end(row)
    assert frame["posted_nothing"] is (not drawn)
    assert frame["posted_nothing"] is _replayed(row)


@pytest.mark.asyncio
async def test_a_stop_adopted_over_a_stamped_completion_is_drawn():
    """The frame reads the adopted status, as a replay does: a stop that won
    the finalize race keeps a stamp it no longer means."""
    row = await _settled_row(_handler(None), "completed")
    row = {**row, "status": "cancelled"}
    assert (await _run_end(row))["posted_nothing"] is False


@pytest.mark.asyncio
async def test_an_unreadable_row_sends_no_verdict():
    with patch(
        "src.server.services.runs.finalization.get_run_settled",
        new_callable=AsyncMock, side_effect=RuntimeError("pool"),
    ):
        from src.server.services.runs import finalization

        assert await finalization.settled_run("r-1") == finalization.SettledRun()


@pytest.mark.asyncio
@pytest.mark.parametrize("post", [False, True])
async def test_live_and_replayed_model_come_from_the_committed_answer(post):
    handler = _handler()
    fallback = {"catalog_model": "fallback", "catalog_effort": "low"}
    messages = [AIMessage("Answer", response_metadata=fallback)]
    if post:
        messages = [
            AIMessage("", response_metadata=fallback, tool_calls=[
                {"name": "send_message", "id": "call", "args": {"text": "Answer"}},
            ]),
            ToolMessage("ok", tool_call_id="call", artifact=_POSTED),
            AIMessage("Bookkeeping", response_metadata={"catalog_model": "primary"}),
        ]
    for message in messages:
        handler._note_saved_messages({"node": {"messages": [message]}})
    row = await _settled_row(handler, "completed")
    row["metadata"].update(llm_model="primary", reasoning_effort="high")
    frame = await _run_end(row)
    assert frame["reply_model"] == {"id": "fallback", "effort": "low"}
    # A partial checkpoint cannot supersede the winning finalize.
    replay = _user_message_item(
        _KEY[0], {"metadata": {}}, row,
        messages=[AIMessage("Work", response_metadata={"catalog_model": "primary"})],
    )
    assert replay["data"]["reply_model"] == frame["reply_model"]
    assert replay["data"]["metadata"] == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("blocks", [
    [{"type": "output_text", "text": "Answer"}],
    [{"type": "text", "text": None}, {"type": "text", "text": "Answer"}],
])
async def test_live_and_legacy_replay_attribute_the_same_visible_text(blocks):
    message = AIMessage(blocks, response_metadata={"catalog_model": "fallback", "catalog_effort": "low"})
    events = messages_to_history_events([message])
    assert [e.data["content"] for e in events if e.kind == "text"] == ["Answer"]

    handler = _handler(shown_only_if_posted=False)
    handler._note_saved_messages({"node": {"messages": [message]}})
    row = await _settled_row(handler, "completed")
    row["metadata"].update(llm_model="primary", reasoning_effort="high")
    frame = await _run_end(row)
    assert frame["reply_model"] == {"id": "fallback", "effort": "low"}

    del row["metadata"]["reply_model"]
    replay = _user_message_item(_KEY[0], {"metadata": {}}, row, messages=[message])
    assert replay["data"]["reply_model"] == frame["reply_model"]


@pytest.mark.asyncio
async def test_repaired_tool_history_does_not_supply_a_reply_writer():
    handler = _handler(shown_only_if_posted=False)
    previous = AIMessage(
        "Previous answer ![chart](charts/a.png)", id="old",
        response_metadata={"catalog_model": "previous"},
        tool_calls=[{"name": "search", "id": "pending", "args": {}}],
    )
    handler._note_saved_messages({"model": {"messages": [
        RemoveMessage(id=REMOVE_ALL_MESSAGES), previous,
        ToolMessage("cut off", tool_call_id="pending"), HumanMessage("Next question"),
    ]}})
    assert handler.saved_image_paths == {"charts/a.png"}
    row = await _settled_row(handler, "error")
    assert "reply_model" not in row["metadata"]
    row["metadata"].update(llm_model="current", reasoning_effort="high")
    assert (await _run_end(row))["reply_model"] == {"id": "current", "effort": "high"}


@pytest.mark.asyncio
async def test_unstamped_post_supersedes_a_fallback_post_only_on_success():
    handler = _handler()
    messages = []

    def post(call_id, metadata, artifact):
        messages.extend([
            AIMessage("", response_metadata=metadata, tool_calls=[
                {"name": "send_message", "id": call_id, "args": {"text": "Answer"}},
            ]),
            ToolMessage("result", tool_call_id=call_id, artifact=artifact),
        ])
        handler._note_saved_messages({"node": {"messages": messages[-2:]}})

    post("first", {"catalog_model": "fallback"}, _POSTED)
    post("failed", {}, None)
    assert handler.answer_model.reply == {"id": "fallback"}
    handler.answer_model.streamed_prose(AIMessageChunk("more"), {"manifest_model": "primary"})
    stopped = await _settled_row(handler, "cancelled")
    assert (await _run_end(stopped))["reply_model"] == {"id": "fallback"}
    post("last", {}, _POSTED)
    row = await _settled_row(handler, "completed")
    row["metadata"].update(llm_model="primary", reasoning_effort="high")
    assert (await _run_end(row))["reply_model"] == {"id": "primary", "effort": "high"}
    replay = _user_message_item(_KEY[0], {"metadata": {}}, row, messages=messages)
    assert replay["data"]["reply_model"] == {"id": "primary", "effort": "high"}


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["cancelled", "error"])
@pytest.mark.parametrize("known", [True, False])
async def test_partial_reply_keeps_the_writer_of_visible_main_prose(status, known):
    handler = _handler(shown_only_if_posted=False)
    prior = AIMessage("Earlier", response_metadata={"catalog_model": "prior"})
    handler._note_saved_messages({"model": {"messages": [prior]}})
    metadata = {"manifest_model": "fallback", "reasoning_effort": "low"} if known else {}
    async for _ in handler._process_message_chunk(
        AIMessageChunk("partial", id="answer"), "model", metadata
    ):
        pass
    async for _ in handler._process_message_chunk(
        AIMessageChunk("task", id="nested"), "task", {"manifest_model": "other"}, main_lane=False
    ):
        pass
    row = await _settled_row(handler, status)
    row["metadata"].update(llm_model="primary", reasoning_effort="high")
    expected = {"id": "fallback", "effort": "low"} if known else None
    assert (await _run_end(row))["reply_model"] == expected
    replay = _user_message_item(_KEY[0], {"metadata": {}}, row, messages=[prior])
    assert replay["data"]["reply_model"] == expected


@pytest.mark.asyncio
async def test_live_writer_travels_with_visible_text_and_successful_posts():
    handler = _handler()

    async def emit(message, **metadata):
        frames = [frame async for frame in handler._process_message_chunk(message, "model", metadata)]
        return frames[-1].data

    primary = {"manifest_model": "primary", "reasoning_effort": "high"}
    first = await emit(AIMessageChunk("first", id="a"), **primary)
    assert first["reply_model"] == {"id": "primary", "effort": "high"}
    assert "reply_model" not in await emit(AIMessageChunk(" more", id="a"), **primary)
    fallback = await emit(AIMessageChunk("next", id="b"), manifest_model="fallback")
    assert fallback["reply_model"] == {"id": "fallback"}

    send = AIMessage("", response_metadata={"catalog_model": "poster"}, tool_calls=[
        {"name": "send_message", "id": "call", "args": {"text": "posted"}},
    ])
    handler._note_saved_messages({"model": {"messages": [send]}})
    result = ToolMessage("sent", tool_call_id="call", artifact=_POSTED)
    assert (await emit(result))["reply_model"] == {"id": "poster"}
    handler._note_saved_messages({"tools": {"messages": [result]}})
    assert "reply_model" not in await emit(AIMessageChunk("bookkeeping", id="c"), **primary)
    assert handler.answer_model.reply == {"id": "poster"}


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["completed", "interrupted", "error", "cancelled"])
async def test_run_end_times_the_turn_as_a_replay_does(status):
    """A tab that hears the end late, or whose clock is off, still shows what a
    reload will. A retry's own row starts later than the message it answers,
    and the turn counts from the row."""
    sent = datetime(2026, 9, 21, 15, 4, 0, 250_900, tzinfo=timezone.utc)
    row = {
        **await _settled_row(_handler(), status),
        "created_at": sent + timedelta(seconds=30),
        "usage_settled_at": sent + timedelta(seconds=78),
        "execution_time": 48.0,
        "sent_at": sent,
    }
    frame = await _run_end(row)
    replayed = _user_message_item(_KEY[0], {"created_at": sent, "metadata": {}}, row)["data"]

    def browser_ms(at: datetime) -> int:
        """What ``Date.parse`` makes of the time replay sends: no part of a ms."""
        return int(at.replace(microsecond=0).timestamp()) * 1000 + at.microsecond // 1000

    assert frame["sent"] == browser_ms(replayed["timestamp"])
    assert frame["started"] == browser_ms(datetime.fromisoformat(replayed["run_started_at"]))
    assert frame["finished"] == browser_ms(datetime.fromisoformat(replayed["run_completed_at"]))
    assert frame["finished"] - frame["started"] == 48_000


@pytest.mark.asyncio
async def test_run_end_sends_neither_time_when_one_is_unknown():
    """A client measures one from the other, so half of the pair would be set
    against its own clock."""
    row = {**await _settled_row(_handler(), "completed"), "created_at": datetime.now(timezone.utc)}
    frame = await _run_end(row)
    assert "started" not in frame and "finished" not in frame
