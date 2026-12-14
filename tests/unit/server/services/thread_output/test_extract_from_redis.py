"""Regression coverage for a thread output's live-run Redis reader.

The reader consumes the per-run Redis Stream
``workflow:stream:{tid}:{run_id}`` for the caller-resolved run_id — the
ledger-active row, authoritative on every worker (v4 2.4c review F6: a
local-BTM resolution could prefer a stale terminal LocalRunExecution over the live
remote run). These tests pin the key shape plus the SSE decode rules.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.services.thread_output import _extract_from_redis


def _sse(seq: int, text: str) -> bytes:
    data = json.dumps({"content_type": "text", "content": text})
    body = (
        f"id: {seq}\n"
        "event: message_chunk\n"
        f"data: {data}\n\n"
    )
    return body.encode("utf-8")


@pytest.mark.asyncio
async def test_reads_text_chunks_from_stream_in_chronological_order():
    """XREVRANGE returns newest-first; reader must reverse to chronological —
    and the key is the caller-passed run's per-run stream."""
    cache = MagicMock()
    cache.enabled = True
    cache.client = MagicMock()
    # Most-recent first (XREVRANGE order). Each entry is (entry_id, fields).
    cache.client.xrevrange = AsyncMock(
        return_value=[
            (b"3-0", {b"event": _sse(3, "!")}),
            (b"2-0", {b"event": _sse(2, "world")}),
            (b"1-0", {b"event": _sse(1, "hello ")}),
        ]
    )

    with patch(
        "src.server.services.thread_output.get_cache_client", return_value=cache
    ):
        text = await _extract_from_redis("thread-1", "run-1")

    assert text == "hello world!"
    cache.client.xrevrange.assert_awaited_once_with(
        "workflow:stream:thread-1:run-1", count=500
    )


@pytest.mark.asyncio
async def test_skips_entries_without_event_field():
    """Sentinel-style entries (no ``b"event"``) must not crash the reader."""
    cache = MagicMock()
    cache.enabled = True
    cache.client = MagicMock()
    cache.client.xrevrange = AsyncMock(
        return_value=[
            (b"2-0", {b"record": b'{"seq": 2}'}),  # no b"event" — skip
            (b"1-0", {b"event": _sse(1, "kept")}),
        ]
    )

    with patch(
        "src.server.services.thread_output.get_cache_client", return_value=cache
    ):
        text = await _extract_from_redis("thread-1", "run-1")

    assert text == "kept"


@pytest.mark.asyncio
async def test_filters_non_text_events():
    """Only ``message_chunk`` with ``content_type=text`` contributes."""
    cache = MagicMock()
    cache.enabled = True
    cache.client = MagicMock()
    cache.client.xrevrange = AsyncMock(
        return_value=[
            (b"2-0", {b"event": b"id: 2\nevent: tool_call\ndata: {}\n\n"}),
            (b"1-0", {b"event": _sse(1, "only this")}),
        ]
    )

    with patch(
        "src.server.services.thread_output.get_cache_client", return_value=cache
    ):
        text = await _extract_from_redis("thread-1", "run-1")

    assert text == "only this"


@pytest.mark.asyncio
async def test_cache_disabled_returns_empty():
    cache = MagicMock()
    cache.enabled = False
    cache.client = None

    with patch(
        "src.server.services.thread_output.get_cache_client", return_value=cache
    ):
        text = await _extract_from_redis("thread-1", "run-1")

    assert text == ""


@pytest.mark.asyncio
async def test_xrevrange_failure_returns_empty():
    cache = MagicMock()
    cache.enabled = True
    cache.client = MagicMock()
    cache.client.xrevrange = AsyncMock(side_effect=RuntimeError("redis down"))

    with patch(
        "src.server.services.thread_output.get_cache_client", return_value=cache
    ):
        text = await _extract_from_redis("thread-1", "run-1")

    assert text == ""


def _frame(seq: int, event: str, data: dict) -> bytes:
    return f"id: {seq}\nevent: {event}\ndata: {json.dumps(data)}\n\n".encode("utf-8")


def _send(seq: int, call_id: str, text: str, agent: str = "model:1") -> bytes:
    call = {"name": "send_message", "args": {"text": text}, "id": call_id, "type": "tool_call"}
    return _frame(seq, "tool_calls", {"agent": agent, "tool_calls": [call]})


def _posted(seq: int, call_id: str, agent: str = "tools") -> bytes:
    data = {"agent": agent, "tool_call_id": call_id, "artifact": {"type": "conversation_message"}}
    return _frame(seq, "tool_call_result", data)


@pytest.mark.asyncio
async def test_a_live_bot_turn_that_posted_reads_as_its_messages_so_far():
    """The live read follows the settled one (``committed.posted_messages``):
    the messages posted so far, a blank line apart, and not the prose around
    them, nor a subagent lane's send. The shapes are the stream's own."""
    cache = MagicMock()
    cache.enabled = True
    cache.client = MagicMock()
    frames = [
        _send(1, "c1", "On it."),
        _posted(2, "c1"),
        _sse(3, "Working on it"),
        _send(4, "c2", "From a subagent.", agent="task:abc"),
        _posted(5, "c2", agent="task:abc"),
        _send(6, "c3", "Revenue rose 12%."),
        _posted(7, "c3"),
        _sse(8, "Sent."),
    ]
    cache.client.xrevrange = AsyncMock(
        return_value=[(f"{i}-0".encode(), {b"event": f}) for i, f in reversed(list(enumerate(frames, 1)))]
    )

    with patch(
        "src.server.services.thread_output.get_cache_client", return_value=cache
    ):
        text = await _extract_from_redis("thread-1", "run-1")

    assert text == "On it.\n\nRevenue rose 12%."
