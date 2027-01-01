"""Unit tests for the Redis-Streams-backed SSE consumer.

Validates:
- XREAD cursor selection (0/<seq>-0) for new vs replay vs resume connections
- SSE payload pass-through (UTF-8 decode of bytes)
- Keepalive emission on BLOCK timeout + terminal-after-empty exit handshake
- on_attach / on_detach hooks fire even when generator is cancelled mid-flight
- Ends of stream: the swallowed subagent sentinel, the delivered ``run_end``
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.handlers.chat.legacy_task_sse_reader import stream_subagent_from_log
from src.server.handlers.chat.run_stream_reader import (
    _stream_from_redis_log,
    stream_from_log,
)


def _make_cache(xread_returns: list[Any]) -> MagicMock:
    """A cache mock whose client.xread iterates through the given sequence.

    ``xrevrange`` answers empty by default: the head probe is awaited on every
    ``caught_up``-carrying attach, and a bare MagicMock attribute there fails
    the await and silently exercises the probe's error path instead of the
    empty-stream one every non-caught_up test means to be on.
    """
    cache = MagicMock()
    cache.enabled = True
    redis = MagicMock()
    cache.client = redis
    redis.xread = AsyncMock(side_effect=xread_returns)
    redis.xrevrange = AsyncMock(return_value=[])
    return cache


@pytest.mark.asyncio
async def test_yields_decoded_payloads_in_order():
    cache = _make_cache(
        [
            [
                (
                    b"workflow:stream:t1",
                    [
                        (b"1-0", {b"event": b"id: 1\nevent: x\ndata: a\n\n"}),
                        (b"2-0", {b"event": b"id: 2\nevent: x\ndata: b\n\n"}),
                    ],
                )
            ],
            [],  # BLOCK timeout
            [],  # terminal=True confirmed; should exit after second empty
        ]
    )

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = []
        async for ev in _stream_from_redis_log(
            stream_key="workflow:stream:t1",
            terminal_check=terminal,
            last_event_id=None,
        ):
            out.append(ev)

    # Two real events + one keepalive between the only-data round and the
    # exit handshake.
    assert "id: 1" in out[0]
    assert "id: 2" in out[1]
    assert ":keepalive\n\n" in out


@pytest.mark.asyncio
async def test_none_last_event_id_replays_from_start():
    """``last_event_id=None`` (no resume cursor) → start at 0 to replay
    everything in the stream. Subagent attaches need this; main first-
    connect doesn't lose anything because the stream is empty at start.
    """
    cache = _make_cache([[], []])  # two empty rounds → terminal handshake

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        async for _ in _stream_from_redis_log(
            stream_key="k",
            terminal_check=terminal,
            last_event_id=None,
        ):
            pass

    args, kwargs = cache.client.xread.call_args_list[0]
    streams = args[0] if args else kwargs.get("streams")
    assert streams == {b"k": b"0"}


@pytest.mark.asyncio
async def test_replay_uses_zero_cursor():
    cache = _make_cache([[], []])

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        async for _ in _stream_from_redis_log(
            stream_key="k",
            terminal_check=terminal,
            last_event_id=0,
        ):
            pass

    args, kwargs = cache.client.xread.call_args_list[0]
    streams = args[0] if args else kwargs.get("streams")
    assert streams == {b"k": b"0"}


@pytest.mark.asyncio
async def test_resume_uses_seq_dash_zero_cursor():
    cache = _make_cache([[], []])

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        async for _ in _stream_from_redis_log(
            stream_key="k",
            terminal_check=terminal,
            last_event_id=42,
        ):
            pass

    args, kwargs = cache.client.xread.call_args_list[0]
    streams = args[0] if args else kwargs.get("streams")
    assert streams == {b"k": b"42-0"}


@pytest.mark.asyncio
async def test_advances_cursor_through_entries():
    """Across multiple XREAD rounds, cursor should advance to last seen ID."""
    cache = _make_cache(
        [
            [
                (
                    b"k",
                    [
                        (b"5-0", {b"event": b"id: 5\ndata: a\n\n"}),
                        (b"6-0", {b"event": b"id: 6\ndata: b\n\n"}),
                    ],
                )
            ],
            [],  # terminal becomes True; first empty round
            [],  # second empty round → exit
        ]
    )

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        async for _ in _stream_from_redis_log(
            stream_key="k",
            terminal_check=terminal,
            last_event_id=4,
        ):
            pass

    cursors = [
        (call.args[0] if call.args else call.kwargs.get("streams"))[b"k"]
        for call in cache.client.xread.call_args_list
    ]
    assert cursors[0] == b"4-0"  # initial resume cursor
    assert cursors[1] == b"6-0"  # advanced past the two yielded entries


@pytest.mark.asyncio
async def test_cursor_advances_past_skipped_last_entry():
    """Regression: when the *last* entry in an XREAD batch is skipped (missing
    ``event`` field, non-UTF8 bytes), the cursor must still advance past it.

    Otherwise the next XREAD reads using the prior entry's id and gets the
    same skipped entry back forever — a tight retry loop that never makes
    progress."""
    # Round 1: two entries; the LAST one is skipped (missing ``event`` field).
    # Round 2: empty (terminal handshake round 1).
    # Round 3: empty (handshake round 2 → exit).
    cache = _make_cache(
        [
            [
                (
                    b"k",
                    [
                        (b"5-0", {b"event": b"id: 5\ndata: a\n\n"}),
                        (b"6-0", {}),  # missing ``event`` — skipped via continue
                    ],
                )
            ],
            [],
            [],
        ]
    )

    async def terminal() -> bool:
        return True

    yielded: list[str] = []
    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        async for ev in _stream_from_redis_log(
            stream_key="k",
            terminal_check=terminal,
            last_event_id=4,
        ):
            if ev != ":keepalive\n\n":
                yielded.append(ev)

    cursors = [
        (call.args[0] if call.args else call.kwargs.get("streams"))[b"k"]
        for call in cache.client.xread.call_args_list
    ]
    assert yielded == ["id: 5\ndata: a\n\n"]
    # Critical assertion: cursor moved to 6-0 even though that entry was
    # skipped. Without the fix, cursors[1] would be b"5-0" (the last
    # successfully-yielded entry) and round 2 would re-read 6-0 forever.
    assert cursors[1] == b"6-0"


@pytest.mark.asyncio
async def test_terminal_handshake_requires_two_empty_rounds():
    """If terminal=True but new events still arrive between rounds, don't exit early."""
    cache = _make_cache(
        [
            [],  # empty + terminal=True → set terminal_seen
            [
                (
                    b"k",
                    [(b"1-0", {b"event": b"id: 1\ndata: x\n\n"})],
                )
            ],  # late event resets terminal_seen
            [],  # empty + terminal=True → first
            [],  # empty + terminal=True → second; exit
        ]
    )

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = []
        async for ev in _stream_from_redis_log(
            stream_key="k",
            terminal_check=terminal,
            last_event_id=0,
        ):
            out.append(ev)

    payloads = [e for e in out if not e.startswith(":keepalive")]
    assert len(payloads) == 1
    assert "id: 1" in payloads[0]


@pytest.mark.asyncio
async def test_failed_read_sends_no_keepalive():
    """Reads that keep failing must look dead, or the client stays on this reader."""
    cache = _make_cache(
        [
            RuntimeError("redis blip"),
            [(b"k", [(b"1-0", {b"event": b"id: 1\ndata: x\n\n"})])],
            [],
            [],
        ]
    )
    checks = iter([False, True, True])

    async def terminal() -> bool:
        return next(checks)

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = []
        async for ev in _stream_from_redis_log(
            stream_key="k",
            terminal_check=terminal,
            last_event_id=0,
        ):
            out.append(ev)

    assert "id: 1" in out[0]


@pytest.mark.asyncio
async def test_attach_detach_hooks_fire():
    cache = _make_cache([[], []])
    attach_calls = []
    detach_calls = []

    async def on_attach() -> None:
        attach_calls.append(True)

    async def on_detach() -> None:
        detach_calls.append(True)

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        async for _ in _stream_from_redis_log(
            stream_key="k",
            terminal_check=terminal,
            last_event_id=0,
            on_attach=on_attach,
            on_detach=on_detach,
        ):
            pass

    assert attach_calls == [True]
    assert detach_calls == [True]


@pytest.mark.asyncio
async def test_subagent_consumer_passes_through_pre_rendered_sse(monkeypatch):
    """Steady-state: producer writes SSE wire strings into the Stream so the
    consumer is a pass-through. No JSON-decode + re-render branch on the hot
    path."""
    from src.server.handlers.chat import legacy_task_sse_reader as sfl_mod
    from src.server.handlers.chat import run_stream_reader as rsr_mod

    sse_bytes = b"id: 5\nevent: message_chunk\ndata: {\"content\": \"delta\", \"agent\": \"task:abc\"}\n\n"

    cache = _make_cache(
        [
            [(b"subagent:stream:t1:abc", [(b"5-0", {b"event": sse_bytes})])],
            [],
            [],
        ]
    )
    monkeypatch.setattr(rsr_mod, "get_cache_client", lambda: cache)

    async def _no_task(*_args, **_kwargs):
        return None

    monkeypatch.setattr(sfl_mod, "_wait_for_subagent_task", _no_task)

    out = []
    async for ev in stream_subagent_from_log("t1", "abc", last_event_id=0):
        out.append(ev)

    payloads = [e for e in out if not e.startswith(":keepalive")]
    assert len(payloads) == 1
    # Byte-for-byte pass-through — no re-rendering.
    assert payloads[0] == sse_bytes.decode("utf-8")


@pytest.mark.asyncio
async def test_subagent_consumer_exits_on_stream_end_sentinel(monkeypatch):
    """Producer writes a ``subagent_stream_end`` sentinel record when the
    forwarder finalises. Consumer must (a) not yield it to the wire and
    (b) exit the generator immediately so the SSE response closes — that
    flip is what marks the subagent card as completed on the frontend."""
    from src.server.handlers.chat import legacy_task_sse_reader as sfl_mod
    from src.server.handlers.chat import run_stream_reader as rsr_mod

    real_event_bytes = b"id: 5\nevent: message_chunk\ndata: {\"content\": \"delta\", \"agent\": \"task:abc\"}\n\n"
    sentinel_bytes = json.dumps({"event": "subagent_stream_end"}).encode("utf-8")
    # An XREAD round delivering one real event followed by the sentinel.
    cache = _make_cache(
        [
            [
                (
                    b"subagent:stream:t1:abc",
                    [
                        (b"5-0", {b"event": real_event_bytes}),
                        (b"6-0", {b"event": sentinel_bytes}),
                    ],
                )
            ],
            # If the consumer doesn't exit on the sentinel it will keep
            # XREAD-ing — fail loudly by exhausting the side_effect rather
            # than hanging the test.
        ]
    )
    monkeypatch.setattr(rsr_mod, "get_cache_client", lambda: cache)

    async def _no_task(*_args, **_kwargs):
        return None

    monkeypatch.setattr(sfl_mod, "_wait_for_subagent_task", _no_task)

    out = []
    async for ev in stream_subagent_from_log("t1", "abc", last_event_id=0):
        out.append(ev)

    payloads = [e for e in out if not e.startswith(":keepalive")]
    # Only the real event is yielded — the sentinel never reaches the wire.
    assert payloads == [real_event_bytes.decode("utf-8")]
    # And the consumer exited inside the same XREAD round, so xread was
    # called exactly once (no second round attempted).
    assert cache.client.xread.await_count == 1


@pytest.mark.asyncio
async def test_subagent_consumer_exits_on_sentinel_only_stream(monkeypatch):
    """A subagent that emits no tokens (e.g., immediate failure inside the
    handler) still has finalize() run, so the stream contains just the
    sentinel. Consumer must exit cleanly without yielding anything."""
    from src.server.handlers.chat import legacy_task_sse_reader as sfl_mod
    from src.server.handlers.chat import run_stream_reader as rsr_mod

    sentinel_bytes = json.dumps({"event": "subagent_stream_end"}).encode("utf-8")
    cache = _make_cache(
        [
            [(b"subagent:stream:t1:abc", [(b"1-0", {b"event": sentinel_bytes})])],
        ]
    )
    monkeypatch.setattr(rsr_mod, "get_cache_client", lambda: cache)

    async def _no_task(*_args, **_kwargs):
        return None

    monkeypatch.setattr(sfl_mod, "_wait_for_subagent_task", _no_task)

    out = []
    async for ev in stream_subagent_from_log("t1", "abc", last_event_id=0):
        out.append(ev)

    payloads = [e for e in out if not e.startswith(":keepalive")]
    assert payloads == []


@pytest.mark.asyncio
async def test_stream_from_log_bumps_workflow_connection_counter(monkeypatch):
    """The workflow consumer must bump
    ``LocalRunExecutor.active_connections`` on attach and decrement on
    detach. Without this, the abandoned-task cleanup at
    ``LocalRunExecutor._periodic_cleanup`` would force-cancel any
    long-running RUNNING task whose client connected once and then went
    silent (no further reconnect calls to refresh ``last_access_at``)."""
    from src.server.handlers.chat import run_stream_reader as rsr_mod
    from src.server.services.runs.executor import (
        LocalRunExecutor,
        LocalRunStatus,
    )

    cache = _make_cache([[], []])  # two empty rounds → terminal handshake
    monkeypatch.setattr(rsr_mod, "get_cache_client", lambda: cache)

    # Build a fake manager with the new (thread_id, run_id)-keyed surface.
    fake_task = MagicMock()
    fake_task.run_id = "r-1"
    fake_task.status = LocalRunStatus.COMPLETED

    fake_manager = MagicMock()
    fake_manager.executions = {("t-housekeeping", "r-1"): fake_task}
    fake_manager._find_latest_for_thread = MagicMock(return_value=fake_task)
    fake_manager.increment_connection = AsyncMock(return_value=True)
    fake_manager.decrement_connection = AsyncMock(return_value=True)
    monkeypatch.setattr(
        LocalRunExecutor, "get_instance", classmethod(lambda cls: fake_manager)
    )

    async for _ in stream_from_log("t-housekeeping", last_event_id=None):
        pass

    fake_manager.increment_connection.assert_awaited_once_with("t-housekeeping", "r-1")
    fake_manager.decrement_connection.assert_awaited_once_with("t-housekeeping", "r-1")


def test_is_stream_end_sentinel_detection():
    """Detection is strict + cheap: only JSON dicts with the exact event and
    no ``seq`` match; SSE wire strings (``id:``/``event:``/``:``-first) bail
    on the ``{`` fast path before any json.loads."""
    from src.server.services.history.task_streams import _is_stream_end_sentinel

    sentinel = "subagent_stream_end"
    assert _is_stream_end_sentinel(json.dumps({"event": sentinel}))

    # Wire strings — including the id-less crash-path error event — never match.
    assert not _is_stream_end_sentinel("id: 5\nevent: x\ndata: {}\n\n")
    assert not _is_stream_end_sentinel("event: error\ndata: {}\n\n")
    assert not _is_stream_end_sentinel(":keepalive\n\n")
    assert not _is_stream_end_sentinel("")
    # Garbage / wrong shape / wrong event / seq-bearing dicts don't match.
    assert not _is_stream_end_sentinel("{not json")
    assert not _is_stream_end_sentinel("[1, 2]")
    assert not _is_stream_end_sentinel(json.dumps({"event": "other"}))
    assert not _is_stream_end_sentinel(json.dumps({"event": sentinel, "seq": 1}))


@pytest.mark.asyncio
async def test_stream_from_log_main_path_closes_on_run_end(monkeypatch):
    """End-to-end through ``stream_from_log``: the per-run consumer delivers
    the ``run_end`` frame and closes within the same XREAD round, decrementing
    the connection counter on the way out."""
    from src.server.handlers.chat import run_stream_reader as rsr_mod
    from src.server.services.runs.executor import (
        LocalRunExecutor,
        LocalRunStatus,
    )

    real_bytes = b"id: 1\nevent: message_chunk\ndata: {}\n\n"
    run_end_bytes = b"event: run_end\ndata: {}\n\n"
    cache = _make_cache(
        [
            [
                (
                    b"workflow:stream:t-sent:r-1",
                    [
                        (b"1-0", {b"event": real_bytes}),
                        (b"2-0", {b"event": run_end_bytes}),
                    ],
                )
            ],
        ]
    )
    monkeypatch.setattr(rsr_mod, "get_cache_client", lambda: cache)

    fake_task = MagicMock()
    fake_task.run_id = "r-1"
    fake_task.status = LocalRunStatus.RUNNING  # not yet terminal: run_end closes

    fake_manager = MagicMock()
    fake_manager.executions = {("t-sent", "r-1"): fake_task}
    fake_manager._find_latest_for_thread = MagicMock(return_value=fake_task)
    fake_manager.increment_connection = AsyncMock(return_value=True)
    fake_manager.decrement_connection = AsyncMock(return_value=True)
    monkeypatch.setattr(
        LocalRunExecutor, "get_instance", classmethod(lambda cls: fake_manager)
    )

    out = [ev async for ev in stream_from_log("t-sent", last_event_id=None)]

    # Empty head probe → the boundary is already reached at attach, so the
    # marker leads and the backlog behind it is empty.
    assert out == [
        "event: caught_up\ndata: {}\n\n",
        real_bytes.decode("utf-8"),
        run_end_bytes.decode("utf-8"),
    ]
    assert cache.client.xread.await_count == 1
    fake_manager.decrement_connection.assert_awaited_once_with("t-sent", "r-1")


@pytest.mark.asyncio
async def test_attach_skipped_when_cache_disabled_no_detach_either(monkeypatch):
    """If the cache is disabled the generator returns immediately without
    invoking on_attach; on_detach must therefore not fire either (would leak
    a counter decrement onto a never-attached consumer)."""
    cache = MagicMock()
    cache.enabled = False
    cache.client = None

    attach_calls = []
    detach_calls = []

    async def on_attach() -> None:
        attach_calls.append(True)

    async def on_detach() -> None:
        detach_calls.append(True)

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        async for _ in _stream_from_redis_log(
            stream_key="k",
            terminal_check=terminal,
            last_event_id=0,
            on_attach=on_attach,
            on_detach=on_detach,
        ):
            pass

    assert attach_calls == []
    assert detach_calls == []


@pytest.mark.asyncio
async def test_disabled_cache_returns_empty_immediately():
    cache = MagicMock()
    cache.enabled = False
    cache.client = None

    async def terminal() -> bool:
        return False

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = [
            ev
            async for ev in _stream_from_redis_log(
                stream_key="k",
                terminal_check=terminal,
                last_event_id=None,
            )
        ]
    assert out == []


# ---------------------------------------------------------------------------
# caught_up marker (backlog / live boundary)
# ---------------------------------------------------------------------------


def _entries(*seqs: int) -> list:
    return [
        (
            b"workflow:stream:t1",
            [(f"{s}-0".encode(), {b"event": f"id: {s}\nevent: x\ndata: {s}\n\n".encode()}) for s in seqs],
        )
    ]


@pytest.mark.asyncio
async def test_caught_up_marks_the_head_at_attach_then_live_events_follow():
    cache = _make_cache([_entries(1, 2), _entries(3), [], []])
    cache.client.xrevrange = AsyncMock(return_value=[(b"2-0", {b"event": b"..."})])

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = [
            ev
            async for ev in _stream_from_redis_log(
                stream_key="workflow:stream:t1",
                terminal_check=terminal,
                last_event_id=None,
                caught_up_event="caught_up",
            )
        ]

    frames = [ev for ev in out if ev != ":keepalive\n\n"]
    assert [f.split("\n")[0] for f in frames] == ["id: 1", "id: 2", "event: caught_up", "id: 3"]
    assert frames.count("event: caught_up\ndata: {}\n\n") == 1


@pytest.mark.asyncio
async def test_caught_up_lands_inside_a_batch_that_straddles_the_head():
    # The producer appended entry 3 between the head probe and the read, so
    # one batch carries backlog and live entries: the marker goes ahead of
    # the first live one, never after the batch.
    cache = _make_cache([_entries(1, 2, 3), [], []])
    cache.client.xrevrange = AsyncMock(return_value=[(b"2-0", {b"event": b"..."})])

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = [
            ev
            async for ev in _stream_from_redis_log(
                stream_key="workflow:stream:t1",
                terminal_check=terminal,
                last_event_id=None,
                caught_up_event="caught_up",
            )
        ]

    frames = [ev for ev in out if ev != ":keepalive\n\n"]
    assert [f.split("\n")[0] for f in frames] == ["id: 1", "id: 2", "event: caught_up", "id: 3"]
    assert frames.count("event: caught_up\ndata: {}\n\n") == 1


@pytest.mark.asyncio
async def test_caught_up_is_immediate_on_an_empty_stream():
    cache = _make_cache([[], []])
    cache.client.xrevrange = AsyncMock(return_value=[])

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = [
            ev
            async for ev in _stream_from_redis_log(
                stream_key="workflow:stream:t1",
                terminal_check=terminal,
                caught_up_event="caught_up",
            )
        ]

    assert out[0] == "event: caught_up\ndata: {}\n\n"


@pytest.mark.asyncio
async def test_caught_up_after_an_empty_round_when_head_raced_ahead():
    # Head says 3 but the producer's entry 3 is not readable yet: the first
    # empty round settles it rather than holding the client's backlog open.
    cache = _make_cache([_entries(1, 2), [], _entries(3), [], []])
    cache.client.xrevrange = AsyncMock(return_value=[(b"3-0", {b"event": b"..."})])

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = [
            ev
            async for ev in _stream_from_redis_log(
                stream_key="workflow:stream:t1",
                terminal_check=terminal,
                caught_up_event="caught_up",
            )
        ]

    frames = [ev for ev in out if ev != ":keepalive\n\n"]
    assert [f.split("\n")[0] for f in frames] == ["id: 1", "id: 2", "event: caught_up", "id: 3"]


@pytest.mark.asyncio
async def test_no_marker_without_a_caught_up_event():
    cache = _make_cache([_entries(1), [], []])

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = [
            ev
            async for ev in _stream_from_redis_log(
                stream_key="workflow:stream:t1",
                terminal_check=terminal,
            )
        ]

    assert not any("caught_up" in ev for ev in out)


@pytest.mark.asyncio
async def test_head_probe_failure_sends_no_marker():
    """With no head to compare against there is no boundary to announce: the
    client's quiet-window and cap timers close the backlog on their own, and
    an early marker would have it present the whole backlog live instead."""
    cache = _make_cache([_entries(1), [], []])
    cache.client.xrevrange = AsyncMock(side_effect=RuntimeError("down"))

    async def terminal() -> bool:
        return True

    with patch(
        "src.server.handlers.chat.run_stream_reader.get_cache_client",
        return_value=cache,
    ):
        out = [
            ev
            async for ev in _stream_from_redis_log(
                stream_key="workflow:stream:t1",
                terminal_check=terminal,
                caught_up_event="caught_up",
            )
        ]

    frames = [ev for ev in out if ev != ":keepalive\n\n"]
    assert [f.split("\n")[0] for f in frames] == ["id: 1"]
    assert not any("caught_up" in ev for ev in out)


@pytest.mark.asyncio
async def test_stream_from_log_marks_the_boundary_after_the_backlog(monkeypatch):
    """The main consumer wires ``caught_up`` through with a real head: the
    marker lands between the replayed backlog and the first live batch."""
    from src.server.handlers.chat import run_stream_reader as rsr_mod
    from src.server.services.runs.executor import (
        LocalRunExecutor,
        LocalRunStatus,
    )

    cache = _make_cache([_entries(1, 2), _entries(3), [], []])
    cache.client.xrevrange = AsyncMock(return_value=[(b"2-0", {b"event": b"..."})])
    monkeypatch.setattr(rsr_mod, "get_cache_client", lambda: cache)

    fake_task = MagicMock()
    fake_task.run_id = "r-1"
    fake_task.status = LocalRunStatus.COMPLETED

    fake_manager = MagicMock()
    fake_manager.executions = {("t-head", "r-1"): fake_task}
    fake_manager._find_latest_for_thread = MagicMock(return_value=fake_task)
    fake_manager.increment_connection = AsyncMock(return_value=True)
    fake_manager.decrement_connection = AsyncMock(return_value=True)
    monkeypatch.setattr(
        LocalRunExecutor, "get_instance", classmethod(lambda cls: fake_manager)
    )

    out = [ev async for ev in stream_from_log("t-head", last_event_id=None)]

    frames = [ev for ev in out if ev != ":keepalive\n\n"]
    assert [f.split("\n")[0] for f in frames] == [
        "id: 1",
        "id: 2",
        f"event: {rsr_mod.CAUGHT_UP_EVENT_TYPE}",
        "id: 3",
    ]
