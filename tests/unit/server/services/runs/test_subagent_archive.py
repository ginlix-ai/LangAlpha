"""Tests for the subagent archive: the XRANGE read-back and the turn write.

Covers:
- Reads the per-task Redis Stream via XRANGE and decodes the ``b"record"`` field
- Filters to ``seq <= captured_event_seq`` so late events don't leak in
- Skips entries without a ``b"record"`` field (sentinels, legacy single-payload)
- Tolerates malformed JSON in the ``b"record"`` field
- Surfaces a ``subagent_history_truncated`` warning when the stream is shorter
  than ``captured_event_seq``
- No-ops when Redis is disabled or the cache client raises
- Write side: each run is written until it lands, whatever its siblings do,
  and its capture streams retire only once the ledger marks it archived
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from harness.agent.middleware.background_subagent.registry import (
    BackgroundTaskRegistry,
)
from src.server.database.runs.subagent_captures import ArchivedRun
from src.server.services.runs.subagent_archive import (
    _WRITE_BATCH,
    TASK_STREAM_RETENTION_SECONDS,
    ArchiveBuffer,
    LaneWrite,
    RunCapture,
    SubagentArchiveReadError,
    iter_subagent_events_full,
    retire_archived_streams,
)
from tests.unit.redis_mock_pipeline import attach_pipeline


def _record(seq: int, agent_id: str, i: int) -> dict:
    return {
        "seq": seq,
        "event": "tool_calls",
        "data": {"agent": "task:x", "i": i},
        "agent_id": agent_id,
    }


def _stream_entry(seq: int, record: dict | None = None, *, event_bytes: bytes | None = b"id: x\n\n") -> tuple[bytes, dict[bytes, bytes]]:
    """Build an XRANGE-shaped (entry_id, fields) pair."""
    entry_id = f"{seq}-0".encode("utf-8")
    fields: dict[bytes, bytes] = {}
    if event_bytes is not None:
        fields[b"event"] = event_bytes
    if record is not None:
        fields[b"record"] = json.dumps(record).encode("utf-8")
    return entry_id, fields


def _make_cache(entries: list[tuple[bytes, dict[bytes, bytes]]] | None) -> MagicMock:
    fake_cache = MagicMock()
    fake_cache.enabled = True
    fake_cache.client = MagicMock()
    fake_cache.client.xrange = AsyncMock(return_value=entries or [])
    return fake_cache


@pytest.mark.asyncio
async def test_xrange_yields_records_in_seq_order(monkeypatch) -> None:
    entries = [_stream_entry(seq, _record(seq, "agent-x", seq - 1)) for seq in range(1, 6)]
    fake_cache = _make_cache(entries)
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    # Advance captured_event_seq to match the entries written.
    task.captured_event_seq = 5

    seqs = [rec["seq"] async for rec in iter_subagent_events_full("thread-x", task)]
    assert seqs == [1, 2, 3, 4, 5]
    fake_cache.client.xrange.assert_awaited_once()
    args, kwargs = fake_cache.client.xrange.call_args
    # XRANGE(key, min="-", max="+") — accept positional or kwarg call shape.
    assert args[0] == f"subagent:stream:thread-x:{task.task_id}"


@pytest.mark.asyncio
async def test_filters_seq_above_high_water_snapshot(monkeypatch) -> None:
    """The producer may XADD entries between the snapshot read and our XRANGE.
    Only entries with seq <= captured_event_seq at entry are yielded this pass."""
    entries = [_stream_entry(seq, _record(seq, "agent-x", 0)) for seq in range(1, 6)]
    fake_cache = _make_cache(entries)
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 3  # snapshot caps at 3

    seqs = [rec["seq"] async for rec in iter_subagent_events_full("thread-x", task)]
    assert seqs == [1, 2, 3]


@pytest.mark.asyncio
async def test_entries_without_record_field_skipped(monkeypatch) -> None:
    """Sentinels and any legacy single-payload entries lack ``b"record"`` and
    are skipped (they don't carry persistable record JSON)."""
    entries = [
        _stream_entry(1, _record(1, "agent-x", 0)),
        # Sentinel-style entry: only b"event", no b"record"
        (b"2-0", {b"event": b'{"event": "subagent_stream_end"}'}),
        _stream_entry(3, _record(3, "agent-x", 2)),
    ]
    fake_cache = _make_cache(entries)
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 3

    seqs = [rec["seq"] async for rec in iter_subagent_events_full("thread-x", task)]
    assert seqs == [1, 3]


@pytest.mark.asyncio
async def test_malformed_record_json_skipped(monkeypatch) -> None:
    entries = [
        _stream_entry(1, _record(1, "agent-x", 0)),
        (b"2-0", {b"event": b"x", b"record": b"{not json"}),
        _stream_entry(3, _record(3, "agent-x", 2)),
    ]
    fake_cache = _make_cache(entries)
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 3

    seqs = [rec["seq"] async for rec in iter_subagent_events_full("thread-x", task)]
    assert seqs == [1, 3]


@pytest.mark.asyncio
async def test_empty_high_water_yields_nothing() -> None:
    """A task with no captured events emits no records and skips the XRANGE."""
    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    # captured_event_seq stays at 0

    out = [rec async for rec in iter_subagent_events_full("thread-x", task)]
    assert out == []


@pytest.mark.asyncio
async def test_warns_when_stream_truncated(monkeypatch, caplog) -> None:
    """If captured_event_seq is higher than the number of recoverable records,
    surface ``subagent_history_truncated`` so the gap is observable."""
    entries = [_stream_entry(seq, _record(seq, "agent-x", 0)) for seq in (4, 5)]
    fake_cache = _make_cache(entries)
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 5  # expected 5, only 2 recoverable

    import logging
    caplog.set_level(logging.WARNING)
    seqs = [rec["seq"] async for rec in iter_subagent_events_full("thread-x", task)]

    assert seqs == [4, 5]
    truncated = [r for r in caplog.records if "subagent_history_truncated" in r.getMessage()]
    assert truncated, "expected a subagent_history_truncated warning"


@pytest.mark.asyncio
async def test_redis_disabled_yields_nothing(monkeypatch) -> None:
    fake_cache = MagicMock()
    fake_cache.enabled = False
    fake_cache.client = None
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 5

    out = [rec async for rec in iter_subagent_events_full("thread-x", task)]
    assert out == []


@pytest.mark.asyncio
async def test_xrange_failure_raises_instead_of_yielding_a_prefix(monkeypatch) -> None:
    # A read failure used to read as "the stream was empty". Callers can't
    # tell that from a genuinely short archive, so it has to be loud.
    fake_cache = MagicMock()
    fake_cache.enabled = True
    fake_cache.client = MagicMock()
    fake_cache.client.xrange = AsyncMock(side_effect=RuntimeError("redis blip"))
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 3

    with pytest.raises(SubagentArchiveReadError):
        [rec async for rec in iter_subagent_events_full("thread-x", task)]


@pytest.mark.asyncio
async def test_archive_read_is_bounded_and_paged(monkeypatch) -> None:
    # The unbounded XRANGE topped the SLOWLOG under load. Reads now stop
    # at the high-water mark and page, and the page loop must terminate on a
    # SHORT page — waiting for an empty one spins forever when the last full
    # page lands exactly on the boundary.
    from src.server.services.runs import subagent_archive

    monkeypatch.setattr(subagent_archive, "_ARCHIVE_PAGE", 2)
    calls: list[dict] = []

    def _entry(seq: int):
        return (
            f"{seq}-0".encode(),
            {b"record": json.dumps({"seq": seq, "event": "x"}).encode()},
        )

    pages = [[_entry(1), _entry(2)], [_entry(3), _entry(4)]]

    async def xrange(key, min=None, max=None, count=None):
        calls.append({"min": min, "max": max, "count": count})
        return pages.pop(0) if pages else []

    fake_cache = MagicMock()
    fake_cache.enabled = True
    fake_cache.client = MagicMock()
    fake_cache.client.xrange = xrange
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 4

    out = [rec async for rec in iter_subagent_events_full("thread-x", task)]

    assert [r["seq"] for r in out] == [1, 2, 3, 4]
    # Bounded at the high-water mark, not "+".
    assert all(c["max"] == "4-0" and c["count"] == 2 for c in calls)
    # Second page resumes EXCLUSIVELY past the first page's last entry.
    assert calls[0]["min"] == "-"
    assert calls[1]["min"] == "(2-0"
    # Third call returned empty, ending the loop.
    assert len(calls) == 3


# ---------------------------------------------------------------------------
# Round bounds: a resume that could not confirm its spool delete keeps the
# prior round resident under ids <= captured_event_seq_base.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_read_starts_above_the_round_base(monkeypatch) -> None:
    """Records at or below the base belong to a previous round on a retained
    stream — the read starts past them instead of re-serving them."""
    entries = [_stream_entry(seq, _record(seq, "agent-x", 0)) for seq in range(1, 9)]
    fake_cache = _make_cache(entries)
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 8
    task.captured_event_seq_base = 5

    seqs = [rec["seq"] async for rec in iter_subagent_events_full("thread-x", task)]
    assert seqs == [6, 7, 8]
    _, kwargs = fake_cache.client.xrange.call_args
    # Exclusive-start syntax, so entry 5-0 itself is not re-read.
    assert kwargs["min"] == "(5-0"
    assert kwargs["max"] == "8-0"


@pytest.mark.asyncio
async def test_high_water_at_the_base_yields_nothing(monkeypatch) -> None:
    """A resumed round that appended nothing has no records of its own, and
    the retained prior round is not its to serve."""
    fake_cache = _make_cache(
        [_stream_entry(seq, _record(seq, "agent-x", 0)) for seq in range(1, 6)]
    )
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 5
    task.captured_event_seq_base = 5

    out = [rec async for rec in iter_subagent_events_full("thread-x", task)]
    assert out == []
    fake_cache.client.xrange.assert_not_awaited()


@pytest.mark.asyncio
async def test_truncation_warning_spans_only_the_current_round(
    monkeypatch, caplog
) -> None:
    """``expected`` is the round's span, not the whole stream — otherwise every
    resumed round reports itself short by the size of the round before it."""
    entries = [_stream_entry(seq, _record(seq, "agent-x", 0)) for seq in range(1, 9)]
    fake_cache = _make_cache(entries)
    monkeypatch.setattr(
        "src.server.services.runs.subagent_archive.get_cache_client",
        lambda: fake_cache,
    )

    registry = BackgroundTaskRegistry()
    task = await registry.register(
        tool_call_id="tc1", description="d", prompt="p", subagent_type="general-purpose"
    )
    task.captured_event_seq = 8
    task.captured_event_seq_base = 5

    import logging
    caplog.set_level(logging.WARNING)
    seqs = [rec["seq"] async for rec in iter_subagent_events_full("thread-x", task)]

    assert seqs == [6, 7, 8]
    assert not [
        r for r in caplog.records if "subagent_history_truncated" in r.getMessage()
    ]


# ---------------------------------------------------------------------------
# Retirement
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_retire_shortens_both_streams_of_a_run():
    """The task-keyed stream only through the script, which checks in Redis
    that the run was the last to end it; the run's own only has its length
    guarded."""
    client = MagicMock(
        eval=AsyncMock(return_value=1), expire=AsyncMock(return_value=False)
    )
    attach_pipeline(client)

    moved = await retire_archived_streams(
        client, [ArchivedRun("t-1", "abc123", "run-9")]
    )

    client.expire.assert_awaited_once_with(
        "subagent:stream:t-1:run-9", TASK_STREAM_RETENTION_SECONDS, lt=True
    )
    assert client.eval.await_args.args[1:] == (
        1, "subagent:stream:t-1:abc123", "run-9", TASK_STREAM_RETENTION_SECONDS,
    )
    assert moved == 1


# ---------------------------------------------------------------------------
# Write side: persist_collected_events and ArchiveBuffer
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_persist_reports_a_write_that_never_lands(monkeypatch) -> None:
    """Both attempts failing is reported, so callers keep the capture
    streams: after a failed write they are the lanes' only copy."""
    from src.server.services.runs import subagent_archive

    monkeypatch.setattr(
        subagent_archive,
        "replace_lane_provenance",
        AsyncMock(side_effect=RuntimeError("db down")),
    )
    monkeypatch.setattr(subagent_archive.asyncio, "sleep", AsyncMock())

    outcome = await subagent_archive.persist_collected_events(
        [{"event": "message_chunk", "data": {"agent": "task:abc"}}],
        "resp-1", "t-x", "ws",
    )

    assert outcome is LaneWrite.FAILED


@pytest.mark.asyncio
async def test_persist_reports_an_image_capture_that_raised(monkeypatch) -> None:
    """The lanes' sources land all the same, but the images they name went
    unrecorded, so the write is not the whole archive."""
    from src.server.services.runs import subagent_archive

    replace = AsyncMock(return_value=True)
    monkeypatch.setattr(subagent_archive, "replace_lane_provenance", replace)
    monkeypatch.setattr(
        subagent_archive, "_capture_lane_images", AsyncMock(side_effect=OSError("gone"))
    )

    outcome = await subagent_archive.persist_collected_events(
        [{"event": "message_chunk", "data": {"agent": "task:abc"}}],
        "resp-1", "t-x", "ws", sandbox=object(),
    )

    assert outcome is LaneWrite.PARTIAL
    replace.assert_awaited_once()


def _capture(task_id: str) -> RunCapture:
    return RunCapture(
        task_id,
        f"run-{task_id}",
        [{"event": "message_chunk", "data": {"agent": f"task:{task_id}"}}],
    )


@pytest.fixture
def archive(monkeypatch):
    """A buffer over a fake store: ``refuse`` names the tasks whose writes
    fail, ``partial`` those recorded short, ``unproven`` the runs the ledger
    will not mark. ``retired`` collects the runs whose streams were shortened."""
    from src.server.services.runs import subagent_archive

    state = SimpleNamespace(
        buf=ArchiveBuffer("resp-1", "t-x", "ws", "u", None),
        writes=[], retired=[], refuse=set(), partial=set(), unproven=set(),
        ledger_down=False, redis_down=False,
    )

    async def persist(events, *_args, **_kwargs):
        lane = events[0]["data"]["agent"].removeprefix("task:")
        state.writes.append(lane)
        if lane in state.refuse:
            return LaneWrite.FAILED
        return LaneWrite.PARTIAL if lane in state.partial else LaneWrite.WHOLE

    async def mark(thread_id, run_ids):
        if state.ledger_down:
            raise RuntimeError("pool closed")
        return [
            ArchivedRun(thread_id, r.removeprefix("run-"), r)
            for r in run_ids
            if r not in state.unproven
        ]

    async def retire(_client, runs):
        if state.redis_down:
            raise ConnectionError("redis down")
        state.retired += [run.task_id for run in runs]

    monkeypatch.setattr(subagent_archive, "persist_collected_events", persist)
    monkeypatch.setattr(subagent_archive, "mark_captures_archived", mark)
    monkeypatch.setattr(subagent_archive, "retire_archived_streams", retire)
    monkeypatch.setattr(subagent_archive, "get_cache_client", MagicMock)
    return state


@pytest.mark.asyncio
async def test_one_failing_run_holds_back_no_sibling(archive) -> None:
    """Each run is written on its own: the siblings of one that fails are
    retired and never sent again, and it rides the next flush."""
    archive.refuse = {"b"}
    for task_id in "abc":
        await archive.buf.add(_capture(task_id))

    await archive.buf.flush()
    assert archive.retired == ["a", "c"]

    archive.refuse = set()
    archive.writes.clear()
    await archive.buf.flush()

    assert archive.writes == ["b"]
    assert archive.retired == ["a", "c", "b"]
    assert archive.buf.unwritten == []


@pytest.mark.asyncio
async def test_a_batch_that_all_fails_does_not_stop_the_ones_behind_it(archive) -> None:
    archive.refuse = {f"bad{i}" for i in range(_WRITE_BATCH)}
    for i in range(_WRITE_BATCH):
        archive.buf.unwritten.append(_capture(f"bad{i}"))
    archive.buf.unwritten.append(_capture("good"))

    await archive.buf.flush()

    assert archive.retired == ["good"]


@pytest.mark.asyncio
async def test_a_large_fan_out_is_written_as_it_is_replayed(archive) -> None:
    """Runs that keep failing hold only themselves: no later arrival retries
    them, and the ones behind them land as they come."""
    archive.refuse = {f"bad{i}" for i in range(_WRITE_BATCH)}
    for i in range(_WRITE_BATCH):
        await archive.buf.add(_capture(f"bad{i}"))
    for i in range(3 * _WRITE_BATCH):
        await archive.buf.add(_capture(f"t{i}"))

    assert len(archive.retired) == 3 * _WRITE_BATCH
    assert len(archive.writes) == 4 * _WRITE_BATCH
    assert {c.task_id for c in archive.buf.unwritten} == archive.refuse


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["partial", "unproven"])
async def test_a_run_recorded_short_keeps_its_streams_and_is_not_retried(
    archive, why
) -> None:
    """An image that never reached storage, or no checkpoint of its own:
    writing it again on every sibling's settle would change nothing."""
    archive.partial, archive.unproven = (
        ({"a"}, set()) if why == "partial" else (set(), {"run-a"})
    )
    await archive.buf.add(_capture("a"))
    await archive.buf.add(_capture("b"))

    await archive.buf.flush()
    await archive.buf.flush()

    assert archive.retired == ["b"]
    assert archive.writes == ["a", "b"]


@pytest.mark.asyncio
async def test_a_ledger_that_cannot_be_asked_leaves_the_runs_for_the_next_flush(
    archive,
) -> None:
    archive.ledger_down = True
    await archive.buf.add(_capture("a"))
    await archive.buf.flush()
    assert archive.retired == []

    archive.ledger_down = False
    await archive.buf.flush()
    assert archive.retired == ["a"]


@pytest.mark.asyncio
async def test_a_failed_retirement_is_left_to_the_sweep(archive) -> None:
    archive.redis_down = True
    await archive.buf.add(_capture("a"))
    await archive.buf.flush()

    assert archive.buf.unwritten == []


@pytest.mark.asyncio
async def test_archive_buffer_with_nothing_to_write_skips_the_write(archive) -> None:
    await archive.buf.flush()

    assert archive.writes == []
