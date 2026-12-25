"""What a replay's build is timed as: whether it projected turns again, and
that the browser is asked to report its open only where metrics are exported."""

from __future__ import annotations

import dataclasses
import json
from unittest.mock import AsyncMock, patch

import pytest

from src.observability import otel, tracing
from tests.unit.server.services.history.replay_builders import (
    THREAD,
    ThreadHistory,
    _mock_reader,
    _slice_store,
    thread_rows,
)
from tests.unit.server.services.history.test_replay_store import (
    _plain,
    _rows,
    _seal_evidence,
    _turns,
)

pytestmark = pytest.mark.asyncio


class _Histogram:
    def __init__(self) -> None:
        self.labels: list[dict] = []

    def record(self, value: float, attrs: dict) -> None:
        assert value >= 0
        self.labels.append(attrs)


@pytest.fixture
def builds(monkeypatch) -> _Histogram:
    histogram = _Histogram()
    monkeypatch.setattr(tracing, "replay_build_duration_ms", histogram)
    return histogram


@pytest.fixture
def store(monkeypatch):
    store = _slice_store(monkeypatch)
    _seal_evidence(monkeypatch)
    _mock_reader(
        monkeypatch,
        ThreadHistory(thread_id=THREAD, turns=_turns([_plain(0), _plain(1)])),
    )
    monkeypatch.setattr(
        "src.server.services.history.snapshot.build_thread_snapshot",
        AsyncMock(return_value=None),
    )
    return store


async def _replay(client, rows=None, **params) -> tuple[int, dict]:
    """The response's status and its ``replay_done`` payload."""
    if rows is None:
        rows = dataclasses.replace(thread_rows(*_rows(2)), owner_id="test-user-123")
    with patch(
        "src.server.app.threads.messaging.get_replay_thread_data",
        new=AsyncMock(return_value=rows),
    ):
        resp = await client.get(f"/api/v1/threads/{THREAD}/messages/replay", params=params)
    _, _, tail = resp.text.partition("event: replay_done\ndata: ")
    return resp.status_code, json.loads(tail) if tail else {}


async def test_a_build_says_whether_it_projected_turns_again(
    builds, store, threads_client
):
    await _replay(threads_client, limit=20)
    await _replay(threads_client, limit=20)
    # As a deploy that changed the projection leaves one turn, beside another
    # that never stored its lines: the stale one names the build.
    store.turns["resp-0"]["lines_key"] = "an older deploy's"
    store.turns["resp-1"]["lines"] = None
    await _replay(threads_client, limit=20)

    assert [b["rebuild"] for b in builds.labels] == ["unstored", "none", "stale"]


async def test_a_thread_replayed_as_stubs_is_not_one_served_from_its_stored_lines(
    builds, store, threads_client
):
    rows = dataclasses.replace(thread_rows(*_rows(2)), owner_id="test-user-123")
    rows.thread["latest_checkpoint_id"] = None
    await _replay(threads_client, rows, limit=20)

    assert [b["rebuild"] for b in builds.labels] == ["unstored"]


async def test_a_build_is_labelled_by_the_page_asked_for(builds, store, threads_client):
    await _replay(threads_client, limit=20)
    await _replay(threads_client, limit=20, before_turn=1)
    await _replay(threads_client)

    assert [(b["source"], b["page"]) for b in builds.labels] == [
        ("private", "newest"),
        ("private", "older"),
        ("private", "whole"),
    ]


async def test_a_refused_replay_is_not_a_build(builds, store, threads_client):
    with patch(
        "src.server.app.threads.messaging.get_replay_thread_data",
        new=AsyncMock(return_value=None),
    ):
        resp = await threads_client.get(f"/api/v1/threads/{THREAD}/messages/replay")

    assert resp.status_code == 404
    assert builds.labels == []


async def test_the_browser_is_asked_for_its_timing_only_with_metrics_on(
    monkeypatch, builds, store, threads_client
):
    monkeypatch.delenv("OTEL_SDK_DISABLED", raising=False)
    monkeypatch.setattr(otel, "_meter_provider", None)
    _, off = await _replay(threads_client, limit=20)
    monkeypatch.setattr(otel, "_meter_provider", object())
    _, on = await _replay(threads_client, limit=20)
    _, older = await _replay(threads_client, limit=20, before_turn=1)

    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    _, disabled = await _replay(threads_client, limit=20)

    assert "rebuild" not in off
    assert "rebuild" not in disabled
    assert on["rebuild"] == "none"
    assert "rebuild" not in older
