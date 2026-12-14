"""A turn that ends while its chat is open hears whether the chat draws it on
its ``run_end``, read off the row the finalize just stamped, so the live view
and a reload take one verdict: the one ``_silence`` wrote and a replay's
``user_message`` reads back (``drew_nothing``)."""

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langchain_core.messages import ToolMessage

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

        assert await finalization.settled_run("r-1") == ({}, None)
