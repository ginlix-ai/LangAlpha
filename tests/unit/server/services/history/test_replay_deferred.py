"""A settled task's transcript leaves the replay, and reads back unchanged."""

from unittest.mock import AsyncMock, patch

import pytest

from src.server.services.history.replay import deferred
from src.server.services.history.replay.borrowed import PagePart, ThreadPage
from src.server.services.history.replay.lines import line_of


def _card(task_id: str, status: str | None):
    payload = {"task_id": task_id, "action": "init"}
    if status:
        payload["status"] = status
    return line_of(
        {"event": "artifact", "data": {"artifact_type": "task", "turn_index": 0, "payload": payload}}
    )


def _frame(event: str, agent: str = "task:t1", turn: int = 0, **data):
    return line_of(
        {"event": event, "data": {"agent": agent, "thread_id": "th", "turn_index": turn, "response_id": f"r{turn}", **data}}
    )


def _text(content: str, **kwargs):
    return _frame("message_chunk", role="assistant", content_type="text", content=content, **kwargs)


def _run(turn: int = 0, agent: str = "task:t1", closing: str = "Done."):
    return [
        _frame("user_message", agent, turn, content="brief"),
        _text("Looking.", agent=agent, turn=turn),
        _frame("tool_calls", agent, turn, tool_calls=[{"id": f"c{turn}a"}, {"id": f"c{turn}b"}]),
        _frame("tool_call_result", agent, turn, tool_call_id=f"c{turn}a", content="rows"),
        _text(closing, agent=agent, turn=turn),
    ]


def _page(*lines) -> ThreadPage:
    return ThreadPage(
        parts=[PagePart("th", "u", list(lines))], first_turn_index=0, has_more=False, source="checkpoint"
    )


def _lanes(lines):
    return [(line.event, line.item()["data"].get("agent")) for line in lines]


def test_a_settled_tasks_transcript_is_one_frame_with_what_its_row_shows():
    main = _text("Answer.", agent="main")
    out = deferred.defer_task_frames(_page(_card("t1", "completed"), *_run(), main))
    assert [line.event for line in out] == ["artifact", "task_frames_omitted", "message_chunk"]
    assert out[1].item()["data"] == {
        "agent": "task:t1",
        "thread_id": "th",
        "turn_index": 0,
        "response_id": "r0",
        "frame_count": 5,
        "tool_call_count": 2,
        "closing_text": "Done.",
    }
    assert out[2] is main


def test_an_instruction_the_run_answered_drops_the_prose_before_it():
    steered = [_text("Draft."), _frame("steering_delivered", content="shorter"), _text("Final.")]
    out = deferred.defer_task_frames(_page(_card("t1", "completed"), *steered))
    assert out[1].item()["data"]["closing_text"] == "Final."


def test_what_the_thread_itself_reads_stays():
    kept = [
        _frame("provenance", sources=[]),
        _frame("context_window", action="token_usage", input_tokens=1),
        _frame("workflow_lifecycle", phase="run_completed"),
    ]
    out = deferred.defer_task_frames(
        _page(_card("t1", "completed"), *_run(), _frame("context_window", action="summarize"), *kept)
    )
    assert [line.event for line in out] == ["artifact", "task_frames_omitted", *(k.event for k in kept)]


@pytest.mark.parametrize("status", ["in_progress", None])
def test_a_task_not_known_settled_keeps_its_frames(status):
    page = _page(_card("t1", status), *_run())
    before = list(page.parts[0].lines)
    assert deferred.defer_task_frames(page) == before


def test_each_turn_and_task_gets_a_frame_of_its_own():
    out = deferred.defer_task_frames(
        _page(
            _card("t1", "completed"),
            _card("t2", "in_progress"),
            *_run(0, closing="First."),
            *_run(0, agent="task:t2"),
            *_run(3, closing="Second."),
        )
    )
    omitted = [line.item()["data"] for line in out if line.event == "task_frames_omitted"]
    assert [(d["turn_index"], d["closing_text"]) for d in omitted] == [(0, "First."), (3, "Second.")]
    assert sum(agent == "task:t2" for _, agent in _lanes(out)) == 5


@pytest.mark.asyncio
async def test_the_frames_read_back_are_exactly_the_ones_left_out():
    lines = [_card("t1", "completed"), *_run(0), _frame("provenance", turn=1), *_run(1), *_run(1, agent="task:t2")]
    with patch.object(deferred, "read_thread_page", new=AsyncMock(return_value=_page(*lines))) as read, patch.object(
        ThreadPage, "finish", new=AsyncMock()
    ):
        items = await deferred.read_task_frames("rows", "u", "t1", 1)
    read.assert_awaited_once_with("rows", "u", before_turn=2, limit=1)
    assert items == [line.item() for line in _run(1)]
    stood_in = [
        line.item()["data"]["frame_count"]
        for line in deferred.defer_task_frames(_page(*lines))
        if line.event == "task_frames_omitted"
    ]
    assert stood_in[1] == len(items)
