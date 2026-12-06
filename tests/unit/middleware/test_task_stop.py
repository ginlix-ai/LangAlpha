"""The main agent's Task stop and its follow-ups: a stop goes through the
server's stop for the agent and says what came of it, every stopped task
resumes, an update is sent as Send now, and each action is refused for an
argument it requires."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from langchain_core.messages import ToolMessage

from ptc_agent.agent.middleware.background_subagent.middleware import (
    BackgroundSubagentMiddleware,
)
from ptc_agent.agent.middleware.background_subagent.registry import (
    BackgroundTaskRegistry,
)
from ptc_agent.agent.middleware.background_subagent.task import (
    WORKFLOW_SUBAGENT_TYPE,
    BackgroundTask,
    missing_task_argument,
)

class _Request(SimpleNamespace):
    def override(self, **changes) -> "_Request":
        return _Request(**{**vars(self), **changes})


def _request(args: dict) -> _Request:
    return _Request(
        tool_call={"name": "Task", "id": "tc-1", "args": args},
        runtime=SimpleNamespace(
            config={"configurable": {"thread_id": "thread-x"}, "metadata": {"run_id": "run-1"}}
        ),
    )


async def _handler(_request) -> ToolMessage:
    return ToolMessage(content="ran the tool", tool_call_id="tc-1", name="Task")


class _Owner:
    def __init__(self, grant: bool) -> None:
        self.grant = grant
        self.acquired: list[str] = []

    async def acquire_task_ns(self, task_id: str) -> bool:
        self.acquired.append(task_id)
        return self.grant

    async def release_task_ns(self, task_id: str) -> None:
        pass


def _middleware(owner=None) -> BackgroundSubagentMiddleware:
    return BackgroundSubagentMiddleware(
        registry=BackgroundTaskRegistry(thread_id=""),
        enabled=True,
        subagent_types={"general-purpose"},
        namespace_owner=owner,
    )


def _seed(mw, **fields) -> BackgroundTask:
    task = BackgroundTask(
        tool_call_id="tc-orig",
        task_id="abc123",
        description="d",
        prompt="p",
        subagent_type="general-purpose",
        agent_id="general-purpose:x",
        **fields,
    )
    mw.registry._tasks["tc-orig"] = task
    mw.registry._task_id_to_tool_call_id["abc123"] = "tc-orig"
    return task


async def _stop(mw, outcome=None, *, side_effect=None):
    stop = AsyncMock(return_value=outcome, side_effect=side_effect)
    mw.registry.run_ledger = SimpleNamespace(stop_task_for_agent=stop)
    result = await mw.awrap_tool_call(
        _request({"action": "stop", "task_id": "Task-abc123"}), _handler
    )
    return result, stop


_RESUME_HINT = (
    ' It does not report back. Its prior work is preserved: Task(action="resume", '
    'task_id="abc123", prompt="...") continues it with new instructions.'
)


@pytest.mark.asyncio
async def test_a_stop_goes_through_the_servers_stop_and_says_it_stopped():
    mw = _middleware()
    _seed(mw)

    result, stop = await _stop(mw, "stopped")

    stop.assert_awaited_once_with("abc123", wait=True)
    assert result.status != "error"
    assert result.content == "Stopped **Task-abc123**." + _RESUME_HINT


@pytest.mark.asyncio
async def test_a_stop_still_winding_down_says_so():
    mw = _middleware()
    _seed(mw)

    result, _ = await _stop(mw, "stopping")

    assert result.content == (
        "Stopping **Task-abc123**; it is still winding down." + _RESUME_HINT
    )


@pytest.mark.asyncio
async def test_a_stop_waits_for_this_workers_writer_to_let_go():
    """Its end is the stop's, and a resume right after would otherwise find
    it still live and refuse; the ledger is left unwaited."""
    mw = _middleware()
    writer = asyncio.create_task(asyncio.sleep(0.05))
    _seed(mw, asyncio_task=writer)

    result, stop = await _stop(mw, "stopping")

    stop.assert_awaited_once_with("abc123", wait=False)
    assert writer.done()
    assert result.content.startswith("Stopped **Task-abc123**.")


@pytest.mark.asyncio
async def test_a_stopped_workflow_run_is_not_offered_a_resume():
    mw = _middleware()
    _seed(mw).subagent_type = WORKFLOW_SUBAGENT_TYPE

    result, _ = await _stop(mw, "stopped")

    assert result.content == "Stopped **Task-abc123**. It does not report back."


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("outcome", "ended"),
    [("already_finished", "already finished"), ("already_stopped", "was already stopped")],
)
async def test_a_stop_of_a_task_that_ended_is_refused(outcome, ended):
    mw = _middleware()
    _seed(mw, terminal_status="completed")

    result, _ = await _stop(mw, outcome)

    assert result.status == "error"
    assert result.content == (
        f"Error: Task-abc123 {ended}, so there is nothing to stop. "
        'TaskOutput(task_id="abc123") has what it left.'
    )


@pytest.mark.asyncio
async def test_a_stop_of_a_task_this_thread_does_not_have_is_refused():
    """No registry entry and no checkpoint: another thread's id, or a typo,
    never reaches the server's stop."""
    mw = _middleware()

    result, stop = await _stop(mw, "stopped")

    stop.assert_not_awaited()
    assert result.status == "error"
    assert result.content == (
        "Error: Task-abc123 not found in this thread. Check the task_id; "
        "ThreadStatus lists this thread's tasks."
    )


@pytest.mark.asyncio
async def test_a_stop_the_ledger_has_no_task_for_is_refused_as_not_found():
    mw = _middleware()
    _seed(mw)

    result, _ = await _stop(mw, "not_found")

    assert result.status == "error"
    assert "not found in this thread" in result.content


@pytest.mark.asyncio
async def test_a_stop_of_a_task_that_never_started_is_refused_locally():
    mw = _middleware()
    _seed(mw).mark_never_started("no room")

    result, stop = await _stop(mw, "stopped")

    stop.assert_not_awaited()
    assert result.status == "error"
    assert result.content == (
        "Error: Task-abc123 never started (no room), so there is nothing to stop."
    )


@pytest.mark.asyncio
async def test_a_stop_with_no_run_ledger_cannot_stop():
    mw = _middleware()
    _seed(mw)

    result = await mw.awrap_tool_call(
        _request({"action": "stop", "task_id": "abc123"}), _handler
    )

    assert result.status == "error"
    assert result.content == "Error: could not stop Task-abc123 just now. Try again."


@pytest.mark.asyncio
async def test_a_stop_that_fails_says_to_try_again():
    mw = _middleware()
    _seed(mw)

    result, _ = await _stop(mw, side_effect=RuntimeError("ledger down"))

    assert result.status == "error"
    assert result.content == "Error: could not stop Task-abc123 just now. Try again."
    assert "ledger down" not in result.content


@pytest.mark.asyncio
async def test_a_task_the_user_stopped_resumes():
    """Every stop leaves its checkpoint to resume: the resume gets past the
    task's own state to the namespace fence, which here says a writer still
    holds it."""
    owner = _Owner(grant=False)
    mw = _middleware(owner)
    _seed(mw).mark_cancelled()

    result = await mw.awrap_tool_call(
        _request({"action": "resume", "task_id": "abc123", "prompt": "go on"}), _handler
    )

    assert owner.acquired == ["abc123"]
    assert "its writer is live elsewhere" in result.content


@pytest.mark.asyncio
async def test_an_update_is_sent_as_send_now():
    mw = _middleware()
    _seed(mw, task_run_id="run-t")
    admit = AsyncMock(return_value={"state": "accepted", "input_id": "in-1"})
    mw.registry.report_inbox = SimpleNamespace(admit_task=admit)

    result = await mw.awrap_tool_call(
        _request({"action": "update", "task_id": "abc123", "prompt": "check X"}), _handler
    )

    assert result.status != "error"
    assert admit.await_args.kwargs["send_now"] is True
    assert admit.await_args.kwargs["sender"] == "agent"


@pytest.mark.parametrize(
    ("action", "description", "prompt", "error"),
    [
        ("init", None, "p", 'Error: description is required for "init".'),
        ("init", "d", None, 'Error: prompt is required for "init".'),
        ("update", None, "", 'Error: prompt is required for "update".'),
        ("resume", None, None, 'Error: prompt is required for "resume".'),
        ("update", None, "p", None),
        ("resume", None, "p", None),
        ("stop", None, None, None),
    ],
)
def test_each_action_requires_its_own_arguments(action, description, prompt, error):
    assert missing_task_argument(action, description, prompt) == error


@pytest.mark.asyncio
async def test_an_unknown_action_is_left_to_the_tools_schema():
    mw = _middleware()
    handler = AsyncMock()

    await mw.awrap_tool_call(_request({"action": "cancel", "task_id": "abc123"}), handler)

    handler.assert_awaited_once()
    assert mw.registry._tasks == {}


@pytest.mark.asyncio
async def test_a_missing_argument_is_refused_before_anything_runs():
    mw = _middleware()
    handler = AsyncMock()

    result = await mw.awrap_tool_call(_request({"prompt": "p"}), handler)

    handler.assert_not_awaited()
    assert result.status == "error"
    assert result.content == 'Error: description is required for "init".'
    assert mw.registry._tasks == {}
