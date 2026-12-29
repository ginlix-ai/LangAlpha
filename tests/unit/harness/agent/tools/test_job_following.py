"""A call's job is watched for its live progress from its launch to its end
in the call. One that outlives the call is handed over with its watch: the
thread's ledger, whose settle ends it, or the run's shelf, which ends it with
the job. Progress is shown, never waited for: a host that fails or hangs
never holds the call. Neutral placeholder data only.
"""

from __future__ import annotations

import asyncio
import dataclasses
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from harness.agent import host as host_mod
from harness.agent.host import JobAddress
from harness.agent.tools import command_handoff, job_following
from harness.agent.tools.bash import create_execute_bash_tool
from harness.agent.tools.code_execution import create_execute_code_tool
from harness.agent.tools.command_handoff import CommandCall, run_shelf
from harness.agent.tools.job_following import progress_address
from tests.unit.harness.agent.job_fakes import COMMAND_ID, outcome, tool_call
from tests.unit.harness.agent.tools.test_bash_tool import (
    _GET,
    _RECORD,
    COMPUTER,
    RUN,
    _backend,
    _main,
)

THREAD = "6a7c8021-0000-4000-8000-000000000001"
CONFIG = {
    "metadata": {"run_id": RUN},
    "configurable": {"thread_id": THREAD, "workspace_id": "ws-1", "user_id": "user-1"},
}
_SESSION = SimpleNamespace(computer_id=COMPUTER)


class _Progress:
    def __init__(self, *, hang: bool = False, fail: bool = False) -> None:
        self.calls: list[tuple[str, JobAddress]] = []
        self.kept: list[str] = []
        self.hang, self.fail = hang, fail

    async def watch(self, address):
        self.calls.append(("watch", address))
        await self._act()

    async def unwatch(self, address):
        self.calls.append(("unwatch", address))
        await self._act()

    async def keep(self, address):
        self.kept.append(address.command_id)

    async def _act(self):
        if self.fail:
            raise ConnectionError("redis down")
        if self.hang:
            await asyncio.sleep(60)

    def said(self) -> list[tuple[str, str]]:
        return [(what, address.command_id) for what, address in self.calls]


@pytest.fixture
def progress():
    before = host_mod.host()
    fake = _Progress()
    host_mod.install_host(dataclasses.replace(before, progress=fake, outputs=fake))
    yield fake
    host_mod.install_host(before)


def _launching(*outcomes):
    """A backend whose job launches as a real one does: ``on_launch`` first."""
    backend = _backend()
    queue = list(outcomes)

    async def start(command, *, context, **kw):
        out = queue.pop(0)
        await context.on_launch(out.ref)
        return out

    backend.start_bash_job = AsyncMock(side_effect=start)
    backend.start_code_job = AsyncMock(side_effect=start)
    return backend


@pytest.mark.asyncio
async def test_a_job_that_ends_in_the_call_is_watched_then_unwatched(progress):
    with patch(_GET, new=AsyncMock(return_value=None)):
        await _main(_launching(outcome())).ainvoke(tool_call("Bash", command="ls"), CONFIG)
    (watch, address), (unwatch, ended) = progress.calls
    assert (watch, unwatch) == ("watch", "unwatch")
    assert progress.kept == []
    assert address == ended == JobAddress(
        command_id=COMMAND_ID,
        computer_id=COMPUTER,
        job_ref=outcome().ref.to_dict(),
        thread_id=THREAD,
        workspace_id="ws-1",
        user_id="user-1",
        tool_call_id="call-1",
        agent="main",
        run_id=RUN,
    )


@pytest.mark.asyncio
async def test_a_job_handed_off_stays_watched_for_its_settle(progress):
    with patch(_RECORD, new=AsyncMock(return_value=None)):
        await _main(_launching(outcome(done=False, duration_s=300))).ainvoke(
            tool_call("Bash", command="python run.py"), CONFIG
        )
    assert progress.said() == [("watch", COMMAND_ID)]


@pytest.mark.asyncio
async def test_a_job_whose_row_was_not_written_is_unwatched_by_its_call(progress):
    with patch(_RECORD, new=AsyncMock(side_effect=RuntimeError("db down"))):
        await _main(_launching(outcome(done=False, duration_s=300))).ainvoke(
            tool_call("Bash", command="python run.py"), CONFIG
        )
    assert progress.said() == [("watch", COMMAND_ID), ("unwatch", COMMAND_ID)]


async def _cancelled_mid_write(*, commits: bool, backend: Any = None) -> None:
    """A turn cancelled while its job's row is written; the write then lands
    or not, and what follows the cancel has run."""
    writing, finish = asyncio.Event(), asyncio.Event()
    if backend is None:
        backend = _launching(outcome(done=False, duration_s=300))

    async def record_handoff(**kw):
        writing.set()
        await finish.wait()
        if not commits:
            raise RuntimeError("db down")

    with patch(_RECORD, new=record_handoff):
        call = asyncio.ensure_future(
            _main(backend).ainvoke(tool_call("Bash", command="python run.py"), CONFIG)
        )
        await asyncio.wait_for(writing.wait(), 5)
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        finish.set()
        await asyncio.gather(*command_handoff._after_cancel)


@pytest.mark.asyncio
async def test_a_row_written_after_a_cancel_keeps_its_job_watched(progress):
    """The ledger owns a job that keeps running: its settle ends the watch,
    not the call that was cancelled while writing its row. That call never
    answers, so its output is found by the call all the same."""
    await _cancelled_mid_write(commits=True)
    assert progress.said() == [("watch", COMMAND_ID)]
    assert progress.kept == [COMMAND_ID]


@pytest.mark.asyncio
async def test_a_row_not_written_after_a_cancel_unwatches_its_stopped_job_once(progress):
    await _cancelled_mid_write(commits=False)
    assert progress.said() == [("watch", COMMAND_ID), ("unwatch", COMMAND_ID)]
    assert progress.kept == [COMMAND_ID]


@pytest.mark.asyncio
async def test_a_call_cancelled_while_its_job_runs_keeps_its_output(progress):
    launched = asyncio.Event()

    async def start(command, *, context, **kw):
        await context.on_launch(outcome().ref)
        launched.set()
        await asyncio.sleep(60)

    backend = _backend()
    backend.start_bash_job = AsyncMock(side_effect=start)
    call = asyncio.ensure_future(
        _main(backend).ainvoke(tool_call("Bash", command="python run.py"), CONFIG)
    )
    await asyncio.wait_for(launched.wait(), 5)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    assert progress.said() == [("watch", COMMAND_ID), ("unwatch", COMMAND_ID)]
    assert progress.kept == [COMMAND_ID]


@pytest.mark.asyncio
@pytest.mark.parametrize("at", ["unwatch", "publish"])
async def test_a_call_cancelled_after_its_job_ended_keeps_its_output(progress, at):
    """Its command ran and printed, but the answer never got out."""
    reached = asyncio.Event()

    async def hang(*_a, **_kw):
        reached.set()
        await asyncio.sleep(60)

    if at == "unwatch":
        progress.unwatch = hang
    published = hang if at == "publish" else AsyncMock()
    with patch(_GET, new=AsyncMock(return_value=None)), patch.object(command_handoff, "_published", new=published):
        call = asyncio.ensure_future(
            _main(_launching(outcome())).ainvoke(tool_call("Bash", command="ls"), CONFIG)
        )
        await asyncio.wait_for(reached.wait(), 5)
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
    assert progress.kept == [COMMAND_ID]


@pytest.mark.asyncio
async def test_a_row_not_written_after_a_cancel_keeps_a_job_it_could_not_stop_watched(
    progress,
):
    """With no row and a stop that failed, the job may still run: its watch
    stays, for the follower's reaper to end once its computer says it ended."""
    backend = _launching(outcome(done=False, duration_s=300))
    backend.stop_job.side_effect = ConnectionError("machine away")
    await _cancelled_mid_write(commits=False, backend=backend)
    backend.stop_job.assert_awaited_once()
    assert progress.said() == [("watch", COMMAND_ID)]


@pytest.mark.asyncio
async def test_a_set_aside_job_stays_watched_and_its_result_names_it(progress):
    """A subagent's call set aside returns before its job ends: the result
    says so, for the app not to read it as the job's end, and the watch goes
    to the shelf."""
    tool = create_execute_bash_tool(
        _launching(replace(outcome(done=False), woken=True)), session=_SESSION
    )
    async with run_shelf() as shelf:
        msg = await tool.ainvoke(tool_call("Bash", command="python train.py"), CONFIG)
        assert progress.said() == [("watch", COMMAND_ID)]
        assert shelf.get(COMMAND_ID).progress is not None
    assert {k: msg.artifact[k] for k in ("mcp_trace", "command_id", "set_aside")} == {
        "mcp_trace": [],
        "command_id": COMMAND_ID,
        "set_aside": True,
    }


@pytest.mark.asyncio
async def test_a_set_aside_job_is_unwatched_by_the_call_that_ends_it(progress):
    tool = create_execute_bash_tool(
        _launching(replace(outcome(done=False), woken=True)), session=_SESSION
    )
    async with run_shelf():
        await tool.ainvoke(tool_call("Bash", command="python train.py"), CONFIG)
        assert progress.said() == [("watch", COMMAND_ID)]
        await tool.ainvoke(tool_call("Bash", call_id="call-2", stop=COMMAND_ID), CONFIG)
        assert progress.said() == [("watch", COMMAND_ID), ("unwatch", COMMAND_ID)]


@pytest.mark.asyncio
async def test_a_call_cancelled_after_it_ended_a_set_aside_job_keeps_its_output_and_publishes_it_once(
    progress,
):
    """The job ended and was published; the run's end must do neither again."""
    backend = _launching(replace(outcome(done=False), woken=True))
    tool = create_execute_bash_tool(backend, session=_SESSION)
    unwatching = asyncio.Event()

    async def hang(_address):
        unwatching.set()
        await asyncio.sleep(60)

    progress.unwatch = hang
    published = AsyncMock(side_effect=lambda result, _outbox, _call: result)
    with patch.object(command_handoff, "_published", new=published):
        async with run_shelf() as shelf:
            await tool.ainvoke(tool_call("Bash", command="python train.py"), CONFIG)
            published.reset_mock()
            ending = asyncio.ensure_future(
                tool.ainvoke(tool_call("Bash", call_id="call-2", stop=COMMAND_ID), CONFIG)
            )
            await asyncio.wait_for(unwatching.wait(), 5)
            ending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await ending
            assert shelf.get(COMMAND_ID) is None
    published.assert_awaited_once()
    backend.stop_job_with_trace.assert_awaited_once()
    assert progress.kept == [COMMAND_ID]


@pytest.mark.asyncio
async def test_the_runs_end_unwatches_what_is_still_set_aside(progress):
    tool = create_execute_bash_tool(
        _launching(replace(outcome(done=False), woken=True)), session=_SESSION
    )
    async with run_shelf():
        await tool.ainvoke(tool_call("Bash", command="python train.py"), CONFIG)
    assert progress.said() == [("watch", COMMAND_ID), ("unwatch", COMMAND_ID)]
    assert progress.kept == [COMMAND_ID]


@pytest.mark.asyncio
async def test_a_stop_that_fails_at_the_runs_end_keeps_the_job_watched(progress):
    """A job the run's end could not stop may still run: its watch stays,
    for the follower's reaper to end once its computer says it ended."""
    backend = _launching(replace(outcome(done=False), woken=True))
    backend.stop_job_with_trace.side_effect = ConnectionError("machine away")
    tool = create_execute_bash_tool(backend, session=_SESSION)
    async with run_shelf():
        await tool.ainvoke(tool_call("Bash", command="python train.py"), CONFIG)
    backend.stop_job_with_trace.assert_awaited_once()
    assert progress.said() == [("watch", COMMAND_ID)]


@pytest.mark.asyncio
@pytest.mark.parametrize("at", ["keep", "unfollow", "stop", "unwatch"])
async def test_a_cancel_anywhere_in_the_runs_end_still_stops_and_closes_the_job(progress, at):
    """Off the shelf nothing else would stop it, so a second cancel ends the
    wait for the run's end and not the end itself."""
    backend = _launching(replace(outcome(done=False), woken=True))
    tool = create_execute_bash_tool(backend, session=_SESSION)
    reached, go_on = asyncio.Event(), asyncio.Event()

    def held(real):
        async def step(*args, **kw):
            reached.set()
            await go_on.wait()
            return await real(*args, **kw)

        return step

    unfollow = command_handoff.unfollow
    if at == "stop":
        backend.stop_job_with_trace = AsyncMock(side_effect=held(backend.stop_job_with_trace))
    elif at == "unfollow":
        unfollow = held(unfollow)
    else:
        setattr(progress, at, held(getattr(progress, at)))

    async def run():
        async with run_shelf():
            await tool.ainvoke(tool_call("Bash", command="python train.py"), CONFIG)

    with patch.object(command_handoff, "unfollow", new=unfollow):
        task = asyncio.ensure_future(run())
        await asyncio.wait_for(reached.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        go_on.set()
        await asyncio.gather(*command_handoff._after_cancel)
    backend.stop_job_with_trace.assert_awaited_once()
    assert progress.kept == [COMMAND_ID]
    assert progress.said() == [("watch", COMMAND_ID), ("unwatch", COMMAND_ID)]


@pytest.mark.asyncio
@pytest.mark.parametrize("hang", [True, False])
async def test_a_host_that_hangs_or_fails_never_holds_the_call(progress, hang, monkeypatch):
    monkeypatch.setattr(job_following, "_TELL_TIMEOUT_S", 0.05)
    progress.hang, progress.fail = hang, not hang
    with patch(_GET, new=AsyncMock(return_value=None)):
        msg = await asyncio.wait_for(
            _main(_launching(outcome(output="ok"))).ainvoke(tool_call("Bash", command="ls"), CONFIG),
            5,
        )
    assert "ok" in msg.content
    assert [what for what, _ in progress.calls] == ["watch", "unwatch"]


@pytest.mark.asyncio
async def test_a_rerun_unwatches_the_run_before_it(progress):
    call = CommandCall("ExecuteCode", "print(1)", None, CONFIG, "call-1", _SESSION)
    first, second = outcome(command_id="bg-000000000001"), outcome(command_id="bg-000000000002")
    await call.progress.launched(first.ref)
    await call.progress.launched(second.ref)
    await call.progress.ended()
    assert progress.said() == [
        ("watch", "bg-000000000001"),
        ("unwatch", "bg-000000000001"),
        ("watch", "bg-000000000002"),
        ("unwatch", "bg-000000000002"),
    ]


@pytest.mark.asyncio
async def test_a_watch_handed_over_is_ended_by_its_keeper_alone(progress):
    call = CommandCall("Bash", "ls", None, CONFIG, "call-1", _SESSION)
    await call.progress.launched(outcome().ref)
    kept = call.progress.hand_over()
    await call.progress.ended()
    assert progress.said() == [("watch", COMMAND_ID)]
    await kept.ended()
    await kept.ended()
    assert progress.said() == [("watch", COMMAND_ID), ("unwatch", COMMAND_ID)]


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["Bash", "ExecuteCode"])
async def test_a_subagents_job_names_the_call_that_ran_it(progress, tool):
    backend = _launching(outcome())
    if tool == "Bash":
        made = create_execute_bash_tool(backend, session=_SESSION)
        call = tool_call("Bash", call_id="call-7", command="ls")
    else:
        made = create_execute_code_tool(backend, None, session=_SESSION)
        call = tool_call("ExecuteCode", call_id="call-7", code="print(1)")
    config = {**CONFIG, "configurable": {**CONFIG["configurable"], "checkpoint_ns": "task:t1"}}
    await made.ainvoke(call, config)
    (_, address), _ = progress.calls
    assert (address.tool_call_id, address.agent) == ("call-7", "task:t1")


def _address(configurable: dict[str, Any], computer: str | None = COMPUTER):
    call = CommandCall(
        "Bash", "ls", None, {"configurable": configurable}, "call-9",
        SimpleNamespace(computer_id=computer),
    )
    return progress_address(call, outcome().ref)


def test_a_subagents_job_is_addressed_to_its_task_lane():
    assert _address({"checkpoint_ns": "task:abc123|tools:x"}).agent == "task:abc123"
    assert _address({"checkpoint_ns": "tools:x"}).agent == "main"
    assert _address({}).agent == "main"


def test_a_call_with_no_computer_watches_nothing():
    assert _address({}, computer=None) is None
