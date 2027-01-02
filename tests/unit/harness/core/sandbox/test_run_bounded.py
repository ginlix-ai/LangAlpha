"""A command run to its end or its limit: one that outlives either its limit or
its caller is stopped, never left running."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from harness.core.sandbox import execution
from harness.core.sandbox.drive_mount import NO_DRIVE
from harness.core.sandbox.livefs_mount import CallContext

REF = SimpleNamespace(job_id="bg-1")
THREAD = "0d3e3a48-010c-4d26-96c5-25fd63fa4a26"


@pytest.fixture
def stopped(monkeypatch):
    stop = AsyncMock(return_value=True)
    monkeypatch.setattr(execution, "stop_job", stop)
    return stop


def _starts(monkeypatch, end):
    async def start_bash_job(sandbox, command, *, wait_s, context):
        await context.on_launch(REF)
        return await end()

    monkeypatch.setattr(execution, "start_bash_job", start_bash_job)


async def _run():
    sandbox = SimpleNamespace(drive=NO_DRIVE, call_filer=AsyncMock())
    return await execution.run_bounded(sandbox, "python3 a.py", limit_s=5, workspace_id="ws-1", thread_id=THREAD), sandbox


@pytest.mark.asyncio
async def test_one_still_running_at_its_limit_is_stopped(monkeypatch, stopped):
    async def end():
        return execution._jobs.Running(execution._jobs.JobHandle(REF, datetime.now(UTC)))

    _starts(monkeypatch, end)
    assert (await _run())[0] == execution.BoundedRun(None, "", cut=True)
    stopped.assert_awaited_once()


@pytest.mark.asyncio
async def test_one_whose_caller_is_cancelled_is_stopped(monkeypatch, stopped):
    _starts(monkeypatch, lambda: asyncio.sleep(30))
    task = asyncio.create_task(_run())
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stopped.await_args.args[1] is REF


@pytest.mark.asyncio
async def test_a_cancel_while_one_is_being_stopped_still_stops_it(monkeypatch):
    done = asyncio.Event()

    async def stop(*_, **__):
        await asyncio.sleep(0.02)
        done.set()

    async def end():
        return execution._jobs.Running(execution._jobs.JobHandle(REF, datetime.now(UTC)))

    monkeypatch.setattr(execution, "stop_job", stop)
    _starts(monkeypatch, end)
    task = asyncio.create_task(_run())
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.wait_for(done.wait(), 1)


@pytest.mark.asyncio
async def test_it_is_filed_for_its_thread_and_saves_in_that_threads_folder(monkeypatch, stopped):
    """Unfiled, a paid data call it makes is charged to whichever thread the
    fallback picks; under the full id, its folder is one no prune removes."""
    ran = []

    async def start_bash_job(sandbox, command, *, wait_s, context):
        ran.append(context)
        return execution._jobs.Ended(execution._jobs.JobHandle(REF, datetime.now(UTC)), 0, "seen")

    monkeypatch.setattr(execution, "start_bash_job", start_bash_job)
    result, sandbox = await _run()
    assert result == execution.BoundedRun(0, "seen")
    (call_id, caller), _ = sandbox.call_filer.await_args
    assert caller == CallContext(workspace_id="ws-1", thread_id=THREAD)
    assert (ran[0].call_id, ran[0].thread_id) == (call_id, "0d3e3a48")
