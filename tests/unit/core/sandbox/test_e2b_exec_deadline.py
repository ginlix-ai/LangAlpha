"""An E2B exec that runs past its timeout raises the SDK's TimeoutException.

The SDK bounds a command's event stream with a deadline that cancels the task
that opened the stream, and only a task waiting on the handle reads that
cancel as the timeout. The fake's ``commands.run`` opens its stream the same
way, so a run whose caller opened it would see a bare cancel instead.
"""

from __future__ import annotations

import asyncio

import pytest
from e2b import TimeoutException

from harness.core.sandbox.providers._e2b_stream import run_capped
from harness.core.sandbox.providers.e2b_runtime import E2BRuntime
from tests.unit.core.sandbox.fake_e2b_sandbox import (
    command_sandbox,
    data_event,
    e2b_client,
    end_event,
)


@pytest.mark.asyncio
async def test_a_command_past_its_timeout_raises_the_timeout_not_a_cancel():
    async def script(_):
        yield data_event("stdout", b"partial")
        await asyncio.Event().wait()

    runtime = E2BRuntime(
        e2b_client(), "sbx-1", sandbox=command_sandbox(script), window_s=3600, max_timeout_s=3600
    )

    with pytest.raises(TimeoutException):
        await runtime.exec("sleep 60", timeout=0.2)
    # The caller's task carries no cancel request out of it.
    current = asyncio.current_task()
    assert current is not None and current.cancelling() == 0


@pytest.fixture
def kills(monkeypatch):
    """The handle's ``kill`` calls, which still run the real one."""
    from e2b.sandbox_async.commands.command_handle import AsyncCommandHandle

    calls: list[int] = []
    real = AsyncCommandHandle.kill

    async def counted(self):
        calls.append(self.pid)
        return await real(self)

    monkeypatch.setattr(AsyncCommandHandle, "kill", counted)
    return calls


def _runtime(script) -> E2BRuntime:
    return E2BRuntime(
        e2b_client(), "sbx-1", sandbox=command_sandbox(script), window_s=3600, max_timeout_s=3600
    )


async def _never_ends(_):
    yield data_event("stdout", b"partial")
    await asyncio.Event().wait()


@pytest.mark.asyncio
async def test_a_command_past_its_timeout_is_killed_once(kills):
    with pytest.raises(TimeoutException):
        await _runtime(_never_ends).exec("sleep 60", timeout=0.2)
    assert kills == [7]


@pytest.mark.asyncio
async def test_a_cancelled_exec_kills_its_command_once(kills):
    runtime = _runtime(_never_ends)
    task = asyncio.ensure_future(runtime.exec("sleep 60", timeout=30))
    while not runtime._sandbox.commands.handle:
        await asyncio.sleep(0)
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert kills == [7]


@pytest.mark.asyncio
async def test_a_command_cut_at_the_cap_is_killed_once(kills):
    async def script(_):
        yield data_event("stdout", b"x" * 1000)
        await asyncio.Event().wait()

    result = await run_capped(command_sandbox(script), "yes", timeout=30, cap=64)
    assert result.stdout_truncated
    assert kills == [7]


@pytest.mark.asyncio
async def test_a_cancel_landing_as_the_cap_is_reached_still_kills_the_command(
    kills, monkeypatch
):
    """The caller is cancelled after the cap was reached but before the cap's
    kill was sent: the cleanup sends it."""
    from types import SimpleNamespace

    from harness.core.sandbox.providers import _e2b_stream

    real_wait = asyncio.wait

    async def wait_then_cancelled(fs, **kwargs):
        result = await real_wait(fs, **kwargs)
        if kwargs.get("return_when") == asyncio.FIRST_COMPLETED:
            task = asyncio.current_task()
            assert task is not None
            task.cancel()
            await asyncio.sleep(0)
        return result

    monkeypatch.setattr(
        _e2b_stream, "asyncio", SimpleNamespace(**{**vars(asyncio), "wait": wait_then_cancelled})
    )

    async def script(_):
        yield data_event("stdout", b"x" * 1000)
        await asyncio.Event().wait()

    with pytest.raises(asyncio.CancelledError):
        await run_capped(command_sandbox(script), "yes", timeout=30, cap=64)
    assert kills == [7]


@pytest.mark.asyncio
async def test_a_command_that_ended_is_not_killed(kills):
    async def script(_):
        yield data_event("stdout", b"done")
        yield end_event(0)

    result = await _runtime(script).exec("echo done", timeout=30)
    assert result.exit_code == 0
    assert kills == []
