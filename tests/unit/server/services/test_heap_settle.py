"""A worker freezes what its turns leave alive only while idle, walks only what
is new, and every few hours frees what it froze that has died since."""

import asyncio
import gc
import weakref
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from src.server.services import heap_settle

HOUR = 3600.0
SMALL = ["collect", "freeze"]
FULL = ["unfreeze", "collect", "freeze"]


class _Cycle:
    def __init__(self) -> None:
        self.me = self


@asynccontextmanager
async def _worker():
    """The settle loop on a clock the test moves: ``later(hours, turns)`` lets
    that much pass and returns what the loop did, in order."""
    state = SimpleNamespace(now=0.0, live=False, calls=[])
    executor = SimpleNamespace(runs_started=0, has_live_runs=lambda: state.live)
    tasks = SimpleNamespace(has_live_tasks=lambda: False)
    clock = SimpleNamespace(monotonic=lambda: state.now, perf_counter=lambda: 0.0)

    def recorded(name):
        real = getattr(gc, name)

        def call():
            state.calls.append(name)
            return real()

        return call

    walks = ("unfreeze", "collect", "freeze", "get_freeze_count")
    fake_gc = SimpleNamespace(**{name: recorded(name) for name in walks})

    async def later(hours: float, turns: int = 0) -> list[str]:
        state.calls.clear()
        state.now += hours * HOUR
        executor.runs_started += turns
        for _ in range(5):
            await asyncio.sleep(0)
        return list(state.calls)

    state.later = later
    with (
        patch.object(heap_settle, "_CHECK_S", 0),
        patch.object(heap_settle, "time", clock),
        patch.object(heap_settle, "gc", fake_gc),
        patch.object(heap_settle.LocalRunExecutor, "get_instance", return_value=executor),
        patch.object(heap_settle.BackgroundRegistryStore, "get_instance", return_value=tasks),
    ):
        settle = asyncio.create_task(heap_settle.run())
        await asyncio.sleep(0)
        try:
            yield state
        finally:
            settle.cancel()
            await asyncio.gather(settle, return_exceptions=True)


@pytest.mark.asyncio
async def test_only_a_due_thaw_walks_the_whole_heap():
    """Walking it all stops the worker for about a second."""
    async with _worker() as worker:
        assert await worker.later(1) == []  # no turn ran
        assert await worker.later(0, turns=1) == SMALL
        assert await worker.later(0.1, turns=1) == []  # within the interval
        assert await worker.later(1) == SMALL
        assert await worker.later(4) == FULL  # due with no new turn
        assert await worker.later(1, turns=1) == SMALL


@pytest.mark.asyncio
async def test_a_cycle_that_dies_after_a_freeze_is_freed_at_the_next_thaw():
    held = _Cycle()
    dead = weakref.ref(held)
    async with _worker() as worker:
        await worker.later(1, turns=1)
        del held
        await worker.later(1, turns=1)
        assert dead() is not None
        await worker.later(5)
        assert dead() is None


@pytest.mark.asyncio
async def test_nothing_is_frozen_while_a_turn_runs():
    async with _worker() as worker:
        worker.live = True
        assert await worker.later(7, turns=1) == []
        worker.live = False
        assert await worker.later(0) == FULL


@pytest.mark.asyncio
async def test_a_turn_counts_as_live_from_admission_until_its_last_task_ends():
    """A turn sets up under its admission lock before its run registers, a
    run's finalize and a cancelled run's unwind go on after its status is
    terminal, as do an orphan collector and a stopped run's shielded finalize
    after its task ended, and a cancelled subagent's writer after it settled."""
    from src.server.services.background_registry_store import BackgroundRegistryStore
    from src.server.services.runs.executor import (
        LocalRunExecution,
        LocalRunExecutor,
        LocalRunStatus,
    )

    executor = LocalRunExecutor()
    admission = await executor.get_admission_lock("t")
    async with admission:
        assert executor.has_live_runs()
    assert not executor.has_live_runs()

    collecting = asyncio.create_task(asyncio.Event().wait())
    executor._track_orphan_collector("t", "r", collecting)
    assert executor.has_live_runs()
    collecting.cancel()
    await asyncio.gather(collecting, return_exceptions=True)
    await asyncio.sleep(0)
    assert not executor.has_live_runs()

    # A stopped run cancelled again mid-finalize: its task ends, the shielded
    # finalize goes on.
    done_finalizing = asyncio.Event()

    async def stopped_run():
        await executor._shielded(done_finalizing.wait())

    run = asyncio.create_task(stopped_run())
    await asyncio.sleep(0)
    run.cancel()
    await asyncio.gather(run, return_exceptions=True)
    assert executor.has_live_runs()
    done_finalizing.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert not executor.has_live_runs()

    release = asyncio.Event()
    finalizing = asyncio.create_task(release.wait())
    executor.executions[("t", "r")] = LocalRunExecution(
        thread_id="t", run_id="r", status=LocalRunStatus.COMPLETED,
        created_at=None, task=finalizing,
    )
    tasks = BackgroundRegistryStore()
    writer = SimpleNamespace(completed=True, live_writers=[finalizing])
    tasks._registries["t"] = SimpleNamespace(_tasks={"k": writer})
    assert executor.has_live_runs() and tasks.has_live_tasks()

    release.set()
    await finalizing
    writer.live_writers = []
    assert not executor.has_live_runs() and not tasks.has_live_tasks()
