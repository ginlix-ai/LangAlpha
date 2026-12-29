"""A run records the tools it used however it ends.

The run streams in one task and is settled by another, which never held the
streaming context, so each case drives the real executor and reads what its
finalize would write.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.services.background_registry_store import BackgroundRegistryStore
from src.server.services.runs import finalization
from src.server.services.runs.executor import LocalRunExecutor
from src.server.services.runs.finalization import FinalizeVerdict
from src.server.services.runs.sse_producer import RunSSEProducer
from src.utils.tracking.tool_usage import ToolUsageTracker, get_tool_tracker

EXECUTOR = "src.server.services.runs.executor"
SEARCH = "TavilySearchTool"
THREAD, RUN = "t-1", "r-1"


class _Graph:
    """Searches twice, waits to be let go, then ends as told."""

    checkpointer = None

    def __init__(self, fails: Exception | None) -> None:
        self.fails = fails
        self.searched = asyncio.Event()
        self.go = asyncio.Event()

    async def astream(self, *_a, **_k):
        for _ in range(2):
            get_tool_tracker().record_usage(SEARCH)
        self.searched.set()
        await self.go.wait()
        if self.fails:
            raise self.fails
        # An event the producer draws nothing from, so its time check runs.
        yield ((), "custom", {})


@pytest.fixture
def executor():
    with patch(f"{EXECUTOR}.is_intermediate_storage_enabled", return_value=False):
        made = LocalRunExecutor()
    with patch.object(BackgroundRegistryStore, "get_instance", return_value=BackgroundRegistryStore()), \
         patch("src.server.database.runs.lifecycle.get_run", AsyncMock(return_value=None)), \
         patch.object(finalization, "_delivered_steering_inputs", AsyncMock(return_value=[])), \
         patch.object(finalization, "_producer_record", AsyncMock(return_value=None)), \
         patch.object(made, "_apply_post_terminal_effects", AsyncMock()):
        yield made


async def _settled(
    executor: LocalRunExecutor,
    end: Callable,
    fails: Exception | None,
) -> list[tuple[str, dict | None]]:
    """The status and tool usage of every finalize the run made."""
    graph = _Graph(fails)
    producer = RunSSEProducer(
        thread_id=THREAD, run_id=RUN, tool_tracker=ToolUsageTracker(THREAD)
    )
    settled: list[tuple[str, dict | None]] = []

    async def cas(_key, _handle, outcome, **_k):
        assert get_tool_tracker() is None
        settled.append((outcome.status, outcome.tool_usage))
        return FinalizeVerdict(applied=True, status=outcome.status, bills_subagents=False)

    with patch.object(finalization, "drive_finalize_cas", cas):
        info = await executor.start_run(
            THREAD,
            RUN,
            producer.stream_workflow(graph, {}, {"configurable": {}}),
            metadata={
                "handler": producer,
                "workspace_id": "w-1",
                "user_id": "u-1",
                "recorded_as": "u-1",
                "run_handle": SimpleNamespace(run_id=RUN, guard=None),
            },
        )
        run = info.task
        await asyncio.wait_for(graph.searched.wait(), 5)
        await end(executor, graph, producer)
        await asyncio.wait_for(asyncio.gather(run, return_exceptions=True), 10)
    return settled


async def _finish(_executor, graph, _producer) -> None:
    graph.go.set()


async def _stop(executor, _graph, _producer) -> None:
    await executor.signal_cancel(THREAD, RUN)


async def _restart(executor, _graph, _producer) -> None:
    await executor.signal_cancel(THREAD, RUN, user_initiated=False, restart=True)


async def _time_out(_executor, graph, producer) -> None:
    producer.workflow_timeout = 1e-9
    graph.go.set()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "end, fails, status",
    [
        pytest.param(_finish, None, "completed", id="finished"),
        pytest.param(_stop, None, "cancelled", id="stopped"),
        pytest.param(_restart, None, "cancelled", id="cut_off_by_a_restart"),
        pytest.param(_finish, RuntimeError("model gone"), "error", id="failed"),
        pytest.param(_time_out, None, "error", id="reached_its_time_limit"),
    ],
)
async def test_a_run_settles_the_tools_it_used_once(executor, end, fails, status):
    assert await _settled(executor, end, fails) == [(status, {SEARCH: 2})]
