"""Freezing what a worker's turns leave behind for good, once it is idle.

Startup freezes what importing the app left. A worker's turns then load much
more that never dies: modules imported on first use (hundreds for one model
SDK), pydantic schemas built the first time a model is used, caches. A worker
some hours old carries 200k to 300k such objects, and every full collection
walks them all while the event loop is stopped, which is most of each pause.
Freezing takes them out of the collector.

Only while no run's task, computer wait or subagent writer is still going on
this worker: a frozen object is never examined again, so a live turn's
reference cycles frozen with the rest would outlive it. A turn still being
set up before its run registers can be caught; it then counts as a turn run
since, so the next thaw frees what it left. Idle, the collect before the
freeze frees the last turns' garbage. Rarer code paths keep loading for hours,
so it freezes again after more turns, at most once per interval, walking only
what is new since the last freeze.

Some of what is frozen still dies later, such as the session of a computer
that was restarted, and what dies inside a reference cycle is not freed while
frozen, nor are the connections it holds. So every few hours a freeze thaws
everything first. That collect walks the whole heap, about a second in which
the worker serves nothing, which is why the others do not.
"""

from __future__ import annotations

import asyncio
import gc
import logging
import random
import time

from src.server.services.background_registry_store import BackgroundRegistryStore
from src.server.services.runs.executor import LocalRunExecutor

logger = logging.getLogger(__name__)

_CHECK_S = 60.0
_INTERVAL_S = 1800.0
_THAW_S = 6 * 3600.0


async def run() -> None:
    """Freeze at the first idle check after turns ran, then at most once per
    ``_INTERVAL_S`` after more did; thaw first once per ``_THAW_S``, turns or not."""
    executor = LocalRunExecutor.get_instance()
    tasks = BackgroundRegistryStore.get_instance()
    frozen_at_runs = executor.runs_started
    frozen_at = float("-inf")
    thawed_at = time.monotonic()  # startup has just collected the whole heap
    # Workers start together, and their thaws must not stop them all at once.
    await asyncio.sleep(random.uniform(0, _CHECK_S))
    while True:
        await asyncio.sleep(_CHECK_S)
        now = time.monotonic()
        thaw = now - thawed_at >= _THAW_S
        if not thaw and (
            executor.runs_started == frozen_at_runs or now - frozen_at < _INTERVAL_S
        ):
            continue
        # The check and the freeze run with no await between them, so no
        # turn can start in between.
        if executor.has_live_runs() or tasks.has_live_tasks():
            continue
        started = time.perf_counter()
        if thaw:
            gc.unfreeze()
            thawed_at = now
        found = gc.collect()
        gc.freeze()
        frozen_at_runs, frozen_at = executor.runs_started, now
        # No count of what is frozen: taking it walks it all again.
        logger.info(
            f"Froze the idle heap out of the GC{' after a full thaw' if thaw else ''}: "
            f"collected {found} dead objects "
            f"in {(time.perf_counter() - started) * 1000:.0f} ms, after {frozen_at_runs} turns"
        )
