"""V1 per-subagent SSE reader — dies with the v1 lane (Phase 7).

Serves GET /threads/{tid}/tasks/{task_id} from ``subagent:stream:*`` keys.
The v2 mux (thread_stream_mux_v2) replaces this surface; new code must not
grow it.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, AsyncGenerator, Optional

from harness.agent.middleware.background_subagent.redis_stream import read_task_meta
from src.server.services.background_registry_store import BackgroundRegistryStore
from src.server.handlers.chat.run_stream_reader import _stream_from_redis_log
from src.server.services.history.task_streams import _is_stream_end_sentinel

# Same hard-coded logger name request_prep uses — existing log routing keys off it.
logger = logging.getLogger("src.server.handlers.chat_handler")

_SUBAGENT_STARTUP_TIMEOUT = 30.0
_SUBAGENT_STARTUP_POLL = 0.5


async def _wait_for_subagent_task(thread_id: str, task_id: str) -> Any:
    """Block until the per-task BackgroundTask exists locally, the task is
    known cross-worker, or timeout.

    Returns the local task object, or None when another worker owns the
    task (its Redis meta exists — no point polling this process's registry
    for 30s) or nothing ever appears. None-callers stream straight from
    Redis. The window only serves the true spawn race: GET arriving before
    the producer has registered anywhere.
    """
    registry_store = BackgroundRegistryStore.get_instance()
    # Wall-clock deadline: the two awaited reads per round are not free, and
    # summing only the sleeps let the bound overrun by however long they took.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _SUBAGENT_STARTUP_TIMEOUT
    while loop.time() < deadline:
        registry = await registry_store.get_registry(thread_id)
        if registry is not None:
            task = await registry.get_task_by_task_id(task_id)
            if task is not None:
                return task
        if await read_task_meta(thread_id, task_id) is not None:
            return None
        await asyncio.sleep(_SUBAGENT_STARTUP_POLL)
    return None


async def _subagent_writer_settled(thread_id: str, task_id: str) -> bool:
    """Cross-worker terminal predicate for a per-task stream consumer with
    no local live writer.

    Lock-first: the N(thread, task:id) advisory lock IS the liveness signal
    — held for the writer's whole life (kept even through a double-cancel
    with the inner handler still running), released on settle or worker
    death. Meta breaks the tie only when the probe is unavailable, because
    meta can lag or be lost while the lock is authoritative (a resume that
    re-locked but hasn't rewritten terminal meta yet; a spawn whose Redis
    publication failed). The producer's stream-end sentinel remains the
    canonical close signal; this predicate only ends sentinel-less streams.
    """
    from src.server.services.writer_guard import held_task_namespaces

    held = await held_task_namespaces(thread_id, [task_id])
    if held is not None:
        return task_id not in held
    meta = await read_task_meta(thread_id, task_id)
    return meta is None or meta.get("status") != "running"


async def stream_subagent_from_log(
    thread_id: str,
    task_id: str,
    last_event_id: Optional[int] = None,
) -> AsyncGenerator[str, None]:
    """SSE consumer for a single subagent's stream.

    Mirrors ``stream_from_log`` but adds:
    - Startup-window wait for the registry/task to exist.
    - ``sse_consumer_count`` increment/decrement so cleanup waits for live
      readers before DELing the stream key.
    - Terminal predicate that checks task completion (``task.completed`` or
      ``task.asyncio_task.done()``).
    - The producer's stream-end sentinel closes the stream unyielded.

    Without a local writer (peer worker under ``--workers>1``, evicted
    entry, inert placeholder) the stream is served straight from Redis and
    stays open while the cross-worker signals say the producer is alive —
    never assume terminal just because THIS process doesn't know the task.
    """
    task = await _wait_for_subagent_task(thread_id, task_id)
    stream_key = f"subagent:stream:{thread_id}:{task_id}"

    # A local entry counts as the writer only while its asyncio task is
    # mid-flight in THIS process. Anything else — no entry (peer worker,
    # evicted after settle), an inert placeholder (asyncio_task=None), or a
    # done outer task (a double-cancel can leave the shielded inner handler
    # still emitting) — must not be trusted for liveness: the namespace
    # lock is the truth.
    ato = task.asyncio_task if task is not None else None
    if ato is None or ato.done():

        async def _term_remote() -> bool:
            return await _subagent_writer_settled(thread_id, task_id)

        inner = _stream_from_redis_log(
            stream_key=stream_key,
            terminal_check=_term_remote,
            last_event_id=last_event_id,
        )
    else:
        async def on_attach() -> None:
            task.sse_consumer_count += 1

        async def on_detach() -> None:
            task.sse_consumer_count -= 1
            if task.sse_consumer_count <= 0:
                task.sse_drain_complete.set()

        async def terminal_check() -> bool:
            if task.completed:
                return True
            ato = task.asyncio_task
            return ato is not None and ato.done()

        inner = _stream_from_redis_log(
            stream_key=stream_key,
            terminal_check=terminal_check,
            last_event_id=last_event_id,
            on_attach=on_attach,
            on_detach=on_detach,
        )

    # Manage the inner generator explicitly so its ``finally`` block (which
    # runs ``on_detach`` and decrements ``sse_consumer_count``) fires the
    # moment we ``return`` on a sentinel — not whenever FastAPI gets around
    # to calling ``aclose`` on the outer generator. Tight ``sse_drain_complete``
    # waits race the GC otherwise.
    try:
        async for raw in inner:
            if _is_stream_end_sentinel(raw):
                return
            yield raw
    finally:
        await inner.aclose()