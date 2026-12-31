"""Per-computer code admission shared across workers.

Threads and subagents share tier vCPUs; Redis ZSET slots avoid holding a
Postgres pool connection for each minutes-long run. Fail open on admission
errors so Redis loss costs the concurrency bound, not the turn.
"""

from __future__ import annotations

import asyncio
import bisect
import contextlib
import contextvars
import os
import random
import time
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from typing import Any

import structlog

from harness.agent.tools.command_handoff import HANDOFF_WAIT_S
from harness.config.core import tier_size

logger = structlog.get_logger(__name__)

# A tier the machine's provider does not size (a row from another colour, a
# tier since removed) gets the safest bound: overserialization beats
# oversubscription.
DEFAULT_CODE_SLOTS = 1

# How often a worker looks for free slots while it has runs queued: one Redis
# round trip a look for all of them. It does not back off with their wait,
# since a freed slot stands idle until a look finds it.
# Jitter prevents workers from repeatedly colliding after a release.
_QUEUE_LOOK_S = 0.1

# How long looks may fail before a queued run goes ahead without a slot. The
# looks come so often that one always meets a restart of Redis, and going ahead
# at the first failure would start every queued run at once.
_LOOKS_LOST_S = 5.0

# A slot is held for the call's wait, which is at most HANDOFF_WAIT_S across
# all three start_code_job launches (a run and two auto-install reruns, each
# waiting only what is left), plus each launch's transport slack and the
# installs between them.
_EXECUTE_ATTEMPTS = 3
_EXECUTE_TRANSPORT_SLACK_S = 30
# One auto-install: its exec is retried for up to 120 s, and the attempt in
# flight then may run its own 60 s (``mcp_setup._install_package``).
_INSTALL_BOUND_S = 180
_REAP_MARGIN_S = 60

# Process-local state gates logging and wakes queued runs only, never admission truth.
_fail_open_logged = False
# This worker's queued runs, longest wait first, and the task that looks for them.
_queued: list[_Queued] = []
_looker: asyncio.Task[None] | None = None


@dataclass(eq=False)
class _Queued:
    """One run waiting for a slot in ``key`` to look free."""

    key: str
    limit: int
    since: float
    free: asyncio.Future[None]


def code_run_key(computer_id: str) -> str:
    return f"sandbox:code_run:{computer_id}"


def code_slots_for_tier(tier: str | None, resource_tiers: Mapping[str, Any] | None) -> int:
    """One slot per vCPU of the tier as the machine's provider sizes it.

    Read off the preset rather than the name, since a name does not fix a size:
    Large went from 4 vCPU to 2 while keeping its id.
    """
    preset = tier_size((tier or "").strip().lower(), resource_tiers or {})
    cpu = getattr(preset, "cpu", None)
    return cpu if isinstance(cpu, int) and cpu >= 1 else DEFAULT_CODE_SLOTS


def code_run_tiers_of(session: Any) -> Mapping[str, Any] | None:
    """The tiers of the provider the session's machine runs on, as code runs
    are admitted by them; None when unknown."""
    sandbox = getattr(getattr(session, "config", None), "sandbox", None)
    try:
        return sandbox.settings_for(sandbox.provider).code_run_tiers()
    except (AttributeError, ValueError):
        return None


def reap_horizon_seconds() -> int:
    """Exceed the longest live hold or reaping admits runs beyond the limit.

    CODE_RUN_SLOT_TTL overrides the horizon for tests.
    """
    override = os.getenv("CODE_RUN_SLOT_TTL")
    if override:
        return int(override)
    return (
        HANDOFF_WAIT_S
        + _EXECUTE_ATTEMPTS * _EXECUTE_TRANSPORT_SLACK_S
        + (_EXECUTE_ATTEMPTS - 1) * _INSTALL_BOUND_S
        + _REAP_MARGIN_S
    )


def queue_timeout_seconds() -> int:
    """Wait through one holder's wait but not a leaked slot; CODE_RUN_QUEUE_TIMEOUT is for tests."""
    override = os.getenv("CODE_RUN_QUEUE_TIMEOUT")
    if override:
        return int(override)
    return HANDOFF_WAIT_S + _EXECUTE_TRANSPORT_SLACK_S


def _log_fail_open_once(reason: str, **fields: Any) -> None:
    global _fail_open_logged
    if _fail_open_logged:
        return
    _fail_open_logged = True
    logger.warning(
        "Per-computer code-run admission is running unbounded", reason=reason, **fields
    )


def _redis_client() -> Any | None:
    try:
        from src.utils.cache.redis_cache import get_cache_client

        cache = get_cache_client()
    except Exception as exc:  # cache layer absent (CLI / OSS embedding)
        _log_fail_open_once(f"cache client unavailable: {exc}")
        return None
    if not cache.enabled or not cache.client:
        _log_fail_open_once("redis cache disabled or not connected")
        return None
    return cache.client


async def _look(client: Any, stale_after: int) -> None:
    """Wake this worker's queued runs as slots look free, as many as are free
    and the longest wait first, until none is queued. Once looks have failed
    for ``_LOOKS_LOST_S`` every queued run gets the look's own error."""
    from src.utils.cache.slot_guard import slots_held

    lost_at: float | None = None
    while _queued:
        await asyncio.sleep(random.uniform(_QUEUE_LOOK_S / 2, _QUEUE_LOOK_S))
        keys = list({run.key for run in _queued})
        try:
            held = dict(zip(keys, await slots_held(client, keys, stale_after=stale_after)))
        except Exception as exc:
            now = time.monotonic()
            lost_at = now if lost_at is None else lost_at
            if now - lost_at >= _LOOKS_LOST_S:
                for run in _queued:
                    if not run.free.done():
                        run.free.set_exception(exc)
            continue
        lost_at = None
        for run in _queued:
            # A run queued since the look waits for the next one.
            if held.get(run.key, run.limit) < run.limit and not run.free.done():
                run.free.set_result(None)
                held[run.key] += 1


async def _until_slot_looks_free(
    client: Any, key: str, *, limit: int, stale_after: int, since: float, deadline: float
) -> None:
    """Return once a slot looks free for this run or the deadline passes."""
    global _looker
    loop = asyncio.get_running_loop()
    run = _Queued(key, limit, since, loop.create_future())
    # By its first wait, so a run another worker beat to a slot keeps its place.
    bisect.insort(_queued, run, key=lambda r: r.since)
    if _looker is None or _looker.done():
        # In a context of its own: it outlives the turn that happens to start it.
        _looker = loop.create_task(
            _look(client, stale_after), name="code-slot-looks", context=contextvars.Context()
        )
    try:
        await asyncio.wait([run.free], timeout=deadline - time.monotonic())
        if run.free.done():
            run.free.result()
    finally:
        _queued.remove(run)


async def _queue_for_slot(
    client: Any, key: str, *, limit: int, stale_after: int, queue_timeout: int
) -> str | None:
    from src.utils.cache.slot_guard import acquire_slot_member

    deadline = time.monotonic() + queue_timeout
    queued_at: float | None = None

    while True:
        try:
            if queued_at is not None:
                await _until_slot_looks_free(
                    client,
                    key,
                    limit=limit,
                    stale_after=stale_after,
                    since=queued_at,
                    deadline=deadline,
                )
            admitted = await acquire_slot_member(
                client, key, limit=limit, stale_after=stale_after
            )
        except Exception as exc:
            _log_fail_open_once(f"redis error: {exc}", key=key)
            return None

        if admitted.allowed:
            if queued_at is not None:
                logger.info(
                    "Code run admitted after queueing",
                    key=key,
                    limit=limit,
                    waited_s=round(time.monotonic() - queued_at, 2),
                )
            return admitted.slot_id

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            logger.warning(
                "Code-run slot wait expired, running unbounded",
                key=key,
                limit=limit,
                holders=admitted.current,
            )
            return None

        if queued_at is None:
            queued_at = time.monotonic()
            logger.info(
                "Code run queued for a slot",
                key=key,
                limit=limit,
                holders=admitted.current,
            )


@contextlib.asynccontextmanager
async def code_run_slot(
    computer_id: str | None,
    *,
    tier: str | None = None,
    resource_tiers: Mapping[str, Any] | None = None,
) -> AsyncIterator[str | None]:
    if not computer_id:
        yield None
        return

    client = _redis_client()
    if client is None:
        yield None
        return

    key = code_run_key(computer_id)
    slot_id = await _queue_for_slot(
        client,
        key,
        limit=code_slots_for_tier(tier, resource_tiers),
        stale_after=reap_horizon_seconds(),
        queue_timeout=queue_timeout_seconds(),
    )
    try:
        yield slot_id
    finally:
        if slot_id:
            from src.utils.cache.slot_guard import release_slot_member

            try:
                await release_slot_member(client, key, slot_id)
            except Exception as exc:
                # Reaping covers leaks; release failure must not replace a successful code result.
                logger.warning(
                    "Code-run slot release failed", key=key, error=str(exc)
                )
