"""Shared workspace and computer SSE status streams.

One loop keeps cancellation, fallback, and busy-spin protections consistent
between both routes.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from contextlib import AbstractAsyncContextManager
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    Optional,
)

from src.server.database.computer import owns_start_claim
from src.server.database.pool import DATABASE_UNAVAILABLE

logger = logging.getLogger(__name__)

SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "X-Accel-Buffering": "no",
    "Connection": "keep-alive",
}
EVENTS_KEEPALIVE_S = 30.0
EVENTS_MAX_DURATION_S = 600.0
EVENTS_TERMINAL = {"running", "error", "deleted"}

# None means the subject row is gone.
ReadStatusFn = Callable[[], Awaitable[Optional[str]]]
# Frame callback accepts status, sandbox_state=None, error=None, stage=None and
# start_failure=None and runtime_progress=None.
FrameFn = Callable[..., str]
SubscribeFn = Callable[[], AbstractAsyncContextManager[Any]]
SubscriptionKeyFn = Callable[[], object]


def sse_status_event(
    subject: Dict[str, Optional[str]],
    status: str,
    sandbox_state: Optional[str] = None,
    error: Optional[str] = None,
    stage: Optional[str] = None,
    start_failure: Optional[Dict[str, Any]] = None,
    runtime_progress: dict | None = None,
) -> str:
    """subject carries ids only, never status."""
    data: Dict[str, Any] = {**subject, "status": status}
    if sandbox_state:
        data["sandbox_state"] = sandbox_state
    if error:
        data["error"] = error
    if stage:
        data["stage"] = stage
    if runtime_progress:
        data["runtime_progress"] = runtime_progress
    if start_failure:
        data["start_failure"] = start_failure
    return f"event: status\ndata: {json.dumps(data)}\n\n"


async def status_event_stream(
    *,
    initial_status: str,
    read_status: ReadStatusFn,
    subscribe: SubscribeFn,
    frame: FrameFn,
    subscription_key: SubscriptionKeyFn | None = None,
) -> AsyncIterator[str]:
    """Fall back to keepalive-paced DB polling when Redis fails so no sidecar poller is needed."""
    started = time.monotonic()
    last_read = started
    last_status = initial_status
    last_sandbox_state: str | None = None
    last_stage: str | None = None

    async def reconcile(hint: dict | None = None) -> tuple[str | None, bool]:
        nonlocal last_status, last_read
        failure = hint.get("error") if hint and hint.get("status") == "error" else None
        if not isinstance(failure, str) or not failure:
            failure = None
        delay = 0.25
        while True:
            last_read = time.monotonic()
            try:
                status = await read_status()
                if status is None:
                    return None, True
                # A failed start usually releases to stopped. If cleanup failed
                # too, only the still-current claim can end a starting stream.
                current = status in {"stopped", "creating", "error"}
                if failure and hint and status == "starting":
                    claim = hint.get("start_claim_id")
                    cid = hint.get("computer_id")
                    if claim and cid:
                        current = await owns_start_claim(cid, claim)
                break
            except (*DATABASE_UNAVAILABLE, OSError):
                # The hint is the only copy of the display reason. Keep it
                # through a transient read outage without trusting stale errors.
                if (
                    not failure
                    or time.monotonic() - started + delay >= EVENTS_MAX_DURATION_S
                ):
                    raise
                logger.warning(
                    "Retrying status read after start failure", exc_info=True
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, EVENTS_KEEPALIVE_S)
        if (
            failure
            and hint
            and current
            and (not subscription_key or subscription_key() == subscribed_key)
        ):
            recorded = hint.get("start_failure")
            return frame(
                "error",
                error=failure,
                start_failure=recorded if isinstance(recorded, dict) else None,
            ), True
        if status == last_status:
            return None, False
        last_status = status
        return frame(last_status), last_status in EVENTS_TERMINAL

    yield frame(last_status)
    if last_status in EVENTS_TERMINAL:
        return

    while time.monotonic() - started < EVENTS_MAX_DURATION_S:
        subscription_broke = False
        subscription_changed = False
        subscribed_key = subscription_key() if subscription_key else None
        async with subscribe() as wait_for_notify:
            if wait_for_notify is not None:
                # Re-read after SUBSCRIBE to catch publishes between the initial read and subscription.
                event, close = await reconcile()
                if event:
                    yield event
                if close:
                    return
                if subscription_key and subscription_key() != subscribed_key:
                    continue

                while time.monotonic() - started < EVENTS_MAX_DURATION_S:
                    kind, payload = await wait_for_notify(EVENTS_KEEPALIVE_S)
                    if kind == "error":
                        # Broken waits return immediately; abandon them to avoid busy-spinning DB reads.
                        subscription_broke = True
                        break
                    if payload is None:
                        # Reconcile on keepalive to recover missed publishes.
                        event, close = await reconcile()
                        if event:
                            yield event
                        if close:
                            return
                        yield ": ping\n\n"
                        continue
                    progress = payload.get("runtime_progress")
                    if isinstance(progress, dict) and last_status == "starting":
                        yield frame(last_status, runtime_progress=progress)
                        # Progress never changes state. Avoid a DB read per tick,
                        # but still reconcile periodically if a terminal hint is lost.
                        if time.monotonic() - last_read < EVENTS_KEEPALIVE_S:
                            continue
                    # Sub-state hints are not persisted; forward them for the slow-restore spinner
                    # even when a background warm owns the start.
                    sandbox_state = payload.get("sandbox_state")
                    hinted = payload.get("status")
                    # Use the payload status: starting may publish before commit while DB says stopped.
                    # Pairing archived with stopped loses the spinner, and reconciliation has no hint.
                    event_status = hinted if isinstance(hinted, str) else last_status
                    if (
                        sandbox_state
                        and sandbox_state != last_sandbox_state
                        and event_status not in EVENTS_TERMINAL
                    ):
                        # Only reconcile owns terminal transitions; guard the status actually emitted.
                        last_sandbox_state = sandbox_state
                        yield frame(event_status, sandbox_state=sandbox_state)
                    # Build steps of a new sandbox, the same kind of unpersisted hint.
                    stage = payload.get("stage")
                    if (
                        isinstance(stage, str)
                        and stage
                        and stage != last_stage
                        and event_status not in EVENTS_TERMINAL
                    ):
                        last_stage = stage
                        yield frame(event_status, stage=stage)
                    # Confirm hints in DB: they may precede commit, be spurious, or name a sibling;
                    # trusting a terminal hint would close the stream incorrectly.
                    if not hinted:
                        continue
                    event, close = await reconcile(payload)
                    if event:
                        yield event
                    if close:
                        return
                    if subscription_key and subscription_key() != subscribed_key:
                        subscription_changed = True
                        break
                if subscription_changed:
                    continue
                if not subscription_broke:
                    break

        # Pace DB fallback and resubscribe attempts at keepalive intervals to avoid a tight loop.
        remaining = EVENTS_MAX_DURATION_S - (time.monotonic() - started)
        if remaining <= 0:
            break
        await asyncio.sleep(min(EVENTS_KEEPALIVE_S, remaining))
        event, close = await reconcile()
        if event:
            yield event
        if close:
            return
        yield ": ping\n\n"

    yield "event: timeout\ndata: {}\n\n"
