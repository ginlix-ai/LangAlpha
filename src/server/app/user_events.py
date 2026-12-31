"""User thread-lifecycle feed: ``GET /api/v1/users/me/thread-events`` (SSE).

One connection per tab (mounted at the authenticated shell) carrying every
thread's lifecycle for the user. Frame contract (thread-lifecycle v6 §2.2):

- ``snapshot`` on attach and whenever a 30s-paced DB reconcile finds change:
  the UNCAPPED live+interrupted set (absence there is proof), the unseen set
  capped at the newest 256 by run_seq (``unseen_truncated`` +
  ``oldest_included_unseen_seq`` tell the client where absence stops proving
  anything), and ``as_of_seq`` (max user-visible run_seq at read time — the
  client's guard against stale frames). Both sets are classified in SQL by
  ``get_thread_lifecycle_rows``; archived threads are absent by construction.
- ``thread_lifecycle`` for each forwarded Redis event (advisory hints — the
  client's seq-aware merge owns correctness), including ``cli_approval``
  (``approval_id``, ``status``) when what a computer's ``la`` asks the user to
  approve is written or changes; the snapshot's ``pending_approvals`` lists
  the ids still waiting; and ``vendor_terms`` (``vendors``) when a vendor's
  Terms of Service start or stop waiting on the user, with the snapshot's
  ``pending_vendor_terms`` listing the vendors still waiting; and
  ``vault_changed``, with the snapshot's ``vault_generation`` (a string that
  moves with every vault write, or null) moving when one was missed; and
  ``computer_health`` when a machine's helper reported why it cannot connect,
  or its crash count grew.

Redis is transport only: a runtime pub/sub failure abandons the subscription
and degrades to the 30s DB cadence with ≥30s-paced resubscribe attempts —
never a 1 Hz error loop.

An account that reaches shared workspaces also listens on its organization's
shared channel, passes on only the events of the workspaces it reaches at
that moment, and its snapshot carries their threads with its own seen cursor
(``services/shared_workspaces/feed.py``). An account that reaches none runs
exactly as before: one channel, the personal snapshot.

"Snapshot on attach" is best-effort, not guaranteed: a DB read that raises
degrades to a keepalive rather than killing the stream. The attach read has no
"next reconcile tick" of its own, but a failure leaves ``last_snapshot`` unset,
so the loop's post-subscribe read re-emits and the contract self-heals.
"""

import asyncio
import json
import logging
import time

from fastapi import APIRouter
from fastapi.responses import StreamingResponse

from src.server.database.conversation import get_thread_lifecycle_rows
from src.server.database.conversation.viewer_threads import shared_lifecycle_rows
from src.server.database.runs.running_work import count_running
from src.server.services import cli_approvals, vault_generation, vendor_terms
from src.server.services.membership import forget_shared_read
from src.server.services.shared_workspaces.feed import REACH_EVENT, SharedFeed
from src.server.contracts.thread_lifecycle import project_lifecycle
from src.server.ports.thread_lifecycle_feed import (
    LIFECYCLE_EVENT,
    subscribe_to_user_events,
    user_events_channel,
)
from src.server.ports.workspace_status_pubsub import subscribe_to_channels
from src.server.utils.api import CurrentUserId

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/users/me", tags=["Thread lifecycle"])

_SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "X-Accel-Buffering": "no",
    "Connection": "keep-alive",
}
_KEEPALIVE_S = 30.0
_RECONCILE_S = 30.0
_MAX_DURATION_S = 600.0
_UNSEEN_CAP = 256
_PING = ": ping\n\n"


async def _read_snapshot(user_id: str, shared: SharedFeed | None = None) -> dict:
    if shared is not None and shared.workspace_ids:
        rows, as_of_seq = await shared_lifecycle_rows(
            user_id, shared.workspace_ids, team_ids=shared.reach.team_ids, unseen_cap=_UNSEEN_CAP
        )
    else:
        rows, as_of_seq = await get_thread_lifecycle_rows(
            user_id, unseen_cap=_UNSEEN_CAP
        )
    live: list[dict] = []
    unseen: list[dict] = []
    for r in rows:
        fields = project_lifecycle(r)
        entry = {
            "thread_id": str(r["conversation_thread_id"]),
            "workspace_id": str(r["workspace_id"]),
            "run_id": fields["latest_run_id"],
            "run_seq": fields["latest_run_seq"],
            "status": fields["run_status"],
            "interrupt_reason": fields["interrupt_reason"],
            "last_seen_run_seq": fields["last_seen_run_seq"],
        }
        (live if r["branch"] == "live" else unseen).append(entry)

    # SQL already capped the unseen branch at _UNSEEN_CAP + 1, newest first;
    # re-sort because UNION ALL guarantees no ordering across the branches.
    unseen.sort(key=lambda e: e["run_seq"], reverse=True)
    truncated = len(unseen) > _UNSEEN_CAP
    if truncated:
        unseen = unseen[:_UNSEEN_CAP]
    return {
        "v": 1,
        "as_of_seq": as_of_seq,
        "unseen_truncated": truncated,
        # Absence of a terminal entry proves seen only at/above this cutoff;
        # 0 = the unseen set is complete, every absence proves.
        "oldest_included_unseen_seq": (
            unseen[-1]["run_seq"] if truncated else 0
        ),
        "live": live,
        "unseen": unseen,
        # What a computer's `la` waits on the user to approve, oldest first:
        # the backstop for a `cli_approval` event the transport dropped.
        "pending_approvals": await _pending_approvals(user_id),
        # The vendors whose terms the user is asked to accept, the backstop
        # for a dropped `vendor_terms` event.
        "pending_vendor_terms": await _pending_vendor_terms(user_id),
        # Where the user's vault stands: the backstop for a `vault_changed`
        # event published while this stream had no subscription.
        "vault_generation": await _vault_generation(user_id),
    }


async def _vault_generation(user_id: str) -> str | None:
    """One indexed read of the vault's rows; None when it fails."""
    value = await vault_generation.read(user_id)
    return None if value is vault_generation.UNKNOWN else str(value)


async def _pending_approvals(user_id: str) -> list[str]:
    try:
        return [approval.approval_id for approval in await cli_approvals.pending(user_id)]
    except Exception as exc:
        # The lifecycle sets stay worth sending without it.
        logger.warning("thread-feed approvals read failed (user=%s): %s", user_id, exc)
        return []


async def _pending_vendor_terms(user_id: str) -> list[str]:
    try:
        return [terms["vendor"] for terms in await vendor_terms.pending(user_id)]
    except Exception as exc:
        logger.warning("thread-feed vendor terms read failed (user=%s): %s", user_id, exc)
        return []


@router.get("/running-work")
async def running_work(x_user_id: CurrentUserId) -> dict[str, int]:
    """What a restart of this server would pause for the user: running turns,
    background subagent tasks, and commands on a computer of this machine's
    own, which stop with it. The desktop app shows it before an update."""
    return await count_running(x_user_id)


@router.get("/thread-events")
async def user_thread_events(x_user_id: CurrentUserId):
    """SSE feed of the user's thread lifecycle (see module docstring)."""
    user_id = x_user_id

    async def event_generator():
        started = time.monotonic()
        last_snapshot: str | None = None
        shared = await SharedFeed.open(user_id)

        async def snapshot_frame(force: bool = False) -> str | None:
            """The next frame to emit: a snapshot, None when unchanged, or a
            keepalive when the read failed.

            A failed read must never kill the stream — it leaves
            ``last_snapshot`` untouched, so the next reconcile tick re-emits.
            Nor is one read on a shared reach whose last read failed: it may
            hold what the account has lost since (``SharedFeed.fresh``).
            """
            nonlocal last_snapshot
            if shared is not None and not shared.fresh:
                return None
            try:
                frame = await (
                    _read_snapshot(user_id)
                    if shared is None
                    else _read_snapshot(user_id, shared)
                )
            except Exception as exc:
                logger.warning(
                    "thread-feed snapshot read failed (user=%s): %s",
                    user_id,
                    exc,
                )
                return _PING
            encoded = json.dumps(frame, sort_keys=True, default=str)
            if not force and encoded == last_snapshot:
                return None
            last_snapshot = encoded
            return f"event: snapshot\ndata: {json.dumps(frame, default=str)}\n\n"

        def lifecycle_frame(payload: dict) -> str:
            return f"event: {LIFECYCLE_EVENT}\ndata: {json.dumps(payload)}\n\n"

        async def rebound() -> bool:
            """Whether the connection listens to another organization's
            channel from now on, and must attach again.

            None at open is not for good: the account may join an
            organization while the tab stays open, or its account may have
            been unreadable just then. Asked at each reconcile and on the
            account's own reach event, so the connection takes up its
            organization's channel without waiting to be reopened. A feed
            whose account moved to another organization is replaced by one
            for that organization."""
            nonlocal shared
            if shared is None:
                shared = await SharedFeed.open(user_id)
                return shared is not None
            moved = shared.moved_on()
            if moved is None:
                return False
            shared = moved
            return True

        async def reconcile_frames(*, attaching: bool = False):
            """The reach read again before the snapshot that uses it, and
            what it lost said once."""
            if shared is not None:
                for lost in await shared.reconcile(attaching=attaching):
                    yield lifecycle_frame(lost)
            event = await snapshot_frame()
            if event:
                yield event

        def subscribe():
            if shared is None:
                return subscribe_to_user_events(user_id)
            return subscribe_to_channels(
                user_events_channel(user_id), shared.channel
            )

        async def message_frames(payload: dict):
            if shared is None:
                yield lifecycle_frame(payload)
                return
            if payload.get("channel") != shared.channel:
                data = payload.get("data") or {}
                if data.get("type") == REACH_EVENT:
                    forget_shared_read()
                    for lost in await shared.reconcile():
                        yield lifecycle_frame(lost)
                yield lifecycle_frame(data)
                return
            for frame in await shared.on_event(payload.get("data") or {}):
                yield lifecycle_frame(frame)

        yield await snapshot_frame(force=True)

        while time.monotonic() - started < _MAX_DURATION_S:
            subscription_broke = False
            resubscribe = False
            async with subscribe() as wait:
                if wait is not None:
                    # Gapless attach: a publish between the snapshot read and
                    # the SUBSCRIBE would otherwise be lost, one that changed
                    # what the account reaches included, so re-read both.
                    forget_shared_read()
                    async for event in reconcile_frames(attaching=True):
                        yield event
                    # Nor does the first event make do with that read's answer.
                    forget_shared_read()
                    next_reconcile = time.monotonic() + _RECONCILE_S
                    while time.monotonic() - started < _MAX_DURATION_S:
                        timeout = min(
                            _KEEPALIVE_S,
                            max(0.5, next_reconcile - time.monotonic()),
                        )
                        kind, payload = await wait(timeout)
                        # Reconcile BEFORE the message fast-path: sustained
                        # sub-timeout arrivals (parallel subagent settles)
                        # would otherwise starve the 30s backstop — the very
                        # guarantee the outbox's no-dead-letter stance leans on.
                        ask_reach = False
                        if kind != "error" and time.monotonic() >= next_reconcile:
                            next_reconcile = time.monotonic() + _RECONCILE_S
                            ask_reach = True
                            async for event in reconcile_frames():
                                yield event
                        if kind == "message":
                            if shared is None and payload.get("type") == REACH_EVENT:
                                forget_shared_read()
                                ask_reach = True
                            async for event in message_frames(payload):
                                yield event
                        # With a feed, the reads above have already said
                        # whether the account moved; without one, only a
                        # reconcile or its reach event asks.
                        if (ask_reach or shared is not None) and await rebound():
                            # Attach again, to the organization's channel
                            # this connection now listens to.
                            resubscribe = True
                            break
                        if kind == "message":
                            continue
                        if kind == "error":
                            # Broken pub/sub connection: abandon it — the DB
                            # cadence below owns liveness until resubscribe.
                            subscription_broke = True
                            break
                        # Quiet interval: keepalive.
                        yield _PING
                    if resubscribe:
                        continue
                    if not subscription_broke:
                        break  # duration cap reached while subscribed

            # No subscription (Redis disabled / subscribe failed / broke):
            # one DB-paced cycle, then retry the subscribe — attempts are
            # thereby paced at the reconcile interval, never a tight loop.
            remaining = _MAX_DURATION_S - (time.monotonic() - started)
            if remaining <= 0:
                break
            await asyncio.sleep(min(_RECONCILE_S, remaining))
            await rebound()
            async for event in reconcile_frames():
                yield event
            yield _PING

        yield "event: timeout\ndata: {}\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers=_SSE_HEADERS,
    )
