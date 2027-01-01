"""Redis keys and stored names of the Chief of Staff's hand-offs to an analyst.

One home for every report-back key so a typo in a raw f-string can't silently
break the cross-coroutine coordination. Pure functions over the standard library, so it
is safe to import from any layer without cycles.
"""

from __future__ import annotations

import json

# The ORIGIN_* names are the origin record's kind and the fields naming the
# thread that handed the work off and its workspace; ORIGIN_THREAD_META is
# the run metadata key (and chat request field) naming the thread a dispatched
# run reports back to. State an earlier build left under the retired Flash
# agent's names is renamed to these at startup (``retired_names``).
WATCH_PREFIX = "handoff_watch:"
RB_RUN_PREFIX = "handoff_rb_run:"
RB_DONE_PREFIX = "handoff_rb_done:"
USER_PENDING_PREFIX = "handoff_user_pending:"
ORIGIN_KIND = "home"
ORIGIN_THREAD_FIELD = "home_thread_id"
ORIGIN_WORKSPACE_FIELD = "home_workspace_id"
ORIGIN_THREAD_META = "origin_home_thread_id"

# Every build serving this Redis reads and claims under these keys, and two of
# them settle a race exactly one side may win, so their spelling changes only
# when no earlier build is serving.
ORIGIN_PREFIX = "ptc_origin:"
RB_TOMBSTONE_PREFIX = "ptc_rb_tombstone:"
RB_RESOLVED_PREFIX = "ptc_rb_resolved:"

# The analyst's thread and workspace as the origin record and a hook outbox
# payload name them, and the run metadata key (and chat request field) naming
# the analyst whose report a summary run consumes. Records and rows from before
# this release hold only the EARLIER_* spelling, and the build before this one
# reads only that, so every writer stamps both and every reader takes either.
# The earlier write may go once no build before this one is serving. The
# earlier reads end apart: an origin record's when its 24 hour TTL has passed
# since that build stopped; an outbox payload's when no row that build wrote is
# still open, which a report parked for an unreachable computer can hold for a
# week; run metadata's never, since it is not rewritten and past runs are read
# (``classify_origin``, ``carried_pair``, ``thread_output``).
ANALYST_THREAD_FIELD = "analyst_thread_id"
ANALYST_WORKSPACE_FIELD = "analyst_workspace_id"
REPORT_BACK_META = "report_back_analyst_thread_id"
EARLIER_ANALYST_THREAD_FIELD = "ptc_thread_id"
EARLIER_ANALYST_WORKSPACE_FIELD = "ptc_workspace_id"
EARLIER_REPORT_BACK_META = "report_back_ptc_thread_id"


def analyst_thread_of(record: dict) -> str | None:
    """The analyst's thread an origin record or outbox payload names."""
    return record.get(ANALYST_THREAD_FIELD) or record.get(EARLIER_ANALYST_THREAD_FIELD)


def analyst_workspace_of(record: dict) -> str | None:
    """The analyst's workspace an origin record names."""
    return record.get(ANALYST_WORKSPACE_FIELD) or record.get(
        EARLIER_ANALYST_WORKSPACE_FIELD
    )


def report_back_thread_of(run_meta: dict) -> str | None:
    """The analyst whose report a run consumes, as its metadata names it."""
    return run_meta.get(REPORT_BACK_META) or run_meta.get(EARLIER_REPORT_BACK_META)


def report_back_meta(analyst_thread_id: str) -> dict:
    """The run metadata naming the analyst a summary run consumes, under both
    spellings (see ``REPORT_BACK_META``)."""
    return {
        REPORT_BACK_META: analyst_thread_id,
        EARLIER_REPORT_BACK_META: analyst_thread_id,
    }


def decode(value) -> str:
    """Normalize a Redis reply that may arrive as bytes."""
    return value.decode() if isinstance(value, (bytes, bytearray)) else value


def json_dict(raw) -> dict | None:
    """A raw Redis JSON value as a dict, or None for a missing or malformed one."""
    if raw is None:
        return None
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def watch_key(dispatcher_thread_id: str) -> str:
    """Redis SET of analyst thread ids dispatched from this thread, pending report-back."""
    return f"{WATCH_PREFIX}{dispatcher_thread_id}"


def rb_run_key(dispatcher_thread_id: str, analyst_thread_id: str) -> str:
    """Redis key holding the report-back run_id for one (dispatcher, analyst) pair."""
    return f"{RB_RUN_PREFIX}{dispatcher_thread_id}:{analyst_thread_id}"


def rb_done_key(dispatcher_thread_id: str) -> str:
    """Redis LIST of recently drained report-back run ids, newest first (bounded + TTL'd)."""
    return f"{RB_DONE_PREFIX}{dispatcher_thread_id}"


def user_pending_key(user_id: str) -> str:
    """Per-user SET of pending dispatched analyst thread ids, gating the per-user cap."""
    return f"{USER_PENDING_PREFIX}{user_id}"


def origin_key(analyst_thread_id: str) -> str:
    """Dispatch origin metadata (dispatching thread, user, workspaces, report_back flag) for an analyst's thread."""
    return f"{ORIGIN_PREFIX}{analyst_thread_id}"


def teardown_tombstone_key(analyst_thread_id: str) -> str:
    """Records a teardown fenced out by a provisional (uncommitted) dispatch
    generation, so that generation's rollback honors it instead of resurrecting
    the already-torn-down predecessor."""
    return f"{RB_TOMBSTONE_PREFIX}{analyst_thread_id}"


def rb_resolved_key(analyst_thread_id: str) -> str:
    """Redis SET of dispatch generations resolved as phantom (never admitted,
    fence honored no further): the admission marker write refuses these, so
    resolution vs late admission is a race exactly one side can win."""
    return f"{RB_RESOLVED_PREFIX}{analyst_thread_id}"


# The run configurable key naming the workspace a bot of reach ``all`` hands
# work to: set by the turn runner on a bot's own conversation, read by
# ``delegate_to_analyst`` when a hand-off names no workspace and no thread.
BOT_HANDS_TO_CONFIG_KEY = "bot_hands_to"

THREAD_WAKE_PREFIX = "thread:wake:"


def thread_wake_key(thread_id: str) -> str:
    """Pub/sub channel an in-session client subscribes to for report-back wake nudges."""
    return f"{THREAD_WAKE_PREFIX}{thread_id}"


def thread_wake_pattern() -> str:
    """Glob for the one per-worker PSUBSCRIBE that feeds every open watch."""
    return f"{THREAD_WAKE_PREFIX}*"


def parse_thread_wake_key(channel: str) -> str | None:
    """Thread id a wake channel addresses, or None when it is not one.

    Pattern-subscribing puts routing in this function's hands: under
    per-channel SUBSCRIBE, delivering one thread's wake to another viewer was
    structurally impossible, and now it is one parser bug away. So the match
    is exact and the remainder is returned verbatim — callers route by string
    equality against the id the subscriber attached with, which is byte-for-byte
    what the publisher built the channel from.
    """
    if not channel.startswith(THREAD_WAKE_PREFIX):
        return None
    return channel[len(THREAD_WAKE_PREFIX) :] or None


# TTL for report-back Redis state (run pointers, watch SET, queue); 24h.
RB_RUN_TTL = 86400

# TTL for the recently-drained run-id list (``rb_done_key``); 15 min.
RB_DONE_TTL = 900

# Max recently-drained run ids kept per dispatching thread (LTRIM bound).
RB_DONE_MAX = 10

# TTL for the origin record and the watch / user-pending Redis keys (24 hours).
ORIGIN_TTL = 86400

# TTL for a teardown tombstone (a clear fenced out by a provisional dispatch
# generation). It only needs to outlive that provisional reserve's
# commit-or-rollback window (seconds); an hour is comfortably beyond it.
TEARDOWN_TOMBSTONE_TTL = 3600
