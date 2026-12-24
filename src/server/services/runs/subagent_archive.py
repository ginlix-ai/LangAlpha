"""A subagent's captured-event archive: read back from Redis, recorded on the turn.

The per-task capture stream is written by the agent-side spill and read back
here once, post-terminal; what the turn keeps of it is each lane's provenance
and the images its text references. Separated from the collection lifecycle
because both halves carry their own failure contract: an archive that cannot
be read to the end is refused whole, never served as a prefix, and a run's
capture streams stay the only copy until that run has been recorded. Each run
is written, confirmed and retired on its own, so one that fails costs its
siblings nothing.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from enum import Enum
from itertools import batched
from typing import Any, AsyncIterator

from harness.agent.middleware.background_subagent.redis_stream import (
    run_stream_key,
    task_stream_key,
)
from src.server.database.conversation.responses import replace_lane_provenance
from src.server.database.provenance import MAX_RECORDS_PER_RESPONSE
from src.server.database.runs.subagent_captures import (
    ArchivedRun,
    mark_captures_archived,
)
from src.utils.cache.redis_cache import get_cache_client

logger = logging.getLogger(__name__)


class SubagentArchiveReadError(RuntimeError):
    """The captured-event archive could not be read to the end.

    Raised rather than yielding a prefix: a truncated archive is
    indistinguishable from a short one at the call site, so persisting half a
    subagent's history — and the usage totals derived from it — would look
    like success.
    """


# Entries per XRANGE round. Reading the whole stream in one call topped the
# SLOWLOG on a busy deployment (MAXLEN allows 300k entries, hundreds of MB) and
# pinned a connection for the length of the transfer.
_ARCHIVE_PAGE = 1000


async def iter_subagent_events_full(
    thread_id: str, task
) -> AsyncIterator[dict]:
    """Yield the current round's captured records for a subagent, in seq order.

    Raises ``SubagentArchiveReadError`` if the stream cannot be read in full.
    """
    if task is None or not thread_id:
        return

    high_water = int(getattr(task, "captured_event_seq", 0) or 0)
    # A resume that could not confirm its spool delete keeps the sequence
    # running rather than restarting it, so the retained prior round sits under
    # ids <= base. Reading from base makes the archive identical either way.
    base = int(getattr(task, "captured_event_seq_base", 0) or 0)
    if high_water <= base:
        return

    try:
        cache = get_cache_client()
    except Exception as exc:
        logger.warning(
            "[SubagentCollector] Failed to obtain cache client for "
            f"task {getattr(task, 'task_id', '?')}: {exc}"
        )
        return
    if cache is None or not getattr(cache, "enabled", False) or cache.client is None:
        return

    sa_stream_key = task_stream_key(thread_id, task.task_id)
    # The v1 spill writes explicit ``{seq}-0`` ids, so both round bounds are
    # directly expressible as a range — everything past the high-water is a
    # later epoch's refill and was never ours to read, everything at or below
    # the base is a previous round's.
    upper = f"{high_water}-0"
    cursor = "-" if base <= 0 else f"({base}-0"
    yielded = 0
    while True:
        try:
            page = await cache.client.xrange(
                sa_stream_key, min=cursor, max=upper, count=_ARCHIVE_PAGE
            )
        except Exception as exc:
            raise SubagentArchiveReadError(
                f"XRANGE failed for {sa_stream_key}: {exc}"
            ) from exc

        for entry_id, fields in page or []:
            try:
                seq_part = (
                    entry_id.decode("utf-8")
                    if isinstance(entry_id, bytes)
                    else entry_id
                )
                seq = int(seq_part.split("-", 1)[0])
            except (ValueError, AttributeError):
                continue
            if seq <= base or seq > high_water:
                continue
            raw = fields.get(b"record")
            if raw is None:
                continue
            try:
                payload = raw.decode("utf-8") if isinstance(raw, bytes) else raw
                record = json.loads(payload)
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(record, dict):
                continue
            yielded += 1
            yield record

        # A short page means the range is exhausted. Looping until an EMPTY
        # page instead would spin forever whenever the final page happens to
        # land exactly on the boundary.
        if not page or len(page) < _ARCHIVE_PAGE:
            break
        last_id = page[-1][0]
        if isinstance(last_id, bytes):
            last_id = last_id.decode("utf-8")
        cursor = f"({last_id}"  # exclusive, so the last entry isn't re-read

    expected = high_water - base
    if yielded < expected:
        logger.warning(
            "subagent_history_truncated",
            extra={
                "thread_id": thread_id,
                "task_id": getattr(task, "task_id", None),
                "expected": expected,
                "recovered": yielded,
                "missing": expected - yielded,
                "redis_write_failed": bool(getattr(task, "redis_write_failed", False)),
            },
        )


def record_to_persist_event(record: dict, thread_id: str) -> dict:
    """Convert a captured-event record to persistence shape ``{event, data}``,
    with the ``ts`` it went out at, which a provenance row keeps."""
    data = dict(record.get("data") or {})
    data["thread_id"] = thread_id
    event = {"event": record.get("event"), "data": data}
    if record.get("ts") is not None:
        event["ts"] = record["ts"]
    return event


class LaneWrite(Enum):
    """What became of a write of captured lanes."""

    # The rows did not land, and writing them again changes nothing else.
    FAILED = "failed"
    # Recorded, but short of what the capture holds: an image never reached
    # storage or had no run to be recorded on, there were more sources than a
    # response keeps, or the events name no lane.
    # Trying again gains nothing.
    PARTIAL = "partial"
    WHOLE = "whole"


async def persist_collected_events(
    events: list[dict],
    response_id: str,
    thread_id: str,
    workspace_id: str,
    sandbox=None,
) -> LaneWrite:
    """Record the lanes ``events`` hold on the turn: where their images were
    captured to, and their provenance for the tool calls each task's
    checkpoints saved.

    Only ``WHOLE`` lets a caller retire the Redis capture streams: short of it
    they are the only remaining source of what did not land.
    """
    images: dict[str, dict[str, str]] = {}
    captured = False
    try:
        images, captured = await _capture_lane_images(
            events, sandbox, thread_id, workspace_id
        )
    except Exception:
        logger.warning(
            "[IMAGE_CAPTURE] Hook B failed", exc_info=True,
        )

    lanes = _task_lanes(events)
    if not lanes:
        return LaneWrite.PARTIAL
    from src.server.services.history.committed import saved_lane_provenance
    from src.server.services.subagent_run_coordinator import record_lane_images

    # One bounded retry: a transiently failed write must not cost the lanes
    # their images or provenance. Images merge into the runs' facts and
    # provenance replaces each lane's rows whole, so a repeat never
    # duplicates them. A failed checkpoint read is no failure here: that
    # lane's sources are written unchecked. Provenance goes first, so images
    # that keep failing still leave the lanes their sources.
    for attempt in (1, 2):
        try:
            # A subagent that failed streamed what it fetched in its last
            # step, which its transcript never shows.
            provenance = await saved_lane_provenance(
                thread_id, events, log_tag="[SubagentCollector]"
            )
            if not await replace_lane_provenance(response_id, provenance, lanes):
                raise RuntimeError(f"no response row for {response_id}")
            for task_id, lane_images in images.items():
                captured &= await record_lane_images(
                    thread_id, response_id, task_id, lane_images
                )
            logger.info(
                f"[SubagentCollector] Recorded {len(provenance)} provenance "
                f"entries for {len(lanes)} lanes, response_id={response_id}"
            )
            if not captured or len(provenance) > MAX_RECORDS_PER_RESPONSE:
                return LaneWrite.PARTIAL
            return LaneWrite.WHOLE
        except Exception as e:
            if attempt == 1:
                await asyncio.sleep(2.0)
                continue
            logger.error(
                f"[SubagentCollector] Failed to record lanes for "
                f"response_id={response_id}: {e}",
                exc_info=True,
            )
    return LaneWrite.FAILED


def _task_lanes(events: list[dict]) -> dict[str, str]:
    """Each ``task:{id}`` lane the events name, to its task id."""
    lanes: dict[str, str] = {}
    for event in events:
        data = event.get("data")
        agent = data.get("agent") if isinstance(data, dict) else None
        if isinstance(agent, str) and agent.startswith("task:"):
            lanes[agent] = agent.removeprefix("task:")
    return lanes


async def _capture_lane_images(
    events: list[dict],
    sandbox,
    thread_id: str,
    workspace_id: str,
) -> tuple[dict[str, dict[str, str]], bool]:
    """Hook B: capture the images the lanes reference; each lane's
    path-to-URL map, by task id, for the runs the turn launched for it, and
    whether every one was captured. ``capture_images`` drops a path it could
    not read or upload without raising, so what it returned is compared with
    what was asked for. Without storage no image is ever captured, and none
    is missing.

    Not on the turn's response row with the main lane's map: these lanes
    settle after that row did.
    """
    from src.server.services.persistence.image_capture import (
        capture_images,
        sandbox_image_paths,
    )
    from src.utils.storage import is_storage_enabled

    by_task: dict[str, list[dict]] = {}
    for event in events:
        data = event.get("data")
        agent = data.get("agent") if isinstance(data, dict) else None
        if isinstance(agent, str) and agent.startswith("task:"):
            by_task.setdefault(agent.removeprefix("task:"), []).append(event)
    paths = {task_id: sandbox_image_paths(lane) for task_id, lane in by_task.items()}
    wanted: set[str] = set().union(*paths.values())
    if not wanted or not is_storage_enabled():
        return {}, True
    if not sandbox:
        return {}, False
    path_to_url = await capture_images(
        wanted, sandbox, thread_id=thread_id, workspace_id=workspace_id
    )
    missing = wanted - path_to_url.keys()
    if missing:
        logger.warning(
            f"[IMAGE_CAPTURE] {len(missing)} of {len(wanted)} subagent images not "
            f"captured for thread_id={thread_id}: {sorted(missing)[:5]}"
        )
    out: dict[str, dict[str, str]] = {}
    for task_id, lane_paths in paths.items():
        images = {p: path_to_url[p] for p in lane_paths if p in path_to_url}
        if images:
            out[task_id] = images
    return out, not missing


# Runs written at once, and how many a collection holds decoded before it
# writes them: a turn can launch hundreds.
_WRITE_BATCH = 8


@dataclass
class RunCapture:
    """One subagent run's replayed events. ``task_run_id`` is None when its
    streams must stay: the task predates the run ledger, or was still being
    written."""

    task_id: str
    task_run_id: str | None
    events: list[dict]


@dataclass
class ArchiveBuffer:
    """One collection's archive writes: the captures not yet landed.

    Each run's events arrive whole and a write replaces its lane's rows whole,
    so a landed capture is never sent again and a failed one rides the next
    write. A capture that could not be replayed never enters the buffer, which
    leaves the streams the only copy of that run.
    """

    response_id: str
    thread_id: str
    workspace_id: str
    recorded_as: str
    sandbox: Any
    unwritten: list[RunCapture] = field(default_factory=list)
    # Replayed since the last write and not tried yet.
    _fresh: list[RunCapture] = field(default_factory=list)

    async def add(self, capture: RunCapture) -> None:
        """Take a replayed run, writing out each batch as it fills. What fails
        waits for ``flush``, so it is not retried on every later arrival."""
        self._fresh.append(capture)
        if len(self._fresh) >= _WRITE_BATCH:
            batch, self._fresh = self._fresh, []
            self.unwritten += await self._land(batch)

    async def flush(self) -> None:
        """Write every capture not yet landed, and keep those that fail."""
        held, self.unwritten, self._fresh = [*self.unwritten, *self._fresh], [], []
        for batch in batched(held, _WRITE_BATCH):
            self.unwritten += await self._land(batch)

    async def _land(self, batch: Sequence[RunCapture]) -> list[RunCapture]:
        """Write a batch and retire the streams of the runs it archives.
        Returns the captures to try again."""
        writes = await asyncio.gather(*(self._write(c) for c in batch))
        whole = [c for c, w in zip(batch, writes) if w is LaneWrite.WHOLE]
        failed = [c for c, w in zip(batch, writes) if w is LaneWrite.FAILED]
        if not await self._retire([c.task_run_id for c in whole if c.task_run_id]):
            failed += whole
        return failed

    async def _write(self, capture: RunCapture) -> LaneWrite:
        return await persist_collected_events(
            capture.events, self.response_id, self.thread_id,
            self.workspace_id, sandbox=self.sandbox,
        )

    async def _retire(self, task_run_ids: list[str]) -> bool:
        """Mark the runs archived, then shorten their streams. False when the
        ledger could not be asked, which leaves the captures for the next
        flush. Redis is best effort: the retention sweep finds from the mark
        a run this misses."""
        try:
            archived = await mark_captures_archived(self.thread_id, task_run_ids)
        except Exception:
            logger.warning(
                f"[SubagentCollector] Could not mark {len(task_run_ids)} archived "
                f"captures for response_id={self.response_id}",
                exc_info=True,
            )
            return False
        if len(archived) < len(task_run_ids):
            logger.warning(
                f"[SubagentCollector] {len(task_run_ids) - len(archived)} runs of "
                f"response_id={self.response_id} have no checkpoint of their own; "
                f"their streams keep the terminal-retention TTL"
            )
        try:
            cache = get_cache_client()
            if cache.enabled and cache.client:
                await retire_archived_streams(cache.client, archived)
        except Exception:
            logger.warning(
                f"[SubagentCollector] Retiring streams failed for "
                f"response_id={self.response_id}",
                exc_info=True,
            )
        return True


# An archived run's streams are kept for this window rather than deleted: a
# reader on another worker is invisible here, and a delete would cut its
# backlog mid-drain. A resume's reset (_reset_task_for_resume) still deletes,
# because that delete is the epoch bump.
TASK_STREAM_RETENTION_SECONDS = 900

# The task-keyed stream is reused by a resume, so its last entry has to be the
# end sentinel of this very run (``append_task_sentinel``). That is read from
# the stream itself: the task's meta hash is written best effort, and one that
# missed a resume would give its stream away. An ended stream with no expiry
# is one whose expiry was lost, so it counts as the longest.
_RETIRE_TASK_STREAM_IF_ENDED_BY_LUA = """
local last = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)[1]
local ttl = redis.call('TTL', KEYS[1])
if last and last[2][3] == 'task_run_id' and last[2][4] == ARGV[1]
    and (ttl == -1 or ttl > tonumber(ARGV[2])) then
    return redis.call('EXPIRE', KEYS[1], ARGV[2])
end
return 0
"""


async def retire_archived_streams(client, runs: Iterable[ArchivedRun]) -> int:
    """Shorten both streams of each archived run to the reconnect window, and
    return how many moved. Only ever shortens, so a repeat changes nothing.

    The run-keyed stream needs no owner check, since no other run can write
    it. ``lt`` counts a missing expiry as the longest."""
    async with client.pipeline(transaction=False) as pipe:
        for run in runs:
            pipe.expire(
                run_stream_key(run.thread_id, run.task_run_id),
                TASK_STREAM_RETENTION_SECONDS,
                lt=True,
            )
            pipe.eval(
                _RETIRE_TASK_STREAM_IF_ENDED_BY_LUA,
                1,
                task_stream_key(run.thread_id, run.task_id),
                run.task_run_id,
                TASK_STREAM_RETENTION_SECONDS,
            )
        return sum(map(bool, await pipe.execute()))
