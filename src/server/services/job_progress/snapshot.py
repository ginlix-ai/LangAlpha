"""A followed job's snapshot in Redis, and its progress feed event.

The follower of the job's computer hands each job's changed slots here,
before its call hands it off and after alike. They go out as one
``command_progress`` feed event, which is transport: a dropped one is
repaired by the next, since a record is a whole snapshot of its slot. Each
slot's latest record also goes into the job's snapshot
(``registry.snapshot_key``), a hash of slot to record with the server time
its change was read (``at``) and the time its slot first appeared
(``first``), which the thread's progress read returns so a reload draws at
once, in the order the slots appeared. The snapshot is presentation only:
lost, the next follower rebuilds it from the job's file. Written by the
worker that follows the computer and read by any, it is never process
memory; the job's end deletes it.

A write and its event are one script, fenced twice: by the job's end, after
which nothing is written or sent for it, and by the follower's lease, so a
worker that lost its computer (paused past its lease, say) writes and sends
nothing, however stale what it still holds.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence

from harness.agent.host import JobAddress
from harness.core.sandbox.jobs.protocol import ProgressRecord

from src.server.models.command import ProgressRecordOut
from src.server.ports.thread_lifecycle_feed import build_lifecycle_event
from src.server.services.job_progress import registry
from src.server.services.job_progress.registry import ProgressUnavailable

logger = logging.getLogger(__name__)

#: Where a write sends its event: the channel and the event as it goes there.
Route = tuple[str, Dict[str, Any]]

# Deletes the slots given, writes the slots given and sends the event, unless
# the job has ended or the lease is not the caller's. KEYS: snapshot, ended,
# lease. ARGV: lease token, TTL, channel ('' for none), event, how many slots
# to delete, those slots, then slot and record pairs. The deletes go a
# thousand at a time: one Lua unpack takes about 8,000 values, and removals
# owed through a long outage can pass that.
_WRITE_LUA = """
if redis.call('EXISTS', KEYS[2]) == 1 or redis.call('GET', KEYS[3]) ~= ARGV[1] then
  return 0
end
local gone = tonumber(ARGV[5])
for first = 6, 5 + gone, 1000 do
  redis.call('HDEL', KEYS[1], unpack(ARGV, first, math.min(first + 999, 5 + gone)))
end
if #ARGV > 5 + gone then
  redis.call('HSET', KEYS[1], unpack(ARGV, 6 + gone))
  redis.call('EXPIRE', KEYS[1], ARGV[2])
end
if ARGV[3] ~= '' then
  redis.call('PUBLISH', ARGV[3], ARGV[4])
end
return 1
"""


def field(slot: tuple[str, str]) -> str:
    """A slot's field in its snapshot: ``kind`` never holds a ``/``."""
    return f"{slot[0]}/{slot[1]}"


@dataclass(frozen=True)
class Kept:
    """A slot as the snapshot keeps it: its record, when the server read it
    and when the slot first appeared, both epoch seconds."""

    record: ProgressRecord
    at: float
    first: float


def event(
    address: JobAddress,
    records: Sequence[ProgressRecord],
    at: float,
    *,
    ended: bool = False,
    removed: Sequence[tuple[str, str]] = (),
    held_at: Optional[Mapping[tuple[str, str], float]] = None,
) -> Dict[str, Any]:
    """The ``command_progress`` feed event: the job's whole address, the
    slots that changed and the server time (``at``); ``removed``, the slots
    evicted for newer ones since the last event, which a page drops before
    it takes the records, so it frees the same room; ``ended`` once, at its
    end. A record whose slot did not change, sent only for the ``data`` an
    earlier event held back, carries its own ``at`` (``held_at``), the time
    of that earlier change: a page fills the data in without taking the
    slot as heard from again."""
    out = build_lifecycle_event(
        type="command_progress",
        thread_id=address.thread_id or "",
        workspace_id=address.workspace_id,
        run_id=address.run_id,
    )
    out.update(
        command_id=address.command_id,
        tool_call_id=address.tool_call_id,
        computer_id=address.computer_id,
        agent=address.agent,
        records=[_timed(r.wire(), (held_at or {}).get(r.slot)) for r in records],
        at=at,
    )
    if removed:
        out["removed"] = [{"kind": kind, "id": slot_id} for kind, slot_id in removed]
    if ended:
        out["ended"] = True
    return out


def _timed(wire: Dict[str, Any], at: Optional[float]) -> Dict[str, Any]:
    if at is not None:
        wire["at"] = at
    return wire


async def write(
    address: JobAddress,
    kept: Sequence[Kept],
    route: Optional[Route],
    *,
    token: str,
    evicted: Sequence[tuple[str, str]] = (),
) -> Optional[bool]:
    """Keep ``kept`` in the job's snapshot, drop the ``evicted`` slots from
    it, and send the event on ``route`` (None: nobody to tell), as one
    script that does none of it once the job has ended or while the lease
    of its computer is not ``token``'s. True when written, False when the
    fence refused it (nothing more is ever written for the job by this
    follower), None when Redis failed or is off, which a later write may
    repair. Never raises."""
    redis = registry.client()
    if redis is None:
        return None
    command_id = address.command_id
    channel, body = (route[0], json.dumps(route[1])) if route is not None else ("", "")
    pairs = [
        value
        for k in kept
        for value in (
            field(k.record.slot),
            json.dumps({**k.record.wire(), "at": k.at, "first": k.first}),
        )
    ]
    try:
        return bool(
            await redis.eval(
                _WRITE_LUA,
                3,
                registry.snapshot_key(command_id),
                registry.ended_key(command_id),
                registry.lease_key(address.computer_id),
                token,
                registry.SNAPSHOT_TTL_S,
                channel,
                body,
                len(evicted),
                *(field(slot) for slot in evicted),
                *pairs,
            )
        )
    except Exception as e:  # noqa: BLE001 - transport; the next one repairs it
        logger.debug(f"[PROGRESS] progress of {command_id} not written: {e}")
        return None


def _kept(fields: Mapping[Any, Any]) -> List[Kept]:
    """A snapshot's slots in the order they first appeared."""
    kept = []
    for value in fields.values():
        try:
            stored = json.loads(registry.text(value))
            at, first = float(stored.pop("at")), float(stored.pop("first"))
            kept.append(Kept(ProgressRecord.model_validate(stored), at, first))
        except (ValueError, TypeError, KeyError, AttributeError, UnicodeDecodeError):
            continue
    return sorted(kept, key=lambda k: k.first)


async def read_kept(command_ids: Sequence[str]) -> Dict[str, List[Kept]]:
    """Each command's snapshot that has a slot, in one round trip for any
    number of ids.

    Raises:
        ProgressUnavailable: Redis failed or is off.
    """
    ids = list(dict.fromkeys(command_ids))
    redis = registry.client()
    if redis is None:
        raise ProgressUnavailable("no Redis")
    if not ids:
        return {}
    try:
        async with redis.pipeline(transaction=False) as pipe:
            for command_id in ids:
                pipe.hgetall(registry.snapshot_key(command_id))
            replies = await pipe.execute()
    except Exception as e:
        raise ProgressUnavailable(f"progress snapshots not read: {e}") from e
    out = {}
    for command_id, fields in zip(ids, replies):
        kept = _kept(fields) if isinstance(fields, Mapping) else []
        if kept:
            out[command_id] = kept
    return out


async def read_snapshots(command_ids: Sequence[str]) -> Dict[str, List[ProgressRecordOut]]:
    """Each command's snapshot that has a slot, as the reads return it: each
    record with the server time its change was read (``at``) and its age by
    it (``age_s``), in the order the slots first appeared.

    Raises:
        ProgressUnavailable: Redis failed or is off.
    """
    snaps = await read_kept(command_ids)
    # As the read answers, so its own time counts in each age.
    now = time.time()
    return {
        command_id: [
            ProgressRecordOut(**k.record.wire(), at=k.at, age_s=round(max(0.0, now - k.at), 1))
            for k in kept
        ]
        for command_id, kept in snaps.items()
    }
