"""Which running jobs have their live progress followed, and who follows each
computer's.

A Bash or ExecuteCode call has its job followed as it launches (the host's
``JobProgress``) until it ends inside the call; a job handed off is followed
until its settle. The registry is in Redis, so any worker's follower finds
every job on its computer whatever worker launched it:

- ``jobs_key(computer)``: a hash of command id to the job's address,
- ``job_key(command)``: the address alone, for its end,
- ``thread_key(thread)``: the thread's followed command ids, for its reads,
- ``computers_key()``: the computers with any followed job, which each
  worker's manager scans,
- ``lease_key(computer)``: the one worker following it, by a token,
- ``ended_key(command)``: set by the job's end, which nothing written for the
  job after it outlives (``end_jobs``, ``snapshot``), a late follow included,
- ``snapshot_key(command)``: the job's snapshot (``snapshot``),
- ``unanswered_key(thread, name)``: the job of a call that was cancelled, by
  its lane and call (``call_name``) and by its command id, which a later wait
  names it by: how its log is found once it is no longer followed.

Every key outlives its last write by ``ADDRESS_TTL_S`` (a snapshot by
``SNAPSHOT_TTL_S``, a cancelled call's by ``UNANSWERED_TTL_S``), which the
follower refreshes while it follows, so one left by a worker that died goes
on its own.
Coordination and transport only: the jobs' files are the truth, and a lost
entry costs a job's progress, never its run.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import time
from typing import Any, Dict, List, Mapping, NamedTuple, Optional

from harness.agent.host import JobAddress

from src.server.utils.pg_sanitize import normalize_uuid
from src.utils.cache.redis_cache import get_cache_client

logger = logging.getLogger(__name__)

#: How long an entry outlives its last write or refresh.
ADDRESS_TTL_S = 6 * 3600
#: A snapshot outlives its last write or refresh by this long, so one whose
#: job's end never ran (a worker gone mid-settle) still goes.
SNAPSHOT_TTL_S = 3600
#: How long a cancelled call's output can still be opened.
UNANSWERED_TTL_S = 7 * 24 * 3600
#: A follower's hold on its computer: renewed every ``LEASE_RENEW_S``, so a
#: worker that dies hands the computer on within a lease.
LEASE_MS = 10_000
LEASE_RENEW_S = 3.0


def jobs_key(computer_id: str) -> str:
    return f"progress:jobs:{computer_id}"


def job_key(command_id: str) -> str:
    return f"progress:job:{command_id}"


def thread_key(thread_id: str) -> str:
    return f"progress:thread:{thread_id}"


def computers_key() -> str:
    return "progress:computers"


def lease_key(computer_id: str) -> str:
    return f"progress:lease:{computer_id}"


def ended_key(command_id: str) -> str:
    return f"progress:ended:{command_id}"


def told_key(command_id: str) -> str:
    """Set once a job's end went out on the feed (``job_progress._TELL_LUA``)."""
    return f"progress:told:{command_id}"


def snapshot_key(command_id: str) -> str:
    return f"command:progress:{command_id}"


def call_name(agent: str, tool_call_id: str) -> str:
    """A call within its thread: call ids repeat across lanes."""
    return f"{agent}:{tool_call_id}"


def unanswered_key(thread_id: str, name: str) -> str:
    return f"progress:unanswered:{thread_id}:{name}"


class ProgressUnavailable(RuntimeError):
    """The registry or a snapshot could not be read (Redis failed or is
    off): a reader must not take it for no jobs."""


# Records a job as followed unless it has ended: a follow that lands after
# the job's end would otherwise bring it back. KEYS: ended, jobs on its
# computer, job, computers, then its thread's if it has one. ARGV: command
# id, the address, TTL, computer id.
_FOLLOW_LUA = """
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('EXPIRE', KEYS[2], ARGV[3])
redis.call('SET', KEYS[3], ARGV[2], 'EX', ARGV[3])
redis.call('SADD', KEYS[4], ARGV[4])
redis.call('EXPIRE', KEYS[4], ARGV[3])
if KEYS[5] then
  redis.call('SADD', KEYS[5], ARGV[1])
  redis.call('EXPIRE', KEYS[5], ARGV[3])
end
return 1
"""


# Drops a computer from the scanned set only while it has no followed job,
# so a follow that lands meanwhile keeps it. Returns whether it had none:
# another worker may have dropped it already.
_DROP_IF_EMPTY_LUA = """
if redis.call('HLEN', KEYS[1]) == 0 then
  redis.call('SREM', KEYS[2], ARGV[1])
  return 1
end
return 0
"""


def client() -> Any:
    """The Redis everything here lives in; None when it is off."""
    cache = get_cache_client()
    return cache.client if cache.enabled and cache.client else None


def text(value: Any) -> str:
    """A Redis reply as text."""
    return value.decode() if isinstance(value, (bytes, bytearray)) else str(value)


class Followed(NamedTuple):
    """A followed job: its address, and when it was first followed (epoch
    seconds), which tells a reaper a job its call may not have launched. For
    a cancelled call's (``unanswered_job``), when it was kept."""

    address: JobAddress
    at: float


def canonical(address: JobAddress) -> JobAddress:
    """``address`` with its thread's UUID in the spelling its row has, the
    one the thread's reads look it up by, whatever spelling the request that
    launched the job used."""
    thread_id = address.thread_id and (normalize_uuid(address.thread_id) or address.thread_id)
    if thread_id == address.thread_id:
        return address
    return dataclasses.replace(address, thread_id=thread_id)


def encode(address: JobAddress, at: float) -> str:
    return json.dumps({**dataclasses.asdict(address), "followed_at": at})


_ADDRESS_FIELDS = frozenset(f.name for f in dataclasses.fields(JobAddress))


def decode(value: Any) -> Optional[Followed]:
    """A stored address, or None for one that does not read as one. A field
    this release does not know is left out, so a worker of the release
    before or after it still reads the registry during a rolling deploy."""
    try:
        stored = json.loads(text(value))
        at = float(stored.pop("followed_at", 0) or 0)
        address = JobAddress(**{k: v for k, v in stored.items() if k in _ADDRESS_FIELDS})
    except (ValueError, TypeError, UnicodeDecodeError, AttributeError):
        return None
    return Followed(address, at) if address.command_id else None


async def follow(address: JobAddress) -> bool:
    """Record a job as followed on its computer; whether it was recorded. A
    job that has already ended is not. Raises nothing: a job not recorded
    shows no progress."""
    if not address.command_id or not address.computer_id:
        return False
    redis = client()
    if redis is None:
        return False
    address = canonical(address)
    command_id, computer_id = address.command_id, address.computer_id
    keys = [ended_key(command_id), jobs_key(computer_id), job_key(command_id), computers_key()]
    if address.thread_id:
        keys.append(thread_key(address.thread_id))
    try:
        recorded = await redis.eval(
            _FOLLOW_LUA,
            len(keys),
            *keys,
            command_id,
            encode(address, time.time()),
            ADDRESS_TTL_S,
            computer_id,
        )
    except Exception as e:  # noqa: BLE001 - the job runs; its progress is not shown
        logger.debug(f"[PROGRESS] follow of {command_id} not recorded: {e}")
        return False
    return bool(recorded)


async def jobs_on(computer_id: str) -> Optional[Dict[str, Followed]]:
    """The jobs followed on a computer, by command id; None when Redis could
    not say, which a follower takes as no change."""
    redis = client()
    if redis is None:
        return None
    try:
        fields = await redis.hgetall(jobs_key(computer_id))
    except Exception as e:  # noqa: BLE001 - asked again in a second
        logger.debug(f"[PROGRESS] jobs on {computer_id} not read: {e}")
        return None
    jobs: Dict[str, Followed] = {}
    for key, value in (fields or {}).items():
        followed = decode(value)
        if followed is not None and followed.address.command_id == text(key):
            jobs[followed.address.command_id] = followed
    return jobs


async def thread_jobs(thread_id: str) -> List[Followed]:
    """The jobs followed in a thread, oldest followed first. A UUID is read
    in its canonical spelling, as its address names it, whatever spelling
    the caller's thread check accepted.

    Raises:
        ProgressUnavailable: Redis failed or is off; a page that took it for
            no jobs would end every job it shows.
    """
    thread_id = normalize_uuid(thread_id) or thread_id
    redis = client()
    if redis is None:
        raise ProgressUnavailable("no Redis")
    try:
        ids = sorted(text(c) for c in await redis.smembers(thread_key(thread_id)))
        values = await redis.mget([job_key(c) for c in ids]) if ids else []
    except Exception as e:
        raise ProgressUnavailable(f"jobs of thread {thread_id} not read: {e}") from e
    jobs = [f for f in map(decode, values) if f is not None]
    jobs = [f for f in jobs if f.address.thread_id == str(thread_id)]
    return sorted(jobs, key=lambda f: f.at)


async def keep_unanswered(address: JobAddress) -> None:
    """Remember the job of a cancelled call, by its call and by its command. A
    provider may give a later call the same id; the newest one cancelled is
    kept. Raises nothing: one not kept shows no output."""
    address, redis = canonical(address), client()
    if redis is None or not address.thread_id or not address.tool_call_id:
        return
    value = encode(address, time.time())
    try:
        async with redis.pipeline(transaction=False) as pipe:
            for name in (call_name(address.agent, address.tool_call_id), address.command_id):
                pipe.set(unanswered_key(address.thread_id, name), value, ex=UNANSWERED_TTL_S)
            await pipe.execute()
    except Exception as e:  # noqa: BLE001 - its output is not shown
        logger.debug(f"[PROGRESS] cancelled call of {address.command_id} not kept: {e}")


async def unanswered_job(thread_id: str, name: str) -> Optional[Followed]:
    """The job of a call that was cancelled, by its ``call_name`` or its
    command id, and when it was kept; None when none is.

    Raises:
        ProgressUnavailable: Redis failed or is off.
    """
    thread_id = normalize_uuid(thread_id) or thread_id
    redis = client()
    if redis is None:
        raise ProgressUnavailable("no Redis")
    try:
        value = await redis.get(unanswered_key(thread_id, name))
    except Exception as e:
        raise ProgressUnavailable(f"cancelled call of {thread_id} not read: {e}") from e
    return decode(value) if value is not None else None


async def thread_job_ids(thread_id: str) -> set[str]:
    """The command ids followed in a thread now, by its set alone: what a
    job's end removes in the same script that deletes its snapshot.

    Raises:
        ProgressUnavailable: Redis failed or is off.
    """
    thread_id = normalize_uuid(thread_id) or thread_id
    redis = client()
    if redis is None:
        raise ProgressUnavailable("no Redis")
    try:
        return {text(c) for c in await redis.smembers(thread_key(thread_id))}
    except Exception as e:
        raise ProgressUnavailable(f"jobs of thread {thread_id} not read: {e}") from e


async def followed_computers() -> List[str]:
    """Every computer with a followed job."""
    redis = client()
    if redis is None:
        return []
    try:
        return sorted(text(c) for c in await redis.smembers(computers_key()))
    except Exception as e:  # noqa: BLE001 - the next scan reads it
        logger.debug(f"[PROGRESS] followed computers not read: {e}")
        return []


async def refresh(computer_id: str, jobs: Mapping[str, Followed]) -> None:
    """Push every key a followed computer's jobs live under out by
    ``ADDRESS_TTL_S``, so a job that runs for days stays followed, and each
    job's snapshot by ``SNAPSHOT_TTL_S``, so a quiet one is still drawn."""
    redis = client()
    if redis is None:
        return
    try:
        async with redis.pipeline(transaction=False) as pipe:
            pipe.expire(jobs_key(computer_id), ADDRESS_TTL_S)
            pipe.expire(computers_key(), ADDRESS_TTL_S)
            for command_id, followed in jobs.items():
                pipe.expire(job_key(command_id), ADDRESS_TTL_S)
                pipe.expire(snapshot_key(command_id), SNAPSHOT_TTL_S)
                if followed.address.thread_id:
                    pipe.expire(thread_key(followed.address.thread_id), ADDRESS_TTL_S)
            await pipe.execute()
    except Exception as e:  # noqa: BLE001 - refreshed again next time
        logger.debug(f"[PROGRESS] entries on {computer_id} not refreshed: {e}")


async def drop_computer_if_empty(computer_id: str) -> bool:
    """Take a computer with no followed job out of the scanned set; whether
    it had none (out of the set now, by this call or another worker's)."""
    redis = client()
    if redis is None:
        return False
    try:
        return bool(
            await redis.eval(
                _DROP_IF_EMPTY_LUA, 2, jobs_key(computer_id), computers_key(), computer_id
            )
        )
    except Exception as e:  # noqa: BLE001 - the next scan finds it empty again
        logger.debug(f"[PROGRESS] computer {computer_id} not dropped: {e}")
        return False


async def take_lease(computer_id: str, token: str) -> bool:
    """Whether this token now follows the computer. Without Redis no worker
    does: the registry is there too."""
    return bool(await get_cache_client().acquire_lock(lease_key(computer_id), token, LEASE_MS))


async def renew_lease(computer_id: str, token: str) -> bool:
    """Whether the token still follows the computer, its lease pushed out."""
    return await get_cache_client().extend_lock(lease_key(computer_id), token, LEASE_MS)


async def release_lease(computer_id: str, token: str) -> None:
    await get_cache_client().release_lock(lease_key(computer_id), token)
