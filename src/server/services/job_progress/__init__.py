"""Running jobs' live progress, followed one computer at a time.

Every Bash and ExecuteCode job a call launches is followed (``registry``)
until it ends: in the call, or, handed off, at its settle. One worker at a
time follows each computer with followed jobs (``manager``), under a Redis
lease, and its ``follower`` reads every followed job's progress file there,
streamed where the computer's runtime can stream a process and by held reads
at the kind's tick otherwise (``pace``), and its ``publisher`` sends each
job's changed slots as a ``command_progress`` feed event with a snapshot
(``snapshot``), to whoever sees the job's thread (``audience``). Process
memory here is execution context only; ``LIVE_PROGRESS.md`` beside the job
layer is the design.
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from typing import Any, List, Mapping, Optional, Sequence

from harness.agent.host import JobAddress

from src.server.models.command import JobProgressOut
from src.server.services.job_progress import registry, snapshot
from src.server.services.job_progress.audience import Audience, AudienceUnread

logger = logging.getLogger(__name__)

# A job's end, at once: the job taken off its computer, its thread and its
# own key, its snapshot deleted, and the end claimed, so nothing written for
# the job after it outlives it (``snapshot._WRITE_LUA``, ``registry.follow``).
# KEYS: ended, snapshot, job, jobs on its computer, then its thread's if it
# has one, each named from the address the registry stored where there is
# one. ARGV: command id, the claim's TTL, the claim's token. Returns whether
# this end claimed it and whether the job had a snapshot, that is, progress
# anyone was shown. The claim keeps its token and what it found, so the same
# end tried again (its reply lost) reads both back rather than a claim lost.
_END_LUA = """
local shown = redis.call('EXISTS', KEYS[2])
redis.call('DEL', KEYS[2], KEYS[3])
redis.call('HDEL', KEYS[4], ARGV[1])
if KEYS[5] then
  redis.call('SREM', KEYS[5], ARGV[1])
end
local mine = ARGV[3] .. ':'
if redis.call('SET', KEYS[1], mine .. shown, 'NX', 'EX', ARGV[2]) then
  return {1, shown}
end
local held = redis.call('GET', KEYS[1])
if held and string.sub(held, 1, #mine) == mine then
  return {1, tonumber(string.sub(held, #mine + 1))}
end
return {0, shown}
"""


# A job's end told on the feed, once: the publish and the mark that it went
# are one script, so a try whose reply was lost, tried again, finds the mark
# and sends nothing. KEYS: the told mark. ARGV: channel, message, the mark's
# TTL. Returns whether this try sent it.
_TELL_LUA = """
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[3]) then
  redis.call('PUBLISH', ARGV[1], ARGV[2])
  return 1
end
return 0
"""

#: How long the mark that a job's end went out is kept: past every retry.
TOLD_TTL_S = 60

#: The waits before each new try of an end that could not be recorded (its
#: stored address unread, or its script's reply lost) or told (its audience
#: unread, or its publish failed). Past the last, an end not recorded is left
#: to the follower's reaper, and one not told to the commands and progress
#: reads.
END_RETRY_S = (1.0, 2.0, 4.0, 8.0)
#: How long after its first try an end may still be told, by the wall clock
#: the mark's TTL runs on: well inside ``TOLD_TTL_S``, so a try whose reply
#: was lost still covers every later one, however long the audience reads
#: between them took or the worker was paused.
END_TELL_WITHIN_S = TOLD_TTL_S / 2

#: Ends under way, or still being tried again: execution context, never
#: read as truth.
_telling: set[asyncio.Task] = set()


def address_from_row(row: Mapping[str, Any]) -> JobAddress:
    """A handed-off command's address, from its ledger row: only the main
    agent hands off."""

    def text(key: str) -> Optional[str]:
        value = row.get(key)
        return str(value) if value else None

    return JobAddress(
        command_id=str(row["command_id"]),
        computer_id=str(row["computer_id"]),
        job_ref=dict(row["job_ref"]),
        thread_id=text("conversation_thread_id"),
        workspace_id=text("workspace_id"),
        user_id=text("user_id"),
        tool_call_id=text("tool_call_id"),
        run_id=text("run_id"),
    )


def _keys(address: JobAddress) -> List[str]:
    keys = [
        registry.ended_key(address.command_id),
        registry.snapshot_key(address.command_id),
        registry.job_key(address.command_id),
        registry.jobs_key(address.computer_id),
    ]
    if address.thread_id:
        keys.append(registry.thread_key(address.thread_id))
    return keys


async def end_jobs(
    addresses: Sequence[JobAddress],
    *,
    tell: bool = True,
    audience: Optional[Audience] = None,
) -> None:
    """Jobs ended: stop following them, drop their snapshots, and, with
    ``tell``, tell whoever sees each job's thread to close its slots, once,
    by the end that claims it first (its call or the reaper, then its
    settle), and only for a job whose progress was shown: one that wrote
    none costs no event. Each job's keys are those of the address its
    follow stored, which the caller's may not match (a settle names the
    job from its ledger row). ``audience`` routes the events where the
    caller holds one. An end that cannot be recorded at once (its stored
    address unread, or its script's reply lost) is tried again apart
    (``END_RETRY_S``), which its caller does not wait for. Raises nothing
    but its caller's cancel, which cuts none of it off: once an end is
    claimed, no other end can tell it, so every claimed end is told
    whatever becomes of the caller."""
    if not addresses or registry.client() is None:
        return
    ending = asyncio.ensure_future(_end_jobs(addresses, tell, audience))
    _telling.add(ending)
    ending.add_done_callback(_telling.discard)
    await asyncio.shield(ending)


#: An end still to record: the caller's address, and the one the registry
#: stored once it is read (None until then).
_Ending = tuple[JobAddress, Optional[JobAddress]]


async def _end_jobs(
    addresses: Sequence[JobAddress], tell: bool, audience: Optional[Audience]
) -> None:
    claim = secrets.token_hex(8)
    left = await _end_once([(a, None) for a in addresses], claim, tell, audience)
    if left:
        later = asyncio.ensure_future(_end_later(left, claim, tell, audience))
        _telling.add(later)
        later.add_done_callback(_telling.discard)


async def _end_later(
    left: List[_Ending], claim: str, tell: bool, audience: Optional[Audience]
) -> None:
    for wait in END_RETRY_S:
        await asyncio.sleep(wait)
        left = await _end_once(left, claim, tell, audience)
        if not left:
            return
    logger.debug(
        f"[PROGRESS] ends of {len(left)} jobs not recorded; the follower's reaper ends them"
    )


async def _end_once(
    ending: Sequence[_Ending], claim: str, tell: bool, audience: Optional[Audience]
) -> List[_Ending]:
    """One try at these ends, under ``claim``; the ones left to try again.
    A job whose stored address could not be read waits for it: ended under
    the caller's, which may lack its thread, it would stay in its thread's
    set and its end would go untold. A batch whose scripts' replies were
    lost goes again under the same claim, which tells a claim it made from
    one another end made."""
    redis = registry.client()
    if redis is None:
        return []
    unread = [address for address, stored in ending if stored is None]
    values: List[Any] = []
    if unread:
        try:
            async with redis.pipeline(transaction=False) as pipe:
                for address in unread:
                    pipe.get(registry.job_key(address.command_id))
                values = await pipe.execute(raise_on_error=False)
        except Exception as e:  # noqa: BLE001 - read again on the next try
            logger.debug(f"[PROGRESS] addresses of {len(unread)} ending jobs not read: {e}")
            values = [e] * len(unread)
    read = iter(values)
    waiting: List[_Ending] = []
    ready: List[_Ending] = []
    for address, stored in ending:
        if stored is None:
            value = next(read)
            if isinstance(value, Exception):
                waiting.append((address, None))
                continue
            followed = registry.decode(value) if value is not None else None
            # Where nothing was stored, the caller's address, its thread
            # spelled as a follow stores it.
            stored = registry.canonical(followed.address if followed is not None else address)
        ready.append((address, stored))
    if not ready:
        return waiting
    try:
        async with redis.pipeline(transaction=False) as pipe:
            for _, stored in ready:
                keys = _keys(stored)
                pipe.eval(
                    _END_LUA, len(keys), *keys, stored.command_id, registry.ADDRESS_TTL_S, claim
                )
            replies = await pipe.execute(raise_on_error=False)
    except Exception as e:  # noqa: BLE001 - tried again under the same claim
        logger.debug(f"[PROGRESS] ends of {len(ready)} jobs not recorded: {e}")
        return waiting + ready
    shown = []
    for entry, reply in zip(ready, replies):
        if isinstance(reply, Exception):
            # One script refused while the batch went through: that end
            # goes again with the others the retries take.
            logger.debug(f"[PROGRESS] end of {entry[1].command_id} not recorded: {reply}")
            waiting.append(entry)
        elif all(reply):  # claimed by this end, and progress was shown
            shown.append(entry[1])
    if not tell:
        return waiting
    audience = audience or Audience()
    # Each told at once, so one slow audience holds none of the others.
    told = await asyncio.gather(
        *(_tell_ended(address, audience) for address in shown), return_exceptions=True
    )
    for address, error in zip(shown, told):
        if error is not None:
            logger.debug(f"[PROGRESS] end of {address.command_id} not told: {error}")
    return waiting


async def end_job(address: JobAddress) -> None:
    """A job ended (``end_jobs``)."""
    await end_jobs([address])


async def forget_jobs(rows: Sequence[Mapping[str, Any]]) -> None:
    """Handed-off jobs whose thread was deleted: no longer followed, their
    snapshots dropped, and nobody told."""
    await end_jobs([address_from_row(row) for row in rows], tell=False)


async def _tell_ended(address: JobAddress, audience: Audience) -> None:
    """Tell the job's end; one that cannot be told now is tried again
    (``END_RETRY_S``), never sent to anyone it may not reach."""
    began = time.time()
    if await _told_ended(address, audience):
        return
    task = asyncio.ensure_future(_tell_ended_later(address, audience, began))
    _telling.add(task)
    task.add_done_callback(_telling.discard)


async def _told_ended(address: JobAddress, audience: Audience) -> bool:
    """Whether the end went out, or has nobody to go to."""
    try:
        route = await audience.route(
            address, snapshot.event(address, [], time.time(), ended=True)
        )
    except AudienceUnread as e:
        logger.debug(f"[PROGRESS] end of {address.command_id} not told yet: {e}")
        return False
    if route is None:
        return True
    redis = registry.client()
    if redis is None:
        return True
    try:
        await redis.eval(
            _TELL_LUA,
            1,
            registry.told_key(address.command_id),
            route[0],
            json.dumps(route[1]),
            TOLD_TTL_S,
        )
    except Exception as e:  # noqa: BLE001 - tried again; sent at most once
        logger.debug(f"[PROGRESS] end of {address.command_id} not told yet: {e}")
        return False
    return True


async def _tell_ended_later(address: JobAddress, audience: Audience, began: float) -> None:
    for wait in END_RETRY_S:
        await asyncio.sleep(wait)
        if time.time() - began >= END_TELL_WITHIN_S:
            break  # the mark of a try that went may be gone
        if await _told_ended(address, audience):
            return
    logger.debug(
        f"[PROGRESS] end of {address.command_id} not told; the commands and progress reads close it"
    )


async def thread_progress(thread_id: str) -> List[JobProgressOut]:
    """Every job of the thread whose progress is followed, in its call (the
    main agent's or a subagent's) or handed off, oldest followed first, each
    with its snapshot. A page ends the progress of any job of the thread it
    no longer finds here.

    Raises:
        registry.ProgressUnavailable: the registry or a snapshot could not be
            read, which a page must not take for no jobs.
    """
    addresses = [f.address for f in await registry.thread_jobs(thread_id)]
    snaps = await snapshot.read_snapshots([a.command_id for a in addresses])
    # A job that ended between the two reads lost its snapshot with its
    # place in the thread, in one script: still in the thread after the
    # snapshots were read, its snapshot is the one they read.
    still = await registry.thread_job_ids(thread_id)
    return [
        JobProgressOut(
            command_id=a.command_id,
            tool_call_id=a.tool_call_id,
            agent=a.agent,
            records=snaps.get(a.command_id, []),
        )
        for a in addresses
        if a.command_id in still
    ]
