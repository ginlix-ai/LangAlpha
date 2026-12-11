"""Each followed job's changed slots to its snapshot and the feed.

The first change of a job goes out at once, then changes coalesce by slot to
at most one event every ``PUBLISH_EVERY_S``. A slot goes out only when it
differs from what was last shown of it: published by this follower, or, for
a job it has not published yet, kept in the job's snapshot by the one
before it, which is read before the job takes anything (again every
``RETRY_S`` while it cannot be; a reader takes nothing for the job until
then). So a read that starts over (a stream opened again, another
worker taking the computer) sends nothing a page already shows. A writer
that writes the same line again is the exception, at most every
``HEARTBEAT_S``: its slot's ``at`` moves, so it is not drawn as stale.

The snapshot always gets a slot's whole record; the feed carries its
``data`` only when it changed and none went out for the slot in the last
``DATA_EVERY_S``, or the slot ended, and sends what it held back once that
is due, at the time of the change that held it back. A job shows at most ``MAX_SLOTS`` slots, here and in its snapshot:
the cursor decides which ended slot a newer one evicts, and names it, so
this removes what the cursor removed before it takes the read's records and
the two never disagree. Each new cursor starts from the slots shown here
(``shown``), which a reader starting over may no longer find in the file's
newest bytes, and takes nothing before it does, so a reader's first line
already admits as this does; its own rule (``progress.admit``) is the same
one, and bounds what it holds. A slot evicted goes from the snapshot and,
named in the event, from the pages; one evicted and opened again goes as a
replacement, named in both the event's ``removed`` and its records. Every write is fenced by
the follower's lease, and a write that fails, or whose audience is unread,
is tried again: nothing counts as shown until it is. A write under way is
never cut off by its caller's cancel. Each event, and what it keeps in the
snapshot, goes at a server time past the job's last (``at``), a millisecond
on where the clock has not moved or runs behind the follower's before it:
a page keeps a slot's record unless a newer one comes.
Execution context of the worker holding the computer's lease.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from collections.abc import Collection, Iterable
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from harness.agent.host import JobAddress
from harness.core.sandbox.jobs.protocol import ProgressRecord

from src.server.services.commands.computer_jobs import progress
from src.server.services.job_progress import snapshot
from src.server.services.job_progress.audience import Audience, AudienceUnread
from src.server.services.job_progress.registry import ProgressUnavailable

logger = logging.getLogger(__name__)

Slot = progress.Slot

#: Each job's slots go out at once, then at most this often.
PUBLISH_EVERY_S = 0.25
#: How often one slot's ``data`` goes out on the feed; every other field
#: goes with each event, and the snapshot always keeps it.
DATA_EVERY_S = 5.0
#: How long a write that failed waits before it is tried again.
RETRY_S = 1.0
#: A slot whose writer writes the same line again goes out again at most
#: this often, so a page sees its writer is alive and never greys it out.
HEARTBEAT_S = 20.0


@dataclass
class _Shown:
    """A slot as the pages show it: its last record, carrying the last
    ``data`` its writer gave, as the pages keep it."""

    record: ProgressRecord
    #: When the slot first appeared and when its record was published,
    #: epoch seconds.
    first: float
    at: float = 0.0
    #: The ``data`` last sent on the feed, and when (monotonic).
    sent_data: Optional[Dict[str, Any]] = None
    sent_data_at: float = -math.inf
    #: The snapshot was given data the feed held back since it last sent
    #: some, which a page's progress read may show: until data goes on the
    #: feed again, data the same as ``sent_data`` is news too.
    mixed: bool = False
    #: When its record last changed, epoch seconds: an ended slot makes room
    #: for a new one oldest first.
    changed_at: float = 0.0
    #: Whether the slot may be in the snapshot or on a page: the snapshot
    #: held it, or a write that took it was tried, which may have gone
    #: through though it failed. Only such a slot is removed when evicted.
    out: bool = False


@dataclass
class _Job:
    address: JobAddress
    slots: Dict[Slot, _Shown]
    #: Slots changed since the last event; an event lists them in the order
    #: they first appeared.
    changed: Dict[Slot, None] = field(default_factory=dict)
    #: Slots whose ``data`` the last events held back.
    owed: Dict[Slot, None] = field(default_factory=dict)
    #: Slots evicted for newer ones, still to go from the snapshot and the
    #: pages; one opened again since stays, so its old record goes first.
    evicted: Dict[Slot, None] = field(default_factory=dict)
    next_at: float = 0.0
    timer: Optional[asyncio.Task] = None
    #: When the pending timer flushes (monotonic).
    timer_at: float = math.inf
    #: The server time of the job's last event or the snapshot's newest
    #: record: each flush goes at a time past it.
    last_at: float = 0.0
    #: Keeps one job's writes in order.
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


@dataclass
class _Unread:
    """A job whose snapshot could not be read yet, so neither the slots the
    follower before kept nor the room left is known. It holds no records: a
    reader takes none for a job before ``shown`` gave it the job's slots
    (``ProgressCursor.seed``), which needs this read. The read is tried
    again every ``RETRY_S``, so the job is open when the reader asks next."""

    address: JobAddress
    timer: Optional[asyncio.Task] = None


class Publisher:
    """Each job's changed slots to the feed and its snapshot, fenced by the
    follower's lease (``token``)."""

    def __init__(self, token: str, audience: Optional[Audience] = None) -> None:
        self._token = token
        self._jobs: Dict[str, _Job] = {}
        self._unread: Dict[str, _Unread] = {}
        self.audience = audience or Audience()
        #: Flushes their callers no longer wait for, kept until they end.
        self._flushes: set[asyncio.Task] = set()

    async def shown(self, address: JobAddress) -> Optional[list[ProgressRecord]]:
        """The slots a job shows, the one changed longest ago first, its
        snapshot read first if it is not yet; None while that read fails.
        A reader seeds each new cursor with them (``ProgressCursor.seed``),
        so the cursor admits a slot only where this has room, though the
        lines of the slots held here have left the file's newest bytes."""
        job = self._jobs.get(address.command_id)
        if job is None:
            await self.add(address, ())
            job = self._jobs.get(address.command_id)
            if job is None:
                return None
        return [s.record for s in sorted(job.slots.values(), key=lambda s: s.changed_at)]

    async def add(
        self,
        address: JobAddress,
        records: Iterable[ProgressRecord],
        *,
        removed: Iterable[Slot] = (),
        live: bool = True,
    ) -> None:
        """Take a read's records for a job, after the slots its cursor
        evicted in it (``removed``, ``progress.Taken``). ``live`` says they
        were written since the read began, not what the file already held:
        only a live line that repeats a slot unchanged sends it again, at
        most every ``HEARTBEAT_S``, since a backlog says nothing of its
        writer now. A job's snapshot is read before anything is taken for
        it; a reader asks ``shown`` first, which reads it, so records for a
        job whose snapshot cannot be read never come (were they to, they
        would be dropped, never applied without the room it gives)."""
        job = self._jobs.get(address.command_id)
        if job is None:
            job = await self._open(address)
            if job is None:
                if records or removed:
                    logger.debug(
                        f"[PROGRESS] records for {address.command_id} dropped: its snapshot is unread"
                    )
                return
        self._apply(job, records, live, removed)
        if job.changed:
            await self._due(job, job.next_at)

    def _apply(
        self,
        job: _Job,
        records: Iterable[ProgressRecord],
        live: bool,
        removed: Iterable[Slot] = (),
    ) -> None:
        for slot in removed:
            if slot in job.slots:
                _evict(job, slot)
        now = time.time()
        for record in records:
            shown = job.slots.get(record.slot)
            if shown is not None and record.data is None and shown.record.data is not None:
                record = record.model_copy(update={"data": shown.record.data})
            if shown is not None and _same(shown.record, record):
                if not live or now - shown.at < HEARTBEAT_S:
                    continue
            if shown is None:
                if not _make_room(job, record.slot):
                    continue
                # Apart by a microsecond a slot, so slots taken together
                # keep the order they came in.
                first = now + len(job.slots) * 1e-6
                job.slots[record.slot] = _Shown(record, first=first, changed_at=first)
            else:
                shown.record, shown.changed_at = record, now
            job.changed.pop(record.slot, None)
            job.changed[record.slot] = None

    def keep_only(self, command_ids: Collection[str]) -> None:
        """Drop what is held for every job but these: one no longer
        followed has ended, and nothing more goes out for it."""
        for command_id in [c for c in self._jobs if c not in command_ids]:
            timer = self._jobs.pop(command_id).timer
            if timer is not None:
                timer.cancel()
        for command_id in [c for c in self._unread if c not in command_ids]:
            timer = self._unread.pop(command_id).timer
            if timer is not None:
                timer.cancel()
        self.audience.forget({j.address.thread_id or "" for j in self._jobs.values()})

    async def close(self, command_ids: Collection[str]) -> None:
        """Send what is held for these jobs now, ``data`` included, and drop
        the rest. Every timer, a retry's included, stops; the writes already
        under way finish first, and none is under way when it returns, even
        when its caller is cancelled meanwhile (its cancel is raised once
        they are done): a write cut off would leave what it took counted
        as sent and never written."""
        await _through_cancels(asyncio.ensure_future(self._close(command_ids)))

    async def _close(self, command_ids: Collection[str]) -> None:
        unread, self._unread = self._unread, {}
        for held in unread.values():
            if held.timer is not None:
                held.timer.cancel()
        jobs, self._jobs = self._jobs, {}
        # A job no longer listed arms no timer when its flush ends, so once
        # these are stopped the writes below are the only ones still to come.
        for job in jobs.values():
            if job.timer is not None:
                job.timer.cancel()
                job.timer = None
        await self._settle()
        kept = [job for command_id, job in jobs.items() if command_id in command_ids]
        self.audience.forget({job.address.thread_id or "" for job in kept})
        for job in kept:
            if job.changed or job.owed or job.evicted:
                await self._flush(job, all_data=True)
        await self._settle()

    async def _settle(self) -> None:
        """Wait until no flush is under way, those started meanwhile too."""
        while self._flushes:
            await asyncio.gather(*list(self._flushes), return_exceptions=True)

    async def _open(self, address: JobAddress) -> Optional[_Job]:
        """A job, its snapshot read first, so what the follower before kept
        counts as shown and takes its room; None while that read fails,
        which is tried again (``_Unread``)."""
        command_id = address.command_id
        held = self._unread.setdefault(command_id, _Unread(address))
        try:
            kept = (await snapshot.read_kept([command_id])).get(command_id, [])
        except ProgressUnavailable as e:
            logger.debug(f"[PROGRESS] snapshot of {command_id} unread: {e}")
            if self._unread.get(command_id) is held and held.timer is None:
                held.timer = asyncio.ensure_future(self._read_again(command_id))
            return None
        job = self._jobs.get(command_id)
        if job is not None:
            return job  # another add read it meanwhile
        if self._unread.get(command_id) is not held:
            return None  # no longer followed
        del self._unread[command_id]
        if held.timer is not None and held.timer is not asyncio.current_task():
            held.timer.cancel()
        job = _Job(address, {}, last_at=max((k.at for k in kept), default=0.0))
        for k in kept:
            if _make_room(job, k.record.slot):
                # Its data is not taken as sent: the follower before may
                # have held it back from the feed, so the slot's next
                # change carries it.
                job.slots[k.record.slot] = _Shown(
                    k.record, k.first, k.at, changed_at=k.at, out=True
                )
        self._jobs[command_id] = job
        return job

    async def _read_again(self, command_id: str) -> None:
        await asyncio.sleep(RETRY_S)
        held = self._unread.get(command_id)
        if held is None:
            return
        held.timer = None
        await self.add(held.address, (), live=False)

    async def _due(self, job: _Job, at: float) -> None:
        """Flush the job at monotonic ``at``, or sooner where a flush is
        already due sooner: a later timer never holds an earlier change. One
        due now is written before this returns."""
        if job.timer is not None and job.timer_at <= at:
            return
        if at > time.monotonic():
            self._arm(job, at)
            return
        if job.timer is not None:
            job.timer.cancel()
            job.timer, job.timer_at = None, math.inf
        await self._tracked_flush(job)

    def _arm(self, job: _Job, at: float) -> None:
        """Have a timer flush the job at monotonic ``at``, unless one is
        already set for sooner. A flush schedules what follows it this way,
        never in itself, so no flush waits on the next."""
        if job.timer is not None:
            if job.timer_at <= at:
                return
            job.timer.cancel()
        job.timer_at = at
        job.timer = asyncio.ensure_future(self._later(job, at - time.monotonic()))

    async def _later(self, job: _Job, wait: float) -> None:
        await asyncio.sleep(wait)
        # From here the flush is under way: a change must not cancel it. The
        # flush moves ``next_at`` before it first yields, so a change made
        # while it writes waits for the next turn rather than flush at once.
        job.timer, job.timer_at = None, math.inf
        await self._tracked_flush(job)

    async def _tracked_flush(self, job: _Job) -> None:
        """Flush the job as a task ``close`` waits for. Shielded: a reader
        cancelled as its stream starts over must not cut a write off, which
        would leave what it took counted as shown and never written."""
        flush = asyncio.ensure_future(self._flush(job))
        self._flushes.add(flush)
        flush.add_done_callback(self._flushes.discard)
        await asyncio.shield(flush)

    async def _flush(self, job: _Job, *, all_data: bool = False) -> None:
        async with job.lock:
            # Past the last, by a millisecond at least: a page keeps a slot's
            # record unless a newer one comes, and two flushes may fall in one
            # millisecond, or a follower's clock behind the one before it.
            mono = time.monotonic()
            at = max(round(time.time(), 3), round(job.last_at + 0.001, 3))
            job.last_at = at
            # Set before the writes yield: an ``add`` during them sees this
            # flush as the last one and is held to the pace.
            job.next_at = mono + PUBLISH_EVERY_S
            flushing, job.changed = job.changed, {}
            evicted, job.evicted = job.evicted, {}
            # In the order the slots first appeared, which is how a page
            # places the new ones.
            listed = sorted((k for k in flushing if k in job.slots), key=lambda k: job.slots[k].first)
            flushing = dict.fromkeys(listed)
            sends = [(k, *self._on_feed(job, k, mono, all_data)) for k in flushing]
            # Unchanged since their last event, these go for their data
            # alone, at the time of that event, so a page does not take
            # them as heard from again.
            deferred = [
                k
                for k in job.owed
                if k not in flushing
                and k in job.slots
                and (all_data or mono - job.slots[k].sent_data_at >= DATA_EVERY_S)
            ]
            held_at = {k: job.slots[k].at for k in deferred}
            sends += [(k, *self._on_feed(job, k, mono, all_data)) for k in deferred]
            # The slots as this flush took them. An ``add`` does not wait for
            # the lock, so while the writes yield it may evict one of them
            # (its removal goes in the next write) or open it again: only a
            # slot still the one taken counts as shown.
            took = {k: job.slots[k] for k in (*flushing, *(k for k, _, _ in sends))}
            written: Optional[bool] = True
            if flushing or evicted or sends:
                sent = [record for _, record, _ in sends]
                route = None
                # Marked before the audience read yields: an ``add`` that
                # evicts one of these meanwhile names it in the next write.
                # An audience left unread shows nothing, so the marks go back.
                was_out = {k: took[k].out for k in flushing}
                for k in flushing:
                    took[k].out = True
                try:
                    if sent or evicted:
                        route = await self.audience.route(
                            job.address,
                            snapshot.event(
                                job.address, sent, at, removed=list(evicted), held_at=held_at
                            ),
                        )
                except AudienceUnread as e:
                    # Sent to nobody and so not shown: it goes again, once
                    # who may see it is known.
                    logger.debug(f"[PROGRESS] audience of {job.address.command_id} unread: {e}")
                    for k, out in was_out.items():
                        took[k].out = out
                    written = None
                else:
                    # A slot evicted while the audience was read is not
                    # written back; its removal goes in the next write.
                    kept = [
                        snapshot.Kept(took[k].record, at, took[k].first)
                        for k in flushing
                        if job.slots.get(k) is took[k]
                    ]
                    # Marked before the write, which may land though it fails.
                    on_feed = {k for k, _, data_sent in sends if data_sent}
                    for k in kept:
                        shown = took[k.record.slot]
                        if (
                            k.record.slot not in on_feed
                            and k.record.data is not None
                            and not _same_data(k.record.data, shown.sent_data)
                        ):
                            shown.mixed = True
                    written = await snapshot.write(
                        job.address, kept, route, token=self._token, evicted=list(evicted)
                    )
            held = {k for k, shown in took.items() if job.slots.get(k) is shown}
            if written is None:
                # Not written: nothing counts as shown, and it goes again.
                for key in flushing:
                    if key in held:
                        job.changed.setdefault(key, None)
                for key in evicted:
                    job.evicted.setdefault(key, None)
            else:
                for key in flushing:
                    if key in held:
                        took[key].at = at
                for key, record, data_sent in sends:
                    if key not in held:
                        continue
                    shown = took[key]
                    if data_sent:
                        shown.sent_data, shown.sent_data_at = record.data, mono
                        shown.mixed = False
                    if data_sent or not _news(shown):
                        job.owed.pop(key, None)
                    else:
                        job.owed[key] = None
        if job.address.command_id not in self._jobs or written is False:
            return
        if written is None:
            # A write that failed goes again after RETRY_S, whatever it held,
            # held-back data alone included, and nothing goes before: a
            # change since waits for it (``next_at``, which the next flush
            # sets back to the pace), a timer the pace armed meanwhile too.
            job.next_at = max(job.next_at, time.monotonic() + RETRY_S)
            if job.timer is not None and job.timer_at < job.next_at:
                job.timer.cancel()
                job.timer, job.timer_at = None, math.inf
            if job.changed or job.evicted or job.owed:
                self._arm(job, job.next_at)
        elif job.changed or job.evicted:
            self._arm(job, job.next_at)
        elif job.owed:
            due = min(job.slots[k].sent_data_at for k in job.owed if k in job.slots)
            self._arm(job, max(due + DATA_EVERY_S, job.next_at))

    @staticmethod
    def _on_feed(job: _Job, key: Slot, mono: float, all_data: bool) -> tuple[ProgressRecord, bool]:
        """A slot's record as the feed carries it now, and whether that is
        with its ``data``."""
        shown = job.slots[key]
        record = shown.record
        if not _news(shown):
            return record.model_copy(update={"data": None}), False
        if all_data or record.ended or mono - shown.sent_data_at >= DATA_EVERY_S:
            return record, True
        return record.model_copy(update={"data": None}), False


async def _through_cancels(task: asyncio.Task) -> None:
    """Wait for ``task`` however often the caller is cancelled meanwhile,
    then raise the caller's cancel, or what the task raised. A cancel that
    lands in the turn the task ends is the caller's all the same."""
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
        except Exception:  # noqa: BLE001 - the task's own end, read below
            break
    if cancelled:
        if not task.cancelled():
            task.exception()  # retrieved: the caller's cancel is what goes on
        raise asyncio.CancelledError
    task.result()


def _make_room(job: _Job, slot: Slot) -> bool:
    """Whether a job has room for a new slot, evicting its oldest ended
    one if that is what makes it (``progress.admit``). A cursor's removals
    come first, and a cursor starts from the slots shown here before it
    takes anything, so for a follower's reads this decides as the cursor
    did."""
    evicted = progress.admit(job.slots, slot, lambda s: s.record.ended, lambda s: s.changed_at)
    if evicted is False:
        return False
    if evicted is not None:
        _evict(job, evicted)
    return True


def _evict(job: _Job, slot: Slot) -> None:
    """Take a slot out, to go from the snapshot and the pages, where it may
    be (``_Shown.out``): one no write took never reached either, and is
    simply dropped, so slots opened and evicted while every write fails
    leave nothing owed. Opened again before its removal goes out, the slot
    goes as a replacement: removed, then its new record."""
    if job.slots.pop(slot).out:
        job.evicted[slot] = None
    job.changed.pop(slot, None)
    job.owed.pop(slot, None)


def _news(shown: _Shown) -> bool:
    """Whether a slot's ``data`` is news to a page: it has some, and a page
    may hold other, from the feed or a progress read (``_Shown.mixed``)."""
    data = shown.record.data
    return data is not None and (shown.mixed or not _same_data(data, shown.sent_data))


def _same(a: ProgressRecord, b: ProgressRecord) -> bool:
    """Whether two records say the same, ``data`` compared as JSON."""
    return a == b and _same_data(a.data, b.data)


def _same_data(a: Optional[Dict[str, Any]], b: Optional[Dict[str, Any]]) -> bool:
    """Whether two ``data`` are the same JSON. Python's equality is not:
    ``True == 1`` and ``1 == 1.0``, which JSON tells apart."""
    if a is None or b is None:
        return a is b
    return a is b or json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)

