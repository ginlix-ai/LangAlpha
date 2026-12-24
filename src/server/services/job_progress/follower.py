"""One computer's live progress, followed by the worker that holds its lease.

A follower reads every followed job's progress file on its computer and hands
each job's changed slots to its ``publisher``. Two transports:

- **Stream**, where the computer's runtime can stream a process and its
  kind's ``progress_stream`` allows: one long-lived ``tail -F`` over the
  followed files (``progress.progress_stream_script``), read in chunks and
  split back into each file's lines (``TailSplit``), every chunk folded to
  each slot's last line before it is published. Each write reaches the feed
  within a round trip, at no exec a tick. It ends itself after
  ``STREAM_LIFE_S`` and is opened again; one that drops is opened again
  after a backoff, and after ``STREAM_FAILURES`` drops in
  ``STREAM_FAILURE_WINDOW_S``, or past ``STREAM_BYTES_PER_S`` of output or
  ``STREAM_CPU_SHARE`` of a core spent reading it, the follower reads by
  held reads for ``FALLBACK_S``. A runtime that cannot
  stream at all (``open_stream`` raises ``NotImplementedError``) is read by
  held reads for as long as it is followed. Neither keeps the computer up:
  the stream is opened with ``keep_awake=False``.
- **Held reads**, one exec for every followed job that returns once any file
  holds more, at most once a tick (``runner.read_progress``), the tick paced
  inside the worker's budget (``pace.PACER``).

The registry is read again every ``DISCOVER_S``. Nothing is read on the
computer for a job followed less than ``JOIN_AFTER_S``, so a short call costs
it nothing; a job that reaches that age while a read runs starts the read
again over the new files (a stream still waiting to open gives that open
up), and a job that leaves restarts nothing: held reads ask for it no more,
and a stream drops its lines until it is next opened, without it.
Each file's backlog (what it held when the read began) is taken as one read,
so a slot shows its last state, never a replay from its oldest line. Every
``REAP_S`` it asks the computer which followed jobs still run, and ends the
rest: a call or a settle that never ended one (a worker that died) would
otherwise leave it followed. The reap runs on a runtime of its own, so a read
that starts over (as each joining job makes it) never cuts it off.
Everything here is execution context of the worker that holds the lease; the
files on the computer are the truth.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import secrets
import time
from collections import deque
from collections.abc import Coroutine
from typing import Any, Dict, List, Mapping, Optional

from harness.agent.host import JobAddress
from harness.core.sandbox.jobs.protocol import PROGRESS_FILE
from harness.core.sandbox.runtime import SandboxRuntime

from src.server.services.commands.computer_jobs import jobs, progress
from src.server.services.job_progress import end_jobs, registry
from src.server.services.job_progress.pace import PACER, Pace
from src.server.services.job_progress.publisher import Publisher
from src.server.services.job_progress.registry import Followed

logger = logging.getLogger(__name__)

_LOG = "[PROGRESS]"

#: How often the registry is read for jobs that started or ended.
DISCOVER_S = 1.0
#: A job is read on its computer only once it has been followed this long,
#: so a call that ends sooner (most do) never opens a stream or an exec, nor
#: makes a running read start over.
JOIN_AFTER_S = 3.0
#: How often the computer is asked which followed jobs still run.
REAP_S = 60.0
#: A job followed for less than this is never reaped.
REAP_AFTER_S = 60.0
#: A job the computer has no directory for is reaped only once followed this
#: long: its launch may still be on the way.
REAP_MISSING_AFTER_S = 600.0
#: How long one stream runs before it ends itself and is opened again, so a
#: worker that died leaves no ``tail`` running past it.
STREAM_LIFE_S = 600
#: The backoffs between a dropped stream and the next.
STREAM_BACKOFF_S = (1.0, 2.0, 4.0, 8.0, 16.0, 30.0)
#: This many drops within the window move the follower to held reads for
#: ``FALLBACK_S``, after which it streams again.
STREAM_FAILURES = 3
STREAM_FAILURE_WINDOW_S = 60.0
FALLBACK_S = 300.0
#: The most a stream may carry past its files' backlogs, averaged over
#: ``STREAM_WINDOW_S``: a job writing faster (``yes >> $FILE``) moves its
#: computer to held reads, which carry each file's newest bytes alone.
STREAM_BYTES_PER_S = 512 * 1024
#: The most of one core that splitting and folding a stream past its
#: backlogs may take, averaged over ``STREAM_WINDOW_S``, with the same
#: fallback. Short lines cost far more per byte than long ones: ``yes``
#: writes two-byte lines, which take a core at well under the byte budget.
STREAM_CPU_SHARE = 0.1
STREAM_WINDOW_S = 10.0
#: How much of the stream one read takes. Each read's splitting and
#: folding runs without a yield, so this bounds how long a stream of short
#: lines holds the loop: 16 KB of two-byte lines is about 50 ms of work.
STREAM_CHUNK = 16 * 1024
#: The quiet after a line that says it was whole (``TailSplit.flush``).
LINE_SETTLE_S = 0.02
#: A file's backlog still short of the size the file had (it was cut
#: meanwhile) goes out this long after its first piece, whatever the other
#: files write.
BACKLOG_SETTLE_S = 0.5
#: The longest one held read waits on the computer. A read given up (a job
#: joined) runs on there until then, so it is kept short.
HOLD_S = 10
#: Held reads that fail in a row before the computer is looked up again,
#: and the backoffs between them.
READ_FAILURES = 5
READ_BACKOFF_S = (1.0, 2.0, 4.0, 8.0)
#: Lookups of the computer's runtime that fail in a row before the follower
#: gives the computer up (its manager cools it down).
RUNTIME_FAILURES = 5
#: How long a job whose snapshot could not be read waits before its cursor
#: tries again to start from it (``Follower._seeded``), when nothing else
#: comes first. Until then nothing of its file is taken: held reads leave
#: it out, and a stream holds its lines.
SEED_RETRY_S = 1.0


#: What the stream's preamble and headers may take per file, past the budget.
_HEADERS_BYTES = 4096


class _Flooded(Exception):
    """The stream carried more than ``STREAM_BYTES_PER_S``, or took more
    than ``STREAM_CPU_SHARE`` of a core to read."""


class _Unreadable(Exception):
    """Held reads kept failing."""


class _Unseeded:
    """A followed file's whole lines a stream carried before its cursor could
    be started from the slots the publisher shows: the newest
    ``PROGRESS_READ_MAX`` bytes of them, as much as a read starting over
    would take, the oldest dropped first. They go through the cursor once
    it is, before any line after them."""

    def __init__(self) -> None:
        self.pieces: deque[progress.Piece] = deque()
        self.size = 0
        #: When to try the cursor's start again (monotonic).
        self.retry_at = 0.0

    def hold(self, pieces: List[progress.Piece]) -> None:
        for piece in pieces:
            self.pieces.append(piece)
            self.size += _size(piece)
        while self.size > progress.PROGRESS_READ_MAX and self.pieces:
            self.size -= _size(self.pieces.popleft())


def _size(piece: progress.Piece) -> int:
    return len(piece.line.encode("utf-8", "surrogateescape")) + 1


class _Window:
    """What a stream carried past its allowance and the CPU time its live
    work took, over the last ``STREAM_WINDOW_S``: running totals, each
    sample taken off as it leaves the window, so a read costs the same
    however many reads the window holds (a writer that flushes each line
    alone hands the reader a read a line)."""

    def __init__(self) -> None:
        self._samples: deque[tuple[float, int, float]] = deque()
        self._bytes = 0
        self._cpu = 0.0

    def charge(self, now: float, past: int, cpu: float) -> bool:
        """Count one read's bytes and CPU time; whether either total is
        past its budget."""
        while self._samples and now - self._samples[0][0] >= STREAM_WINDOW_S:
            _, gone_bytes, gone_cpu = self._samples.popleft()
            self._bytes -= gone_bytes
            self._cpu -= gone_cpu
        if not self._samples:
            # Nothing left to subtract from: no rounding carried over.
            self._bytes, self._cpu = 0, 0.0
        self._samples.append((now, past, cpu))
        self._bytes += past
        self._cpu += cpu
        return (
            self._bytes > STREAM_BYTES_PER_S * STREAM_WINDOW_S
            or self._cpu > STREAM_CPU_SHARE * STREAM_WINDOW_S
        )


class Follower:
    """Follows one computer's jobs until none is followed there or it cannot
    be reached; the manager cancels it when the lease, ``token``, is lost."""

    def __init__(self, computer_id: str, token: str) -> None:
        self.computer_id = computer_id
        self.publisher = Publisher(token)
        self._followed: Dict[str, Followed] = {}
        self._drops: List[float] = []
        self._held_until = 0.0
        self._reaped_at = time.monotonic()
        self._reaping: Optional[asyncio.Task] = None
        # The follower's, not a session's: a session starts over whenever a
        # job joins, which on a busy computer is more often than this runs.
        self._refreshed_at = time.monotonic()

    async def run(self) -> bool:
        """Follow until done; True when it ended because no job was left,
        False when it stopped with jobs still followed (the computer was
        between states, or could not be reached)."""
        from src.server.database.computer import get_computer
        from src.server.services.commands.control import (
            ComputerBetweenStates,
            computer_jobs_runtime,
            computer_reach,
        )

        failures = 0
        try:
            while True:
                followed = await registry.jobs_on(self.computer_id)
                if followed is None:
                    await asyncio.sleep(DISCOVER_S)
                    continue
                self._follow(followed)
                if not followed:
                    if await registry.drop_computer_if_empty(self.computer_id):
                        return True
                    await asyncio.sleep(DISCOVER_S)
                    continue
                if not self._due():
                    await asyncio.sleep(DISCOVER_S)
                    continue
                computer = await get_computer(self.computer_id)
                reach = computer_reach(computer)
                if reach == "gone":
                    # Its jobs ended with it.
                    await self._end(followed, drop=True)
                    return False
                if reach == "between":
                    return False
                try:
                    async with computer_jobs_runtime(computer) as runtime:
                        if runtime is None:
                            await self._end(followed, drop=True)
                            return False
                        await self._session(runtime, Pace.of(computer.get("kind")))
                    failures = 0
                except ComputerBetweenStates as e:
                    logger.info(f"{_LOG} computer {self.computer_id} not followed now: {e}")
                    return False
                except asyncio.CancelledError:
                    raise
                except Exception as e:  # noqa: BLE001 - followed again after a pause
                    failures += 1
                    logger.warning(
                        f"{_LOG} following computer {self.computer_id} failed "
                        f"({type(e).__name__}: {e}); {failures} in a row"
                    )
                    if failures >= RUNTIME_FAILURES:
                        return False
                    await asyncio.sleep(_backoff(STREAM_BACKOFF_S, failures))
        finally:
            if self._reaping is not None:
                self._reaping.cancel()
                await asyncio.gather(self._reaping, return_exceptions=True)
            await self.publisher.close(self._followed)

    def _follow(self, followed: Dict[str, Followed]) -> None:
        self._followed = followed
        self.publisher.keep_only(followed)

    def _due(self, followed: Optional[Mapping[str, Followed]] = None) -> Dict[str, Followed]:
        """The followed jobs old enough to read on the computer."""
        cutoff = time.time() - JOIN_AFTER_S
        jobs_now = self._followed if followed is None else followed
        return {c: f for c, f in jobs_now.items() if f.at <= cutoff}

    async def _end(self, ended: Mapping[str, Followed], *, drop: bool = False) -> None:
        """End jobs that no longer run, at once; with ``drop``, every job on
        the computer, which leaves the scanned set too."""
        self._follow({c: f for c, f in self._followed.items() if c not in ended})
        await end_jobs([f.address for f in ended.values()], audience=self.publisher.audience)
        if drop:
            await registry.drop_computer_if_empty(self.computer_id)

    async def _session(self, runtime: SandboxRuntime, pace: Pace) -> None:
        """Read the jobs due now until another job is due or none is left."""
        covered = self._due()
        changed = asyncio.Event()
        watch = asyncio.ensure_future(self._discover(covered, changed))
        try:
            while not changed.is_set():
                # A stream opened again (its life ran out) leaves out the
                # jobs that left meanwhile; their leaving restarts nothing.
                covered = {c: f for c, f in covered.items() if c in self._followed}
                if self._streaming(pace):
                    if await self._stream(runtime, pace, covered, changed):
                        # Read the computer again: a stop ends a stream too.
                        return
                else:
                    await self._poll(runtime, pace, covered, changed)
        finally:
            watch.cancel()
            await asyncio.gather(watch, return_exceptions=True)

    def _streaming(self, pace: Pace) -> bool:
        return pace.stream and time.monotonic() >= self._held_until

    async def _discover(self, covered: Mapping[str, Followed], changed: asyncio.Event) -> None:
        """The registry, every second: a job that leaves is dropped where it
        is read, and one that joins and is due starts the read again. The
        reap runs beside it, one at a time, and outlives it: its exec may take
        half a minute, which must neither hold a joining job back nor be cut
        off by one."""
        while True:
            await asyncio.sleep(DISCOVER_S)
            now = time.monotonic()
            if now - self._reaped_at >= REAP_S and (
                self._reaping is None or self._reaping.done()
            ):
                self._reaped_at = now
                self._reaping = asyncio.ensure_future(self._reap_apart())
            if now - self._refreshed_at >= REAP_S:
                self._refreshed_at = now
                await registry.refresh(self.computer_id, self._followed)
            current = await registry.jobs_on(self.computer_id)
            if current is not None:
                self._follow(current)
            if (
                not any(c in self._followed for c in covered)
                or any(c not in covered for c in self._due())
            ):
                changed.set()
                return

    async def _reap_apart(self) -> None:
        """A reap on a runtime of its own, looked up as a read's is."""
        from src.server.database.computer import get_computer
        from src.server.services.commands.control import computer_jobs_runtime

        try:
            computer = await get_computer(self.computer_id)
            async with computer_jobs_runtime(computer) as runtime:
                if runtime is not None:
                    await self._reap(runtime)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 - asked again next time
            logger.debug(f"{_LOG} jobs on {self.computer_id} not reaped: {e}")

    async def _reap(self, runtime: SandboxRuntime) -> None:
        """End the followed jobs the computer says ended. A job its computer
        has no directory for yet may still be launching, so it is reaped only
        long after it was followed; one still launching reads as running."""
        now = time.time()
        old = {c: f for c, f in self._followed.items() if f.at < now - REAP_AFTER_S}
        if not old:
            return
        try:
            states = await jobs.read_job_states(
                runtime.exec, [_ref(f.address) for f in old.values()], tail_bytes=0
            )
        except Exception as e:  # noqa: BLE001 - asked again next time
            logger.debug(f"{_LOG} jobs on {self.computer_id} not read: {e}")
            return
        gone = {}
        for command_id, followed in old.items():
            state = states.get(command_id)
            if state is None or state.running:
                continue
            if state.found or followed.at < now - REAP_MISSING_AFTER_S:
                gone[command_id] = followed
        if gone:
            await self._end(gone)

    async def _stream(
        self,
        runtime: SandboxRuntime,
        pace: Pace,
        covered: Mapping[str, Followed],
        changed: asyncio.Event,
    ) -> bool:
        """One stream until it ends; whether it dropped."""
        addresses = [f.address for f in covered.values()]
        refs = [_ref(a) for a in addresses]
        nonce = secrets.token_hex(8)
        split = progress.TailSplit(nonce, [f"{r.state_dir}/{PROGRESS_FILE}" for r in refs])

        async def opening() -> Any:
            await PACER.open(pace)
            return await runtime.open_stream(
                progress.progress_stream_script(
                    [r.state_dir for r in refs], nonce, life_s=STREAM_LIFE_S
                ),
                keep_awake=False,
            )

        try:
            stream = await _unless_changed(opening(), changed)
        except NotImplementedError:
            # This runtime cannot stream: held reads for as long as it is
            # followed.
            self._held_until = math.inf
            return False
        except Exception as e:  # noqa: BLE001 - a drop like any other
            await self._dropped(f"{type(e).__name__}: {e}")
            return True
        if stream is None:
            return False  # the jobs changed first: a stream over them all
        # Its life counts from its open, never from a wait for the budget.
        opened = time.monotonic()
        reading = asyncio.ensure_future(self._read(stream, split, addresses))
        cut = asyncio.ensure_future(changed.wait())
        try:
            await asyncio.wait([reading, cut], return_when=asyncio.FIRST_COMPLETED)
        finally:
            cut.cancel()
            reading.cancel()
            try:
                await asyncio.gather(reading, cut, return_exceptions=True)
            finally:
                # Closed even when a cancel cuts the wait for the reader:
                # nothing else closes it short of its own life.
                await _closed(stream)
        if changed.is_set():
            return False
        error = reading.exception() if not reading.cancelled() else None
        if isinstance(error, _Flooded):
            logger.warning(
                f"{_LOG} progress stream on computer {self.computer_id} carried more than "
                f"{STREAM_BYTES_PER_S} bytes or {STREAM_CPU_SHARE:.0%} of a core a second; "
                f"held reads for {FALLBACK_S:.0f}s"
            )
            self._held_until = time.monotonic() + FALLBACK_S
            return False
        # A provider that lost the stream ends its output as a process that
        # ended does; it says so in ``failure``, and that is a drop at any age.
        failure = getattr(stream, "failure", None)
        if error is None and failure is None and time.monotonic() - opened >= STREAM_LIFE_S - 30:
            return False  # ended itself, as it does: opened again at once
        if error is not None:
            why = f"{type(error).__name__}: {error}"
        else:
            why = failure or f"ended ({stream.returncode})"
        await self._dropped(why)
        return True

    async def _read(
        self, stream: Any, split: progress.TailSplit, addresses: List[JobAddress]
    ) -> None:
        """The stream, a chunk at a time, to the publisher: each file's lines
        in a chunk folded to each slot's last, its backlog taken as one read,
        so a stream opened again shows each slot's last state rather than
        replay its oldest first. A backlog that stops short of its size (a
        file cut meanwhile) goes ``BACKLOG_SETTLE_S`` after its first piece.
        A job no longer followed has its lines dropped. A job whose cursor
        could not yet start from the publisher's slots has its lines held
        (``_Unseeded``) and the start tried again every ``SEED_RETRY_S``,
        since a line the cursor took unstarted could not be taken again.
        Yields to the loop after every chunk, so a stream that never pauses
        holds the worker up for one chunk's work at most. Raises ``_Flooded`` past the byte or
        CPU budget."""
        cursors = [progress.ProgressCursor() for _ in addresses]
        # Whether each cursor starts from the slots the publisher shows.
        seeded = [False] * len(addresses)
        unseeded: Dict[int, _Unseeded] = {}
        pending: Dict[int, List[progress.Piece]] = {}
        # When each file's oldest pending piece came (monotonic).
        since: Dict[int, float] = {}
        # What the files held as the stream began does not count, nor the
        # stream's own preamble and headers.
        allowance: Optional[int] = None
        # Per chunk, or per quiet that released a line: its bytes past the
        # allowance, and the CPU time its live work took.
        window = _Window()
        last_chunk = time.monotonic()

        def hold(pieces: List[progress.Piece]) -> None:
            now = time.monotonic()
            for piece in pieces:
                since.setdefault(piece.index, now)
                pending.setdefault(piece.index, []).append(piece)

        def ripe() -> List[int]:
            now = time.monotonic()
            out = []
            for index in pending:
                if split.in_backlog(index):
                    if now - since[index] < BACKLOG_SETTLE_S:
                        continue
                    # Cut since its size was read: the rest never comes.
                    split.end_backlog(index)
                out.append(index)
            return out

        def due() -> List[int]:
            """The files to take now: those whose lines are ripe, and those
            whose cursor is due another try at its start."""
            out = ripe()
            now = time.monotonic()
            out.extend(
                i for i, held in unseeded.items() if i not in pending and now >= held.retry_at
            )
            return out

        def settle() -> Optional[float]:
            now = time.monotonic()
            waits = [LINE_SETTLE_S - (now - last_chunk)] if split.holding else []
            if since:
                waits.append(min(since.values()) + BACKLOG_SETTLE_S - now)
            if unseeded:
                waits.append(min(held.retry_at for held in unseeded.values()) - now)
            return max(min(waits), 0.001) if waits else None

        async def take(indices: List[int]) -> float:
            """Publish these files' pending lines; the CPU time folding the
            live ones took (a backlog's is its own allowance's)."""
            cpu = 0.0
            for index in indices:
                pieces = pending.pop(index, [])
                since.pop(index, None)
                address = addresses[index]
                if address.command_id not in self._followed:
                    unseeded.pop(index, None)
                    continue
                if not seeded[index]:
                    held = unseeded.get(index)
                    tried = held is None or time.monotonic() >= held.retry_at
                    if tried:
                        seeded[index] = await self._seeded(cursors[index], address)
                    if not seeded[index]:
                        held = unseeded.setdefault(index, held or _Unseeded())
                        if tried:
                            held.retry_at = time.monotonic() + SEED_RETRY_S
                        held.hold(pieces)
                        continue
                    if held is not None:
                        pieces = [*unseeded.pop(index).pieces, *pieces]
                # The backlog first, as what the file already held, then
                # what was written since.
                for live in (False, True):
                    lines = [p.line for p in pieces if p.backlog is not live]
                    if not lines:
                        continue
                    began = time.thread_time()
                    # The backlog is a replay: the slots the cursor was
                    # started from already stand for where it led.
                    taken = cursors[index].take_lines(lines, replay=not live)
                    if live:
                        cpu += time.thread_time() - began
                    if taken.records or taken.removed:
                        await self.publisher.add(
                            address, taken.records, removed=taken.removed, live=live
                        )
            return cpu

        def charge(past: int, cpu: float) -> None:
            """Count bytes past the allowance, and CPU time, in the window;
            past either budget the stream is cut."""
            if window.charge(time.monotonic(), past, cpu):
                raise _Flooded()

        while True:
            try:
                chunk = await asyncio.wait_for(stream.stdout.read(STREAM_CHUNK), settle())
            except TimeoutError:
                if split.holding and time.monotonic() - last_chunk >= LINE_SETTLE_S:
                    hold(split.flush())
                # A line the quiet released costs what it would in a chunk.
                charge(0, await take(due()))
                continue
            last_chunk = time.monotonic()
            if not chunk:
                hold(split.flush())
                # Lines still held for a cursor not yet started go with the
                # stream: the next one reads them from the file again.
                await take(list(pending))
                return
            began = time.thread_time()
            pieces = split.feed(chunk)
            split_cpu = time.thread_time() - began
            hold(pieces)
            if allowance is None and split.started:
                allowance = split.backlog_size + _HEADERS_BYTES * len(addresses)
            used = min(allowance or 0, len(chunk))
            allowance = None if allowance is None else allowance - used
            past = len(chunk) - used
            # Splitting counts in the share of the chunk past the allowance;
            # folding counts for the live lines alone, however they came.
            charge(past, split_cpu * past / len(chunk) + await take(due()))
            # A read of buffered output returns without yielding, and so may
            # the publisher: without this, a stream that never pauses would
            # hold the loop, the lease's renewal with it.
            await asyncio.sleep(0)

    async def _dropped(self, why: str) -> None:
        now = time.monotonic()
        self._drops = [t for t in self._drops if now - t < STREAM_FAILURE_WINDOW_S] + [now]
        if len(self._drops) >= STREAM_FAILURES:
            logger.warning(
                f"{_LOG} progress stream on computer {self.computer_id} dropped "
                f"{len(self._drops)} times ({why}); held reads for {FALLBACK_S:.0f}s"
            )
            self._drops, self._held_until = [], now + FALLBACK_S
            return
        wait = _backoff(STREAM_BACKOFF_S, len(self._drops))
        logger.info(
            f"{_LOG} progress stream on computer {self.computer_id} dropped ({why}); "
            f"again in {wait:.0f}s"
        )
        await asyncio.sleep(wait)

    async def _poll(
        self,
        runtime: SandboxRuntime,
        pace: Pace,
        covered: Mapping[str, Followed],
        changed: asyncio.Event,
    ) -> None:
        """Held reads until the job set changes, or until a computer moved
        to held reads may stream again. A job a read finds progress for has
        its cursor started from the slots the publisher shows (``_seeded``)
        before the cursor takes it; one that cannot start leaves the read
        untaken and its cursor where it was, and is read no more until its
        start, tried again before each read, succeeds: the first read after
        takes its backlog. A read that fails is tried again
        after a backoff; ``READ_FAILURES`` in a row raise ``_Unreadable``,
        so the computer is looked up again."""
        refs = {c: _ref(f.address) for c, f in covered.items()}
        cursors = {c: progress.ProgressCursor() for c in covered}
        seeded: set[str] = set()
        # Jobs whose cursor could not start: left out of the reads till it can.
        waiting: set[str] = set()
        hold, failures = 0, 0
        with PACER.following():
            while not changed.is_set():
                if hold and self._streaming(pace):
                    return
                # Only the jobs still followed: one that left is read no more.
                followed = [c for c in refs if c in self._followed]
                if not followed:
                    changed.set()
                    return
                for command_id in [c for c in followed if c in waiting]:
                    if await self._seeded(cursors[command_id], covered[command_id].address):
                        waiting.discard(command_id)
                        seeded.add(command_id)
                asked = {c: refs[c] for c in followed if c not in waiting}
                if not asked:
                    # No snapshot reads: nothing is read until one does.
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(changed.wait(), SEED_RETRY_S)
                    continue
                read = asyncio.ensure_future(self._held_read(runtime, pace, asked, cursors, hold))
                cut = asyncio.ensure_future(changed.wait())
                try:
                    await asyncio.wait([read, cut], return_when=asyncio.FIRST_COMPLETED)
                finally:
                    cut.cancel()
                    if not read.done():
                        # The exec only reads, so one given up leaves nothing
                        # but itself, for at most ``HOLD_S``.
                        read.cancel()
                    await asyncio.gather(read, cut, return_exceptions=True)
                if changed.is_set():
                    return
                error = read.exception()
                if error is not None:
                    failures += 1
                    logger.debug(f"{_LOG} held read on {self.computer_id} failed: {error}")
                    if failures >= READ_FAILURES:
                        raise _Unreadable(f"{failures} held reads failed: {error}") from error
                    await asyncio.sleep(_backoff(READ_BACKOFF_S, failures))
                    hold = 0
                    continue
                failures, hold = 0, HOLD_S
                for command_id, got in read.result().items():
                    cursor = cursors.get(command_id)
                    # A job that left while the read was under way is not
                    # parsed at all.
                    if cursor is None or command_id not in self._followed:
                        continue
                    address = covered[command_id].address
                    if command_id not in seeded:
                        if not await self._seeded(cursor, address):
                            # Untaken, its file is read from the same place
                            # once the cursor can start.
                            waiting.add(command_id)
                            continue
                        seeded.add(command_id)
                    # A cursor's first read is what the file already held, and
                    # so is a read that started over: a rotation renames in a
                    # file of copies, whose unchanged lines are no heartbeat.
                    live = cursor.continues(got)
                    taken = cursor.take(got, replay=not live)
                    if taken.records or taken.removed:
                        await self.publisher.add(
                            address,
                            taken.records,
                            removed=taken.removed,
                            live=live,
                        )

    async def _seeded(self, cursor: progress.ProgressCursor, address: JobAddress) -> bool:
        """Start a cursor from the slots the publisher shows of its job,
        before the cursor takes anything of its own; whether it could (the
        job's snapshot read). One that could not takes nothing until it is:
        a line it took unstarted could turn away the end of a slot it never
        knew of, and could not be taken again once it was started."""
        shown = await self.publisher.shown(address)
        if shown is None:
            return False
        cursor.seed(shown)
        return True

    async def _held_read(
        self,
        runtime: SandboxRuntime,
        pace: Pace,
        refs: Mapping[str, jobs.JobRef],
        cursors: Mapping[str, progress.ProgressCursor],
        hold: float,
    ) -> Dict[str, progress.ProgressRead]:
        """One held read of every covered job, its exec start taking its
        turn in the budget as it starts, after any wait for a tick longer
        than the hold. One that does not wait (the first, or one after a
        failure) is an exec at once, outside any tick, as a stream's open is."""
        return await jobs.read_progress(
            runtime.exec,
            [(refs[c], cursors[c].asks) for c in refs],
            hold_s=hold,
            tick_s=PACER.tick_for(pace),
            admit=lambda: PACER.open(pace, ticked=bool(hold)),
        )


def _backoff(steps: tuple[float, ...], n: int) -> float:
    return steps[min(max(n, 1) - 1, len(steps) - 1)]


def _ref(address: JobAddress) -> jobs.JobRef:
    return jobs.JobRef.from_dict(address.job_ref)


async def _unless_changed(opening: Coroutine[Any, Any, Any], changed: asyncio.Event) -> Any:
    """The stream *opening* opens, or None once the followed jobs change
    first: the wait for its turn in the budget, or the open, is given up for
    a stream over the new set."""
    start = asyncio.ensure_future(opening)
    cut = asyncio.ensure_future(changed.wait())
    try:
        await asyncio.wait([start, cut], return_when=asyncio.FIRST_COMPLETED)
    except BaseException:
        await _given_up(start, cut)
        raise
    if changed.is_set():
        await _given_up(start, cut)
        return None
    cut.cancel()
    try:
        await asyncio.gather(cut, return_exceptions=True)
    except BaseException:
        # Cancelled before the stream is the caller's: it is still this one's
        # to close.
        await _given_up(start, cut)
        raise
    return start.result()


async def _given_up(start: asyncio.Future, cut: asyncio.Future) -> None:
    """Stop an open no longer wanted, and close a stream it opened anyway,
    however late: a cancel that cuts the wait for the open short leaves the
    close to the open's end."""
    cut.cancel()
    start.cancel()
    try:
        # Not gather: a cancel of this wait would cancel the open again, in
        # the middle of its own clean-up.
        await asyncio.wait([start, cut])
    except BaseException:
        start.add_done_callback(_close_opened)
        raise
    if _opened(start):
        await _closed(start.result())


#: Closes of streams an open given up returned after its caller had gone.
_closing: set[asyncio.Task] = set()


def _opened(start: asyncio.Future) -> bool:
    return not start.cancelled() and start.exception() is None


def _close_opened(start: asyncio.Future) -> None:
    if _opened(start):
        task = asyncio.ensure_future(_closed(start.result()))
        _closing.add(task)
        task.add_done_callback(_closing.discard)


async def _closed(stream: Any) -> None:
    try:
        await asyncio.shield(stream.close())
    except Exception as e:  # noqa: BLE001 - its own life ends it
        logger.debug(f"{_LOG} progress stream close failed: {e}")
