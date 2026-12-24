"""A progress stream under load and over time: a stream of short lines that
never pauses must neither hold the worker's loop nor stay streamed, a file
cut before the stream reached it must not wait on the others' quiet, a busy
computer's keys must still be refreshed, and an event must keep the slots in
the order the file opened them, at most one per publishing period. Runs the
real ``TailSplit`` and cursors, on the same in-memory Redis and local-shell
computer as the follower's tests. Neutral placeholder data only.
"""

# The follower's fixtures are imported and named again as parameters.
# ruff: noqa: F811

from __future__ import annotations

import asyncio
import time
from collections import deque
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from src.server.services.commands.computer_jobs import progress
from src.server.services.job_progress import follower as f
from src.server.services.job_progress import publisher as p
from src.server.services.job_progress import registry as r
from src.server.services.job_progress import snapshot
from src.server.services.job_progress.registry import Followed
from tests.unit.server.services.test_job_progress_follower import (  # noqa: F401 - fixtures
    COMPUTER,
    TOKEN,
    _address,
    _eventually,
    _following,
    _rec,
    _seen,
    _stopped,
    _write,
    cache,
    computer_at,
)

pytestmark = pytest.mark.asyncio

NONCE = "n0nce"


class _Output:
    """A stream's stdout that hands out ``body`` in reads of at most the size
    asked, without ever yielding, as a ``StreamReader`` does with output
    already buffered. ``pause`` between later reads, when given."""

    def __init__(self, head: bytes, body, pause: float = 0.0) -> None:
        self.head, self.body, self.pause = head, body, pause
        self.read_bytes = 0

    async def read(self, n: int) -> bytes:
        if self.head:
            out, self.head = self.head, b""
            return out
        if self.pause:
            await asyncio.sleep(self.pause)
        out = self.body(n)
        self.read_bytes += len(out)
        return out


def _follower(*addresses) -> f.Follower:
    follower = f.Follower(COMPUTER, TOKEN)
    follower._followed = {a.command_id: Followed(a, time.time()) for a in addresses}
    return follower


def _paths(*addresses):
    return [f"{a.job_ref['state_dir']}/progress" for a in addresses]


class _Clocks:
    """The follower's clocks, made exact: the wall stands still, and each
    look at the thread's CPU time finds ``step`` more spent, so every
    measured stretch of work costs ``step`` however fast the machine is."""

    def __init__(self, step: float) -> None:
        self.step, self.cpu = step, 0.0

    def monotonic(self) -> float:
        return 1000.0

    def thread_time(self) -> float:
        self.cpu += self.step
        return self.cpu


async def test_a_stream_of_short_lines_moves_to_held_reads_without_holding_the_loop(
    cache, monkeypatch
):
    # ``yes >> "$LANGALPHA_PROGRESS_FILE"``: two-byte lines, for as long as
    # the stream is read. Each chunk costs its splitting and folding; the CPU
    # budget must end the stream long before the byte budget would, and the
    # loop must run between every two chunks meanwhile. Counted in chunks,
    # loop turns and clock steps, never in seconds, so a slow machine reads
    # alike.
    monkeypatch.setattr(f, "time", _Clocks(step=0.05))
    address = _address("bg-yes")
    [path] = _paths(address)
    total = 64 * 1024 * 1024
    left = [total]
    turns = [0]
    # The loop turns counted as each chunk was read.
    at_chunk: list[int] = []

    def body(n: int) -> bytes:
        at_chunk.append(turns[0])
        k = min(n, left[0]) // 2 * 2
        left[0] -= k
        return b"y\n" * (k // 2)

    async def turn() -> None:
        while True:
            turns[0] += 1
            await asyncio.sleep(0)

    head = f"{NONCE} S 0 0\n{NONCE} B\n==> {path} <==\n".encode()
    stream = SimpleNamespace(stdout=_Output(head, body))
    split = progress.TailSplit(NONCE, [path])
    turning = asyncio.ensure_future(turn())
    try:
        with pytest.raises(f._Flooded):
            await _follower(address)._read(stream, split, [address])
    finally:
        turning.cancel()
        await asyncio.gather(turning, return_exceptions=True)
    read = stream.stdout.read_bytes
    # The CPU budget ended it: the bytes alone were far from theirs.
    assert 1 < len(at_chunk) and read < f.STREAM_BYTES_PER_S * f.STREAM_WINDOW_S // 4
    # The loop ran between every two chunks, though no read ever waited.
    assert all(b > a for a, b in zip(at_chunk, at_chunk[1:])), at_chunk


async def test_lines_a_quiet_releases_count_against_the_cpu_budget(cache, monkeypatch):
    # A line arrives, the stream goes quiet, and the quiet releases it: its
    # folding costs what it would had the next chunk released it. Each
    # line costs a third of the window's CPU budget here, and the bytes sit
    # inside the allowance, so only that folding can cut the stream.
    step = f.STREAM_CPU_SHARE * f.STREAM_WINDOW_S / 3
    clock = SimpleNamespace(cpu=0.0)

    def thread_time() -> float:
        clock.cpu += step
        return clock.cpu

    monkeypatch.setattr(
        f, "time", SimpleNamespace(monotonic=time.monotonic, thread_time=thread_time, time=time.time)
    )
    address = _address("bg-slow")
    [path] = _paths(address)
    head = f"{NONCE} S 0 0\n{NONCE} B\n==> {path} <==\n".encode()
    count = [0]

    def body(n: int) -> bytes:
        count[0] += 1
        return b"" if count[0] > 12 else f"[dl] {count[0]}/12\n".encode()

    # Each line followed by a quiet longer than a line's settle.
    stream = SimpleNamespace(stdout=_Output(head, body, pause=f.LINE_SETTLE_S * 3))
    with pytest.raises(f._Flooded):
        await _follower(address)._read(stream, progress.TailSplit(NONCE, [path]), [address])
    assert count[0] < 12


async def test_a_stream_of_long_lines_under_the_budgets_is_never_cut(cache):
    # The same reader on ordinary progress: a line a few times a second.
    address = _address("bg-ok")
    [path] = _paths(address)
    head = f"{NONCE} S 0 0\n{NONCE} B\n==> {path} <==\n".encode()
    count = [0]

    def body(n: int) -> bytes:
        count[0] += 1
        return b"" if count[0] > 20 else f"[dl] {count[0]}/20 file {count[0]}\n".encode()

    stream = SimpleNamespace(stdout=_Output(head, body, pause=0.005))
    await _follower(address)._read(stream, progress.TailSplit(NONCE, [path]), [address])
    await _eventually(lambda: _seen(cache, "bg-ok")[-1:] == [20])


async def test_a_file_cut_before_the_stream_reached_it_goes_out_while_another_writes(cache, monkeypatch):
    # The size probe saw file 0 at 4 KB, then the file was cut: the tail sends
    # one line of it and no more. File 1 writes on and on, so the stream is
    # never quiet; file 0's backlog must still go out, alone and soon.
    monkeypatch.setattr(f, "BACKLOG_SETTLE_S", 0.2)
    a, b = _address("bg-cut"), _address("bg-busy")
    paths = _paths(a, b)
    head = (
        f"{NONCE} S 0 4096\n{NONCE} S 1 0\n{NONCE} B\n"
        f"==> {paths[0]} <==\n[dl] 3/10\n"
    ).encode()
    count = [0]

    def body(n: int) -> bytes:
        count[0] += 1
        if count[0] > 200:
            return b""
        return f"\n==> {paths[1]} <==\n[up] {count[0]}/200\n".encode()

    stream = SimpleNamespace(stdout=_Output(head, body, pause=0.01))
    split = progress.TailSplit(NONCE, paths)
    reading = asyncio.ensure_future(_follower(a, b)._read(stream, split, [a, b]))
    began = time.monotonic()
    try:
        await _eventually(lambda: _seen(cache, "bg-cut") == [3], timeout=1.5)
        assert time.monotonic() - began < 1.0 and count[0] < 200
        # What it writes next is live, not held as backlog.
        assert not split.in_backlog(0)
    finally:
        reading.cancel()
        await asyncio.gather(reading, return_exceptions=True)


async def test_a_busy_computers_keys_are_refreshed_though_its_reads_start_over(
    computer_at, cache, tmp_path, monkeypatch
):
    # A new job joins each read in turn, each starting the read over. The
    # clock is the test's: a read lives for 40 units and the refresh is due
    # every 100, so only the reads together cross it, never one alone.
    clock = [1000.0]
    monkeypatch.setattr(
        f,
        "time",
        SimpleNamespace(
            monotonic=lambda: clock[0], thread_time=time.thread_time, time=time.time
        ),
    )
    monkeypatch.setattr(f, "REAP_S", 100.0)
    refreshed: list[float] = []
    real = r.refresh

    async def counted(computer_id, jobs):
        refreshed.append(clock[0])
        await real(computer_id, jobs)

    await r.follow(_address("bg-0", str(tmp_path)))
    with patch.object(r, "refresh", new=counted):
        task = await _following()
        try:
            for n in range(1, 13):
                # The read over the jobs so far is open before the next joins.
                await _eventually(lambda: computer_at.runtime.opened == n)
                clock[0] += 40.0
                await r.follow(_address(f"bg-{n}", str(tmp_path)))
            await _eventually(lambda: computer_at.runtime.opened == 13)
            assert len(refreshed) >= 2
        finally:
            await _stopped(task)


async def test_a_jobs_first_event_keeps_the_order_its_file_opened_the_slots_in(
    computer_at, cache, tmp_path
):
    a = _address("bg-a", str(tmp_path))
    for line in ("[download] 1/3", "[train] 10%", "[download] 2/3", "[train] 20%", "[download] 3/3"):
        _write(a, line)
    await r.follow(a)
    task = await _following()
    try:
        await _eventually(lambda: cache.client.events("bg-a"))
        assert [rec["id"] for rec in cache.client.events("bg-a")[0]["records"]] == ["download", "train"]
        [kept] = (await snapshot.read_snapshots(["bg-a"])).values()
        assert [k.id for k in kept] == ["download", "train"]
    finally:
        await _stopped(task)


async def test_an_event_lists_new_slots_in_the_order_they_first_appeared(cache, monkeypatch):
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.1)
    # The publisher's clock held still: the adds after the first wait for
    # the pace's timer together, however late the test gets to each.
    still = time.monotonic()
    monkeypatch.setattr(p, "time", SimpleNamespace(monotonic=lambda: still, time=time.time))
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    await pub.add(address, [_rec(1)])
    await pub.add(address, [_rec(1, id="b")])
    await pub.add(address, [_rec(1, id="c")])
    await pub.add(address, [_rec(2, id="b")])
    await _eventually(lambda: len(cache.client.events()) == 2)
    assert [rec["id"] for rec in cache.client.events()[1]["records"]] == ["b", "c"]


async def test_a_change_made_while_a_flush_writes_waits_for_the_next_period(cache, monkeypatch):
    # The timer's flush is writing when another change comes: that change
    # must go one period later, never in a second flush right behind it.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.3)
    writes: list[float] = []
    real = snapshot.write
    # The second write stays pending until the third record is accepted.
    second_started, release = asyncio.Event(), asyncio.Event()

    async def slow(*args, **kwargs):
        writes.append(time.monotonic())
        if len(writes) == 2:
            second_started.set()
            await release.wait()
        return await real(*args, **kwargs)

    # The publisher's clock held still: a change waits for the pace's timer
    # (a real sleep of the period), however late the test gets to it, and
    # never flushes in its own ``add``, where the second write's lock would
    # hold it.
    still = time.monotonic()
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    with (
        patch.object(snapshot, "write", new=slow),
        patch.object(p, "time", SimpleNamespace(monotonic=lambda: still, time=time.time)),
    ):
        try:
            await pub.add(address, [_rec(1)])
            await asyncio.wait_for(pub.add(address, [_rec(2)]), 2)
            await asyncio.wait_for(second_started.wait(), 5)
            await asyncio.wait_for(pub.add(address, [_rec(3)]), 2)
        finally:
            release.set()
        await _eventually(lambda: len(writes) == 3)
    assert writes[2] - writes[1] >= 0.25
    await _eventually(lambda: _seen(cache, "bg-1") == [1, 2, 3])


async def test_a_window_of_many_short_reads_costs_each_read_alike(cache, monkeypatch):
    # A writer that flushes each line alone hands the reader a chunk a line,
    # thousands inside the budget's window. The budget's bookkeeping must
    # cost each read alike, however many the window already holds, not a
    # pass over all of them. Counted in the samples the window looks at,
    # never in seconds: 10,000 reads, all inside one window, look at about
    # one sample each, where a rescan on each would look at fifty million.
    reads = 10_000
    clock = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(f, "time", SimpleNamespace(
        monotonic=lambda: clock.now, thread_time=lambda: 0.0, time=time.time
    ))
    looked = [0]

    class _Samples(deque):
        """The window's samples, counting each one read."""

        def __getitem__(self, i):
            looked[0] += 1
            return super().__getitem__(i)

        def __iter__(self):
            for sample in super().__iter__():
                looked[0] += 1
                yield sample

    monkeypatch.setattr(f, "deque", _Samples)
    charges = [0]
    real_charge = f._Window.charge

    def charge(self, *args):
        charges[0] += 1
        return real_charge(self, *args)

    monkeypatch.setattr(f._Window, "charge", charge)
    address = _address("bg-many")
    [path] = _paths(address)
    head = f"{NONCE} S 0 0\n{NONCE} B\n==> {path} <==\n".encode()
    count = [0]

    def body(n: int) -> bytes:
        count[0] += 1
        clock.now += 1e-5
        # Lines the parser drops, so the publisher does no work.
        return b"" if count[0] > reads else b"{x\n"

    stream = SimpleNamespace(stdout=_Output(head, body))
    # A bound on a hang only: what the test proves is the count below.
    await asyncio.wait_for(
        _follower(address)._read(stream, progress.TailSplit(NONCE, [path]), [address]), 120
    )
    assert reads * 1e-5 < f.STREAM_WINDOW_S
    assert charges[0] >= reads
    assert looked[0] <= 2 * charges[0]


async def test_what_leaves_the_window_no_longer_counts():
    budget = f.STREAM_BYTES_PER_S * f.STREAM_WINDOW_S
    window = f._Window()
    assert not window.charge(0.0, budget, 0.0)
    assert window.charge(1.0, 1, 0.0)
    # The first read has left the window; the second, a byte, is all it holds.
    assert not window.charge(f.STREAM_WINDOW_S, budget - 1, 0.0)
    assert window.charge(f.STREAM_WINDOW_S + 0.5, 1, 0.0)
