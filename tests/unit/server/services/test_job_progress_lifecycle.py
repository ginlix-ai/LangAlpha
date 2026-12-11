"""Live progress at its edges: a job's end against a late follow, one end
failing among many, a write that fails, the slots a job may keep, a timer
that must not hold a change back, a short call that costs its computer
nothing, a stream that floods, and the manager's cap and cool-down. Runs on
the same in-memory Redis and local-shell computer as the follower's tests.
Neutral placeholder data only.
"""

# The follower's fixtures are imported and named again as parameters.
# ruff: noqa: F811

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.agent.host import JobAddress
from harness.core.sandbox.jobs.progress import MAX_SLOTS, ProgressCursor, ProgressRead
from harness.core.sandbox.jobs.protocol import JobState
from src.server.services import job_progress
from src.server.services.job_progress import audience as audience_module
from src.server.services.job_progress import follower as f
from src.server.services.job_progress import manager as m
from src.server.services.job_progress import pace
from src.server.services.job_progress import publisher as p
from src.server.services.job_progress import registry as r
from src.server.services.job_progress import snapshot
from tests.unit.server.services.test_job_progress_follower import (  # noqa: F401 - fixtures
    COMPUTER,
    THREAD,
    TOKEN,
    _address,
    _ended,
    _eventually,
    _following,
    _HostRuntime,
    _Idle,
    _kept,
    _rec,
    _seen,
    _stopped,
    _write,
    cache,
    computer_at,
    managers,
)

pytestmark = pytest.mark.asyncio


# -- the registry and a job's end ---------------------------------------------


async def test_a_follow_that_lands_after_the_jobs_end_is_refused(cache):
    address = _address("bg-1")
    await job_progress.end_job(address)
    assert not await r.follow(address)
    assert await r.jobs_on(COMPUTER) == {} and await r.followed_computers() == []


async def test_an_end_clears_the_keys_the_follow_stored(cache):
    # The settle names the job from its row, which may lack what the call
    # knew: the end still takes it out of the thread it was followed under.
    await r.follow(_address("bg-1"))
    await job_progress.end_job(JobAddress(**{**_address("bg-1").__dict__, "thread_id": None}))
    assert not cache.client.sets.get(r.thread_key(THREAD))


async def test_one_end_that_fails_does_not_keep_the_others_untold(cache):
    for c in ("bg-1", "bg-2"):
        await r.follow(_address(c))
        await p.Publisher(TOKEN).add(_address(c), [_rec(1)])
    real = cache.client._eval

    def eval_(script, numkeys, *args):
        if script is job_progress._END_LUA and args[0] == r.ended_key("bg-1"):
            raise RuntimeError("script failed")
        return real(script, numkeys, *args)

    with patch.object(cache.client, "_eval", side_effect=eval_):
        await job_progress.end_jobs([_address("bg-1"), _address("bg-2")])
    assert [e.get("ended") for e in cache.client.events("bg-2")][-1] is True
    assert not any(e.get("ended") for e in cache.client.events("bg-1"))


@pytest.mark.parametrize("tell", [True, False])
async def test_an_end_whose_own_script_fails_once_is_tried_again(cache, monkeypatch, tell):
    # The batch goes through but one job's script is refused: that end goes
    # again with the retries, told or not, rather than wait for the reaper.
    monkeypatch.setattr(job_progress, "END_RETRY_S", (0.01, 0.01))
    await r.follow(_address("bg-1"))
    await p.Publisher(TOKEN).add(_address("bg-1"), [_rec(1)])
    real, refused = cache.client._eval, []

    def eval_(script, numkeys, *args):
        if script is job_progress._END_LUA and not refused:
            refused.append(True)
            raise RuntimeError("script refused")
        return real(script, numkeys, *args)

    with patch.object(cache.client, "_eval", side_effect=eval_):
        await job_progress.end_jobs([_address("bg-1")], tell=tell)
        assert refused
        await _eventually(lambda: r.snapshot_key("bg-1") not in cache.client.hashes, timeout=2)
    if tell:
        await _eventually(lambda: len(_ended(cache, "bg-1")) == 1, timeout=2)
    else:
        assert not _ended(cache, "bg-1")


def _failing_once(cache, ops):
    """The next pipeline made only of ``ops`` fails once: before it runs
    (``before``) or after it ran, its reply lost (``after``)."""
    real = cache.client.pipeline
    failed = []

    def pipeline(*, transaction=True):
        pipe = real(transaction=transaction)
        execute = pipe.execute

        async def flaky(raise_on_error=True):
            kinds = {op for op, *_ in pipe.queued}
            if failed or kinds != {ops[0]}:
                return await execute(raise_on_error=raise_on_error)
            failed.append(True)
            if ops[1] == "after":
                await execute(raise_on_error=raise_on_error)
            raise ConnectionError("connection lost")

        pipe.execute = flaky
        return pipe

    return patch.object(cache.client, "pipeline", side_effect=pipeline), failed


async def test_an_end_whose_reply_is_lost_is_still_told(cache, monkeypatch):
    # The script ran, so the job's snapshot is gone and its end claimed, but
    # the reply never came: the same end tried again reads its own claim
    # back, and tells the end it made.
    monkeypatch.setattr(job_progress, "END_RETRY_S", (0.01, 0.01))
    await r.follow(_address("bg-1"))
    await p.Publisher(TOKEN).add(_address("bg-1"), [_rec(1)])
    lost, failed = _failing_once(cache, ("eval", "after"))
    with lost:
        await job_progress.end_jobs([_address("bg-1")])
        assert failed and r.ended_key("bg-1") in cache.client.strings
        await _eventually(lambda: len(_ended(cache, "bg-1")) == 1, timeout=2)
    # Another end of the job, a settle say, claims nothing and tells nothing.
    await job_progress.end_jobs([_address("bg-1")])
    await asyncio.sleep(0.05)
    assert len(_ended(cache, "bg-1")) == 1


async def test_an_end_told_whose_reply_is_lost_goes_out_once(cache, monkeypatch):
    # The end went out on the feed, but the reply never came: the try again
    # must find it went, and send no second end.
    monkeypatch.setattr(job_progress, "END_RETRY_S", (0.01, 0.01, 0.01))
    await r.follow(_address("bg-1"))
    await p.Publisher(TOKEN).add(_address("bg-1"), [_rec(1)])
    lost = []

    def losing(real):
        async def call(*args, **kwargs):
            before = len(_ended(cache, "bg-1"))
            result = await real(*args, **kwargs)
            if not lost and len(_ended(cache, "bg-1")) > before:
                lost.append(True)
                raise ConnectionError("reply lost")
            return result

        return call

    monkeypatch.setattr(cache.client, "eval", losing(cache.client.eval))
    monkeypatch.setattr(cache.client, "publish", losing(cache.client.publish))
    await job_progress.end_jobs([_address("bg-1")])
    await _eventually(lambda: lost, timeout=2)
    await asyncio.wait_for(asyncio.gather(*job_progress._telling), 2)
    assert len(_ended(cache, "bg-1")) == 1


async def test_an_end_whose_stored_address_is_unread_waits_for_it(cache, monkeypatch):
    # The caller names the job without its thread (a row that lacks it): the
    # address the follow stored is what takes it out of its thread and tells
    # the thread's pages. Unread, the end waits for it rather than end the job
    # under an address that would leave both undone.
    monkeypatch.setattr(job_progress, "END_RETRY_S", (0.01, 0.01))
    await r.follow(_address("bg-1"))
    await p.Publisher(TOKEN).add(_address("bg-1"), [_rec(1)])
    unread, failed = _failing_once(cache, ("get", "before"))
    with unread:
        await job_progress.end_jobs([JobAddress(**{**_address("bg-1").__dict__, "thread_id": None})])
        assert failed
        await _eventually(lambda: len(_ended(cache, "bg-1")) == 1, timeout=2)
    assert not cache.client.sets.get(r.thread_key(THREAD))


async def test_an_address_from_a_newer_release_still_reads(cache):
    stored = json.loads(r.encode(_address("bg-1"), 5.0))
    followed = r.decode(json.dumps({**stored, "lane_color": "blue"}))
    assert followed is not None and followed.address == _address("bg-1")


def test_a_ledger_row_addresses_its_job_as_the_main_agents():
    job_ref = _address("bg-1").job_ref
    row = {
        "command_id": "bg-1", "computer_id": COMPUTER, "job_ref": job_ref,
        "conversation_thread_id": THREAD, "workspace_id": "ws-1", "user_id": "user-1",
        "tool_call_id": "call-1", "run_id": None, "status": "running",
    }
    address = job_progress.address_from_row(row)
    assert (address.thread_id, address.agent, address.run_id) == (THREAD, "main", None)
    assert address.job_ref == job_ref


# -- the publisher ----------------------------------------------------------------


async def test_a_change_never_waits_for_a_slots_held_data(cache, monkeypatch):
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.05)
    monkeypatch.setattr(p, "DATA_EVERY_S", 30.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    await pub.add(address, [_rec(1, data={"nav": [1]})])
    await asyncio.sleep(0.06)
    # Its data held back: a timer waits for it, far off.
    await pub.add(address, [_rec(2, data={"nav": [1, 2]})])
    began = time.monotonic()
    await asyncio.sleep(0.06)
    await pub.add(address, [_rec(3, id="other")])
    await _eventually(lambda: "other" in {
        rec["id"] for e in cache.client.events() for rec in e["records"]
    }, timeout=2)
    assert time.monotonic() - began < 1.0
    await pub.close(set())


async def test_a_job_keeps_at_most_its_slots_and_its_snapshot_too(cache, monkeypatch):
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    # Each a stream read of its own, so no reader's cap meets them together.
    for i in range(MAX_SLOTS * 2):
        await pub.add(address, [_rec(1, id=f"s{i}", state="done")])
    fields = cache.client.hashes[r.snapshot_key("bg-1")]
    assert len(fields) == MAX_SLOTS
    assert b"progress/s0" not in fields and f"progress/s{MAX_SLOTS * 2 - 1}".encode() in fields
    # A slot still running is never evicted: past the cap, a new one waits.
    running = p.Publisher(TOKEN)
    for i in range(MAX_SLOTS + 2):
        await running.add(_address("bg-2"), [_rec(1, id=f"r{i}")])
    assert len(cache.client.hashes[r.snapshot_key("bg-2")]) == MAX_SLOTS


class _Reader:
    """One job's reads through a cursor, as a stream (``held`` False) or a
    held read delivers them, handed to the publisher as the follower does."""

    def __init__(self, held: bool) -> None:
        self.held = held
        self.cursor = ProgressCursor()
        self.text = ""

    def take(self, lines):
        if not self.held:
            return self.cursor.take_lines(lines)
        start = max(len(self.text) - 1, 0)
        self.text += "".join(f"{line}\n" for line in lines)
        return self.cursor.take(ProgressRead(self.text[start:], start, len(self.text), 7))

    async def read(self, pub, address, lines, *, live=True):
        taken = self.take(lines)
        await pub.add(address, taken.records, removed=taken.removed, live=live)

    def fields(self) -> set[bytes]:
        """The snapshot's fields the cursor's slots make."""
        return {snapshot.field(slot).encode() for slot in self.cursor._slots}


@pytest.mark.parametrize("held", [False, True], ids=["stream", "held"])
async def test_a_slot_that_ends_in_the_read_that_evicts_it_frees_its_room(
    cache, monkeypatch, held
):
    # Sixteen slots running, read and published. One read then ends the
    # first and opens a new one: the cursor evicts the ended slot for the
    # new, and the publisher must take that removal too, or it holds sixteen
    # running slots and drops the new one for good.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    reader = _Reader(held)
    await reader.read(pub, address, [f'{{"id":"s{i}"}}' for i in range(MAX_SLOTS)])
    await reader.read(pub, address, ['{"id":"s0","state":"done"}', '{"id":"new","done":1}'])
    await reader.read(pub, address, ['{"id":"new","done":2}'])
    fields = cache.client.hashes[r.snapshot_key("bg-1")]
    assert json.loads(fields[b"progress/new"])["done"] == 2
    assert b"progress/s0" not in fields
    # A page holds sixteen running slots too: the event that brings the new
    # one names the slot it evicted, so the page frees the same room.
    opened = next(
        e for e in cache.client.events("bg-1") if any(x["id"] == "new" for x in e["records"])
    )
    assert opened["removed"] == [{"kind": "progress", "id": "s0"}]
    assert [x["id"] for x in opened["records"]] == ["new"]


@pytest.mark.parametrize("held", [False, True], ids=["stream", "held"])
async def test_a_slot_evicted_and_opened_again_in_one_read_keeps_the_new_ones_room(
    cache, monkeypatch, held
):
    # Sixteen running. One read ends s0, opens new (which takes s0's room),
    # ends s1, then opens s0 again (in s1's room). Folded to each slot's
    # last record, s0's end is gone: the publisher must still free its room
    # before new takes it, and end as the cursor ends.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    reader = _Reader(held)
    await reader.read(pub, address, [f'{{"id":"s{i}"}}' for i in range(MAX_SLOTS)])
    await reader.read(pub, address, [
        '{"id":"s0","state":"done"}', '{"id":"new"}', '{"id":"s1","state":"done"}',
        '{"id":"s0","done":1}',
    ])
    fields = cache.client.hashes[r.snapshot_key("bg-1")]
    assert b"progress/new" in fields and b"progress/s1" not in fields
    assert set(fields) == reader.fields()
    # s0 opened again is a new slot: the event drops the old one and takes
    # the new, one replacing the other.
    last = cache.client.events("bg-1")[-1]
    assert {"kind": "progress", "id": "s0"} in last["removed"]
    assert any(x["id"] == "s0" and x["done"] == 1 for x in last["records"])


@pytest.mark.parametrize("held", [False, True], ids=["stream", "held"])
async def test_an_end_written_again_leaves_the_publisher_evicting_as_the_cursor(
    cache, monkeypatch, held
):
    # s0 ends, then s1, then s0's end is written again unchanged. The next
    # new slot must evict the same ended slot in the cursor, the snapshot
    # and the feed.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    reader = _Reader(held)
    await reader.read(pub, address, [f'{{"id":"s{i}"}}' for i in range(MAX_SLOTS)])
    for line in ('{"id":"s0","state":"done"}', '{"id":"s1","state":"done"}',
                 '{"id":"s0","state":"done"}', '{"id":"new"}'):
        await reader.read(pub, address, [line])
    fields = cache.client.hashes[r.snapshot_key("bg-1")]
    assert b"progress/new" in fields
    assert set(fields) == reader.fields()
    (gone,) = cache.client.events("bg-1")[-1]["removed"]
    assert snapshot.field((gone["kind"], gone["id"])).encode() not in fields


async def test_a_snapshot_unread_at_first_shows_nothing_until_it_is_read(cache, monkeypatch):
    # The follower before kept sixteen slots. This one's first read of the
    # snapshot fails: shown says so (a reader takes nothing for the job
    # until it can start from it), the read is tried again on its own, and
    # the job then shows the kept slots, the room they take included.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(p, "RETRY_S", 0.05)
    address = _address("bg-1")
    before = p.Publisher(TOKEN)
    for i in range(MAX_SLOTS):
        await before.add(address, [_rec(1, id=f"s{i}")])
    before.keep_only(set())
    read_kept, failed = p.snapshot.read_kept, []

    async def flaky(command_ids):
        if not failed:
            failed.append(True)
            raise r.ProgressUnavailable("redis blip")
        return await read_kept(command_ids)

    monkeypatch.setattr(p.snapshot, "read_kept", flaky)
    pub = p.Publisher(TOKEN)
    assert await pub.shown(address) is None
    await _eventually(lambda: "bg-1" in pub._jobs, timeout=2)
    assert [rec.id for rec in await pub.shown(address)] == [f"s{i}" for i in range(MAX_SLOTS)]
    await pub.add(address, [_rec(1, id="new")])
    assert b"progress/new" not in cache.client.hashes[r.snapshot_key("bg-1")]
    await pub.close(set())


async def test_data_that_turns_from_a_number_to_a_boolean_is_a_change(cache, monkeypatch):
    # JSON's true is not 1, though Python's True == 1.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(p, "DATA_EVERY_S", 0.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    await pub.add(address, [_rec(1, data={"v": 1})])
    await pub.add(address, [_rec(1, data={"v": True})])
    assert _kept(cache, "bg-1")[-1]["data"] == {"v": True}
    await pub.add(address, [_rec(2, data={"v": 1})])
    await pub.add(address, [_rec(3, data={"v": True})])
    fed = [rec.get("data") for e in cache.client.events("bg-1") for rec in e["records"]]
    assert fed == [{"v": 1}, {"v": True}, {"v": 1}, {"v": True}]
    assert [type(d["v"]) for d in fed] == [int, bool, int, bool]
    await pub.close(set())


async def test_a_slot_evicted_while_its_flush_writes_does_not_break_the_flush(
    cache, monkeypatch
):
    # Sixteen ended slots go out in one flush, held in its snapshot write.
    # Meanwhile a read brings a new slot, which evicts the oldest of them:
    # the flush must still finish, and the next one drop the evicted slot.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    gate, writing = asyncio.Event(), asyncio.Event()
    write = p.snapshot.write

    async def held_write(*args, **kwargs):
        if not gate.is_set():
            writing.set()
            await gate.wait()
        return await write(*args, **kwargs)

    monkeypatch.setattr(p.snapshot, "write", held_write)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    first = asyncio.ensure_future(
        pub.add(address, [_rec(1, id=f"s{i}", state="done") for i in range(MAX_SLOTS)])
    )
    await asyncio.wait_for(writing.wait(), 1)
    second = asyncio.ensure_future(pub.add(address, [_rec(1, id="new")]))
    await asyncio.sleep(0)
    gate.set()
    await asyncio.wait_for(asyncio.gather(first, second), 2)
    fields = cache.client.hashes[r.snapshot_key("bg-1")]
    assert b"progress/new" in fields and b"progress/s0" not in fields
    assert len(fields) == MAX_SLOTS
    await pub.close(set())


async def test_a_slot_evicted_while_its_flush_routes_leaves_the_snapshot_and_is_named(
    cache, monkeypatch
):
    # As above, but the flush is held in its audience read, before any write:
    # the evicted slot must not be written by that flush, and its removal
    # must go out on the feed.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    gate, routing = asyncio.Event(), asyncio.Event()
    pub = p.Publisher(TOKEN)
    route = pub.audience.route

    async def held_route(*args, **kwargs):
        if not gate.is_set():
            routing.set()
            await gate.wait()
        return await route(*args, **kwargs)

    monkeypatch.setattr(pub.audience, "route", held_route)
    address = _address("bg-1")
    first = asyncio.ensure_future(
        pub.add(address, [_rec(1, id=f"s{i}", state="done") for i in range(MAX_SLOTS)])
    )
    await asyncio.wait_for(routing.wait(), 1)
    second = asyncio.ensure_future(pub.add(address, [_rec(1, id="new")]))
    await asyncio.sleep(0)
    gate.set()
    await asyncio.wait_for(asyncio.gather(first, second), 2)
    await _eventually(lambda: b"progress/new" in cache.client.hashes[r.snapshot_key("bg-1")])
    fields = cache.client.hashes[r.snapshot_key("bg-1")]
    assert b"progress/s0" not in fields and len(fields) == MAX_SLOTS
    removed = [x for e in cache.client.events("bg-1") for x in e.get("removed") or ()]
    assert any(x.get("id") == "s0" for x in removed)
    await pub.close(set())


async def test_a_cancel_while_a_flush_writes_never_loses_what_it_took(cache, monkeypatch):
    # A stream starts over when a job joins, cancelling the reader while its
    # add writes. The write must finish: the reread backlog is the same
    # record, which the publisher skips as already shown.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    gate, writing = asyncio.Event(), asyncio.Event()
    write = p.snapshot.write

    async def held_write(*args, **kwargs):
        writing.set()
        await gate.wait()
        return await write(*args, **kwargs)

    monkeypatch.setattr(p.snapshot, "write", held_write)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    reader = asyncio.ensure_future(pub.add(address, [_rec(1)]))
    await asyncio.wait_for(writing.wait(), 1)
    reader.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reader
    gate.set()
    await _eventually(lambda: _seen(cache, "bg-1") == [1], timeout=2)
    # The stream opened again reads the same line as backlog: nothing more.
    await pub.add(address, [_rec(1)], live=False)
    assert [k["done"] for k in _kept(cache, "bg-1")] == [1]
    assert _seen(cache, "bg-1") == [1]
    await pub.close(set())


def _paced_by_the_timer(monkeypatch):
    """The publisher's clock held still, so a second change always waits
    for the pace's timer (a real ``asyncio.sleep``), however late the test
    gets to it, and never flushes, and blocks, in its own ``add``."""
    still = time.monotonic()
    monkeypatch.setattr(p, "time", SimpleNamespace(monotonic=lambda: still, time=time.time))


async def test_close_waits_for_a_paced_flush_still_writing(cache, monkeypatch):
    # The pace's timer flushes a held change, and its snapshot write is
    # slow when the follower stops. close must not return before that write
    # does: the manager gives up the lease after it, and shutdown closes the
    # connections the write still uses.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.05)
    _paced_by_the_timer(monkeypatch)
    gate, writing = asyncio.Event(), asyncio.Event()
    write = p.snapshot.write
    finished = []

    async def held_write(*args, **kwargs):
        if _seen(cache, "bg-1"):  # the first goes at once, unheld
            writing.set()
            await gate.wait()
        result = await write(*args, **kwargs)
        finished.append(result)
        return result

    monkeypatch.setattr(p.snapshot, "write", held_write)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    try:
        await pub.add(address, [_rec(1)])
        await asyncio.wait_for(pub.add(address, [_rec(2)]), 2)  # held for the timer
        await asyncio.wait_for(writing.wait(), 2)
        closing = asyncio.ensure_future(pub.close({"bg-1"}))
        await asyncio.sleep(0.1)
        assert not closing.done()
    finally:
        gate.set()
    await asyncio.wait_for(closing, 2)
    assert finished == [True, True]
    assert _seen(cache, "bg-1") == [1, 2]


async def test_a_cancel_of_close_never_cuts_the_writes_it_drains(cache, monkeypatch):
    # The follower closes its publisher as it ends, and the manager's stop
    # cancels it there: the flush still writing, and close's own last
    # flush, must finish before the cancel goes on.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.05)
    _paced_by_the_timer(monkeypatch)
    gate, writing = asyncio.Event(), asyncio.Event()
    write = p.snapshot.write
    finished = []

    async def held_write(*args, **kwargs):
        if _seen(cache, "bg-1"):  # the first goes at once, unheld
            writing.set()
            await gate.wait()
        result = await write(*args, **kwargs)
        finished.append(result)
        return result

    monkeypatch.setattr(p.snapshot, "write", held_write)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    # Signals, never elapsed time: the drain waiting on the held write, and
    # the caller back waiting on the drain once it took its cancel (it
    # shields the drain again).
    draining, settle = asyncio.Event(), pub._settle

    async def watched_settle():
        if pub._flushes:
            draining.set()
        await settle()

    monkeypatch.setattr(pub, "_settle", watched_settle)
    drains, through = [], p._through_cancels

    async def watched_through(task):
        drains.append(task)
        await through(task)

    monkeypatch.setattr(p, "_through_cancels", watched_through)
    shields, shield = [], asyncio.shield

    def counted_shield(inner):
        if drains and inner is drains[0]:
            shields.append(inner)
        return shield(inner)

    monkeypatch.setattr(p.asyncio, "shield", counted_shield)
    try:
        await pub.add(address, [_rec(1)])
        await asyncio.wait_for(pub.add(address, [_rec(2)]), 2)  # held for the timer
        await asyncio.wait_for(writing.wait(), 2)
        closing = asyncio.ensure_future(pub.close({"bg-1"}))
        await asyncio.wait_for(draining.wait(), 2)
        assert len(shields) == 1
        closing.cancel()
        await _eventually(lambda: len(shields) == 2, timeout=2)
        assert not closing.done() and not drains[0].done()
    finally:
        gate.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(closing, 2)
    assert finished == [True, True]
    assert _seen(cache, "bg-1") == [1, 2]


async def test_a_cancel_that_lands_as_the_drain_ends_is_still_raised():
    # The drain ends in the same turn as the caller's cancel: the caller
    # must still see its cancel, not a return as if nothing happened.
    gate = asyncio.Event()
    drain = asyncio.ensure_future(gate.wait())
    caller = asyncio.ensure_future(p._through_cancels(drain))
    await asyncio.sleep(0)
    gate.set()
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    assert drain.done() and not drain.cancelled()


async def test_a_drain_that_fails_after_the_callers_cancel_still_raises_the_cancel():
    # Cancelled while the drain runs, the caller waits it out; the drain then
    # fails. What goes on is the caller's cancel, the failure retrieved.
    gate = asyncio.Event()

    async def failing() -> None:
        await gate.wait()
        raise RuntimeError("write failed")

    drain = asyncio.ensure_future(failing())
    caller = asyncio.ensure_future(p._through_cancels(drain))
    await asyncio.sleep(0)
    caller.cancel()
    await asyncio.sleep(0)
    assert not caller.done()
    gate.set()
    with pytest.raises(asyncio.CancelledError):
        await caller
    assert drain.done() and isinstance(drain.exception(), RuntimeError)


async def test_an_end_in_a_takeovers_first_batch_frees_its_slot_in_the_kept_snapshot(
    cache, monkeypatch
):
    # The follower before kept sixteen running slots. This one's backlog
    # ends s0 and opens a new slot: the end must reach the kept s0, so the
    # new slot takes its room rather than being turned away.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    address = _address("bg-1")
    before = p.Publisher(TOKEN)
    for i in range(MAX_SLOTS):
        await before.add(address, [_rec(1, id=f"s{i}")])
    before.keep_only(set())
    pub = p.Publisher(TOKEN)
    await pub.add(
        address,
        [_rec(1, id=f"s{i}") for i in range(1, MAX_SLOTS)]
        + [_rec(2, id="s0", state="done"), _rec(1, id="new")],
    )
    await _eventually(lambda: b"progress/new" in cache.client.hashes[r.snapshot_key("bg-1")])
    fields = cache.client.hashes[r.snapshot_key("bg-1")]
    assert len(fields) == MAX_SLOTS and b"progress/s0" not in fields
    await pub.close(set())


async def test_each_change_goes_at_a_newer_time_in_one_millisecond_and_across_a_handover(
    cache, monkeypatch
):
    # A page keeps a slot's record unless a newer one comes: two flushes in
    # one millisecond, and a follower whose clock is behind the one before
    # it, must still each send a time past the last.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    wall = [1000.0]
    monkeypatch.setattr(p, "time", SimpleNamespace(monotonic=time.monotonic, time=lambda: wall[0]))
    address = _address("bg-1")
    pub = p.Publisher(TOKEN)
    await pub.add(address, [_rec(1)])
    await pub.add(address, [_rec(2)])
    await pub.close({"bg-1"})
    wall[0] = 990.0
    after = p.Publisher(TOKEN)
    await after.add(address, [_rec(3)])
    await after.close({"bg-1"})
    times = [e["at"] for e in cache.client.events("bg-1")]
    assert _seen(cache, "bg-1") == [1, 2, 3]
    assert times == sorted(set(times)), times
    assert [k["at"] for k in _kept(cache, "bg-1")] == times


@pytest.mark.parametrize("held", [False, True], ids=["stream", "held"])
async def test_a_reader_that_starts_over_admits_slots_as_the_kept_snapshot_does(
    computer_at, cache, tmp_path, monkeypatch, held
):
    # The follower before kept sixteen running slots, whose lines have since
    # left the file's newest bytes, which hold sixteen other slots the cap
    # turned away. A reader starting over must admit as the snapshot stands:
    # the others are refused while all sixteen run, and s0's end, read after
    # them, still reaches the slot it ends.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    if held:
        computer_at.runtime = _HostRuntime(refuse=True)
    a = _address("bg-a", str(tmp_path))
    before = p.Publisher(TOKEN)
    for i in range(MAX_SLOTS):
        await before.add(a, [_rec(1, id=f"s{i}")])
    before.keep_only(set())
    for i in range(MAX_SLOTS):
        _write(a, f'{{"id":"n{i}","done":1,"total":10}}')
    _write(a, '{"id":"s0","done":10,"total":10,"state":"done"}')
    await r.follow(a)
    task = await _following()
    try:
        await _eventually(lambda: any(
            k["id"] == "s0" and k.get("state") == "done" for k in _kept(cache, "bg-a")
        ))
        fields = cache.client.hashes[r.snapshot_key("bg-a")]
        assert sorted(fields) == sorted(f"progress/s{i}".encode() for i in range(MAX_SLOTS))
        # The end freed room: a new slot now takes it.
        _write(a, '{"id":"later","done":1,"total":10}')
        await _eventually(lambda: b"progress/later" in cache.client.hashes[r.snapshot_key("bg-a")])
        assert b"progress/s0" not in cache.client.hashes[r.snapshot_key("bg-a")]
    finally:
        await _stopped(task)


@pytest.mark.parametrize("held", [False, True], ids=["stream", "held"])
async def test_a_reader_whose_snapshot_reads_late_still_takes_what_the_file_held(
    computer_at, cache, tmp_path, monkeypatch, held
):
    # As above, but the snapshot cannot be read at first, so the new cursor
    # cannot start from it. Whatever the reader got meanwhile must wait for
    # the seed: a cursor that took the sixteen others unseeded would turn
    # s0's end away, and no later seed brings back a line already taken.
    monkeypatch.setattr(p, "RETRY_S", 0.05)
    monkeypatch.setattr(f, "SEED_RETRY_S", 0.05)
    if held:
        computer_at.runtime = _HostRuntime(refuse=True)
    a = _address("bg-a", str(tmp_path))
    before = p.Publisher(TOKEN)
    for i in range(MAX_SLOTS):
        await before.add(a, [_rec(1, id=f"s{i}")])
    before.keep_only(set())
    for i in range(MAX_SLOTS):
        _write(a, f'{{"id":"n{i}","done":1,"total":10}}')
    _write(a, '{"id":"s0","done":10,"total":10,"state":"done"}')
    read_kept, failed = p.snapshot.read_kept, []

    async def flaky(command_ids):
        if len(failed) < 2:
            failed.append(True)
            raise r.ProgressUnavailable("redis blip")
        return await read_kept(command_ids)

    monkeypatch.setattr(p.snapshot, "read_kept", flaky)
    await r.follow(a)
    task = await _following()
    try:
        await _eventually(lambda: any(
            k["id"] == "s0" and k.get("state") == "done" for k in _kept(cache, "bg-a")
        ))
        fields = cache.client.hashes[r.snapshot_key("bg-a")]
        assert sorted(fields) == sorted(f"progress/s{i}".encode() for i in range(MAX_SLOTS))
        _write(a, '{"id":"later","done":1,"total":10}')
        await _eventually(lambda: b"progress/later" in cache.client.hashes[r.snapshot_key("bg-a")])
        fields = cache.client.hashes[r.snapshot_key("bg-a")]
        assert b"progress/s0" not in fields and len(fields) == MAX_SLOTS
    finally:
        await _stopped(task)


@pytest.mark.parametrize("held", [False, True], ids=["stream", "held"])
async def test_a_reader_starting_over_on_an_unchanged_file_replaces_no_slot(
    computer_at, cache, tmp_path, held
):
    # Fifteen slots run; a ended, then b ended and evicted it. A reader that
    # starts over is seeded with the slots shown, b among them, and reads a
    # then b again from the file: b stays the slot it was, neither removed
    # nor sent again.
    if held:
        computer_at.runtime = _HostRuntime(refuse=True)
    a = _address("bg-a", str(tmp_path))
    before, cursor = p.Publisher(TOKEN), ProgressCursor()
    lines = [
        *(f'{{"id":"r{i}","done":1,"total":10}}' for i in range(MAX_SLOTS - 1)),
        '{"id":"a","done":10,"total":10,"state":"done"}',
        '{"id":"b","done":10,"total":10,"state":"done"}',
    ]
    for line in lines:
        _write(a, line)
        taken = cursor.take_lines([line])
        await before.add(a, taken.records, removed=taken.removed)
    await before.close({"bg-a"})
    shown = {k["id"] for k in _kept(cache, "bg-a")}
    assert "b" in shown and b"progress/a" not in cache.client.hashes[r.snapshot_key("bg-a")]
    sent = len(cache.client.events("bg-a"))
    await r.follow(a)
    task = await _following()
    try:
        _write(a, '{"id":"r0","done":2,"total":10}')
        await _eventually(lambda: any(
            rec["id"] == "r0" and rec["done"] == 2
            for e in cache.client.events("bg-a")[sent:]
            for rec in e["records"]
        ))
        after = cache.client.events("bg-a")[sent:]
        assert not any(e.get("removed") for e in after)
        assert [rec["id"] for e in after for rec in e["records"]] == ["r0"]
    finally:
        await _stopped(task)


async def test_slots_opened_and_evicted_while_no_write_goes_leave_no_removals(cache, monkeypatch):
    # Who may see the job cannot be read, so nothing is written, while the
    # job opens slot after slot: a slot that never left the publisher is
    # simply dropped when evicted, so nothing piles up to remove.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(p, "RETRY_S", 30.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    real_route = pub.audience.route
    unread = AsyncMock(side_effect=audience_module.AudienceUnread("organization"))
    monkeypatch.setattr(pub.audience, "route", unread)
    await pub.add(address, [_rec(1, id=f"s{i}", state="done") for i in range(MAX_SLOTS)])
    for i in range(MAX_SLOTS, 3 * MAX_SLOTS):
        await pub.add(address, [_rec(1, id=f"s{i}", state="done")])
    # Tried once, the rest held for the retry, which never comes here.
    assert unread.await_count == 1
    assert pub._jobs["bg-1"].evicted == {}
    monkeypatch.setattr(pub.audience, "route", real_route)
    await pub.close({"bg-1"})
    [event] = cache.client.events("bg-1")
    assert not event.get("removed")
    assert {rec["id"] for rec in event["records"]} == {f"s{i}" for i in range(2 * MAX_SLOTS, 3 * MAX_SLOTS)}


async def test_a_failed_write_of_held_data_backs_off_and_close_stops_its_retry(
    cache, monkeypatch
):
    # Only held-back data is owed, and Redis fails slowly, past the pace.
    # The retry waits RETRY_S as any failed write's does, rather than go
    # again at once from inside the failed flush, and close stops it: the
    # manager must free the follower while Redis is still down. The
    # publisher's clock moves only when the test moves it, so the second add
    # falls inside the data window and the retry's deadline is read, not
    # waited for, however late the test gets to each step.
    clock = [1000.0]
    monkeypatch.setattr(p, "time", SimpleNamespace(monotonic=lambda: clock[0], time=time.time))
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.01)
    monkeypatch.setattr(p, "DATA_EVERY_S", 0.1)
    monkeypatch.setattr(p, "RETRY_S", 1.0)
    write = p.snapshot.write
    failing, attempts = False, []

    async def flaky_write(*args, **kwargs):
        if not failing:
            return await write(*args, **kwargs)
        attempts.append(clock[0])
        await asyncio.sleep(0.05)
        return None

    monkeypatch.setattr(p.snapshot, "write", flaky_write)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")

    def fed():
        return [rec.get("data") for e in cache.client.events() for rec in e["records"]]

    await pub.add(address, [_rec(1, data={"nav": [1]})])
    clock[0] += 0.02  # past the pace, inside the data window
    await pub.add(address, [_rec(2, data={"nav": [1, 2]})])
    assert fed() == [{"nav": [1]}, None]
    job = pub._jobs["bg-1"]
    assert job.timer is not None and job.timer_at == pytest.approx(1000.1)
    failing = True  # the held data's own write fails
    clock[0] += 0.1
    await _eventually(lambda: attempts and job.timer is not None, timeout=2)
    # Tried once, and again only RETRY_S after it, never at once.
    assert attempts == [pytest.approx(1000.12)]
    assert job.timer_at == pytest.approx(1000.12 + p.RETRY_S)
    retry = job.timer
    await asyncio.wait_for(pub.close({"bg-1"}), 1)
    await asyncio.sleep(0)
    assert retry.cancelled() and pub._jobs == {}
    assert len(attempts) == 2  # close's own last try


async def test_a_failed_write_holds_every_later_change_to_its_retry(cache, monkeypatch):
    # Redis is down. A change past the pace but before the retry, and one
    # made while the failed write was still under way, must wait for the
    # retry rather than write at the pace into the outage. The clock moves
    # only when the test moves it.
    clock = [1000.0]
    monkeypatch.setattr(p, "time", SimpleNamespace(monotonic=lambda: clock[0], time=time.time))
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.25)
    monkeypatch.setattr(p, "RETRY_S", 1.0)
    attempts, gate, writing = [], asyncio.Event(), asyncio.Event()

    async def failing_write(*args, **kwargs):
        attempts.append(clock[0])
        if len(attempts) == 1:
            writing.set()
            await gate.wait()
        return None

    monkeypatch.setattr(p.snapshot, "write", failing_write)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    first = asyncio.ensure_future(pub.add(address, [_rec(1)]))
    await asyncio.wait_for(writing.wait(), 2)
    # A change while the write is under way arms the pace's timer.
    await pub.add(address, [_rec(2)])
    job = pub._jobs["bg-1"]
    assert job.timer_at == pytest.approx(1000.25)
    gate.set()
    await asyncio.wait_for(first, 2)
    assert job.timer_at == pytest.approx(1000.0 + p.RETRY_S)
    # Past the pace, before the retry: held for it.
    clock[0] += 0.5
    await pub.add(address, [_rec(3)])
    assert attempts == [1000.0] and job.timer_at == pytest.approx(1000.0 + p.RETRY_S)
    await pub.close(set())


async def test_data_back_to_what_the_feed_last_sent_goes_out_when_a_read_may_show_other(
    cache, monkeypatch
):
    # A goes on the feed; B, inside the window, only to the snapshot, which
    # a page's progress read may show. Back to A, the feed must send A: a
    # page showing B would keep it, since a record without data keeps the
    # slot's last.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(p, "DATA_EVERY_S", 0.2)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")

    def fed():
        return [rec.get("data") for e in cache.client.events("bg-1") for rec in e["records"]]

    await pub.add(address, [_rec(1, data={"nav": [1]})])
    await pub.add(address, [_rec(2, data={"nav": [2]})])
    assert _kept(cache, "bg-1")[-1]["data"] == {"nav": [2]}
    await pub.add(address, [_rec(3, data={"nav": [1]})])
    await _eventually(lambda: fed()[-1] == {"nav": [1]} and len(fed()) == 4, timeout=2)
    assert fed() == [{"nav": [1]}, None, None, {"nav": [1]}]
    # Once sent, the same data again is no news.
    await pub.add(address, [_rec(4, data={"nav": [1]})])
    assert fed()[-1] is None
    await pub.close(set())


async def test_data_held_back_when_the_computer_changes_hands_still_goes_out(cache, monkeypatch):
    # The first follower sends a slot's data, then holds a newer one back
    # inside the window, and loses the computer. The next takes the slot from
    # the snapshot, which has the newer data, and must not count it as sent.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(p, "DATA_EVERY_S", 30.0)
    address = _address("bg-1")
    first = p.Publisher(TOKEN)
    await first.add(address, [_rec(1, data={"nav": [1]})])
    await first.add(address, [_rec(2, data={"nav": [1, 2]})])
    sent = [rec.get("data") for e in cache.client.events("bg-1") for rec in e["records"]]
    assert sent == [{"nav": [1]}, None]
    first.keep_only(set())
    second = p.Publisher(TOKEN)
    # Its stream starts over: the backlog says nothing new.
    await second.add(address, [_rec(2, data={"nav": [1, 2]})], live=False)
    assert len(cache.client.events("bg-1")) == 2
    await second.add(address, [_rec(3)])
    last = cache.client.events("bg-1")[-1]["records"][0]
    assert (last["done"], last.get("data")) == (3, {"nav": [1, 2]})
    await second.close(set())


async def test_an_audience_read_that_hangs_never_holds_a_flush_or_close(cache, monkeypatch):
    # The shared workspace's organization is read on a connection that hangs:
    # the read is given up as unread, so the flush that waits for it under
    # the job's lock ends, nothing goes out, and close is not held by it.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(p, "RETRY_S", 30.0)
    monkeypatch.setattr(audience_module, "AUDIENCE_READ_S", 0.1)

    async def hung(workspace_id):
        await asyncio.Event().wait()

    with patch("src.server.services.shared_workspaces.access.shared_org_of", new=hung):
        pub = p.Publisher(TOKEN)
        await asyncio.wait_for(pub.add(_address("bg-1"), [_rec(1)]), 2)
        assert cache.client.published == [] and _kept(cache, "bg-1") == []
        await asyncio.wait_for(pub.close({"bg-1"}), 2)
    assert cache.client.published == []


async def test_a_write_that_fails_counts_nothing_as_shown_and_goes_again(cache, monkeypatch):
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(p, "RETRY_S", 0.05)
    # The snapshot reads, so the job is open; its first write fails (None),
    # the next goes through.
    real, writes = p.snapshot.write, []

    async def flaky(*args, **kwargs):
        writes.append(1)
        if len(writes) == 1:
            return None
        return await real(*args, **kwargs)

    monkeypatch.setattr(p.snapshot, "write", flaky)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    await pub.add(address, [_rec(1)])
    assert len(writes) == 1
    assert cache.client.published == [] and _kept(cache, "bg-1") == []
    # No further add: the same update goes again by itself.
    await _eventually(lambda: _seen(cache, "bg-1") == [1], timeout=2)
    assert [k["done"] for k in _kept(cache, "bg-1")] == [1]
    await pub.close(set())


async def test_a_line_written_again_unchanged_goes_out_once_a_heartbeat(cache, monkeypatch):
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    with patch.object(p.time, "time", return_value=100.0):
        await pub.add(address, [_rec(5)])
    with patch.object(p.time, "time", return_value=110.0):
        await pub.add(address, [_rec(5)])
    assert _seen(cache, "bg-1") == [5]
    # Past the heartbeat: sent again, and its time moves.
    with patch.object(p.time, "time", return_value=100.0 + p.HEARTBEAT_S):
        await pub.add(address, [_rec(5)])
    assert _seen(cache, "bg-1") == [5, 5]
    assert cache.client.events("bg-1")[-1]["at"] == 100.0 + p.HEARTBEAT_S
    # What a file already held says nothing of its writer now: never again.
    with patch.object(p.time, "time", return_value=200.0):
        await pub.add(address, [_rec(5)], live=False)
    assert _seen(cache, "bg-1") == [5, 5]


# -- the follower -----------------------------------------------------------------


async def test_a_short_call_costs_its_computer_nothing(computer_at, cache, tmp_path, monkeypatch):
    monkeypatch.setattr(f, "JOIN_AFTER_S", 0.5)
    # The follower's wall clock stands at the follow, so the job is inside
    # its grace however long the test takes.
    now = time.time()
    monkeypatch.setattr(f, "time", SimpleNamespace(
        time=lambda: now, monotonic=time.monotonic, thread_time=time.thread_time
    ))
    monkeypatch.setattr(r, "time", SimpleNamespace(time=lambda: now))
    seen = asyncio.Event()
    jobs_on = r.jobs_on

    async def watched(computer_id):
        found = await jobs_on(computer_id)
        if found:
            seen.set()
        return found

    monkeypatch.setattr(r, "jobs_on", watched)
    a = _address("bg-a", str(tmp_path))
    await r.follow(a)
    task = await _following()
    try:
        await asyncio.wait_for(seen.wait(), 5)
        await job_progress.end_job(a)
        await asyncio.wait_for(task, 5)
    finally:
        await _stopped(task)
    assert computer_at.runtime.opened == 0 and computer_at.runtime.execs == 0


async def test_a_job_that_leaves_never_restarts_the_stream(computer_at, cache, tmp_path):
    a, b = _address("bg-a", str(tmp_path)), _address("bg-b", str(tmp_path))
    await r.follow(a)
    await r.follow(b)
    task = await _following()
    try:
        _write(a, "[dl] 1/10")
        await _eventually(lambda: _seen(cache, "bg-a") == [1])
        await job_progress.end_job(b)
        _write(b, "[dl] 9/10")
        _write(a, "[dl] 2/10")
        await _eventually(lambda: _seen(cache, "bg-a") == [1, 2])
        assert computer_at.runtime.opened == 1
        # Opened so as never to keep the computer up.
        assert computer_at.runtime.kept_awake == [False]
        assert _seen(cache, "bg-b") == []
    finally:
        await _stopped(task)


async def test_a_job_due_while_a_stream_waits_to_open_gives_that_open_up(
    computer_at, cache, tmp_path, monkeypatch
):
    # The stream over A waits for its turn in the budget when B becomes due:
    # the open over A alone is given up, and the next opens over both, at
    # once, rather than after an open and a close of one no longer wanted.
    a, b = _address("bg-a", str(tmp_path)), _address("bg-b", str(tmp_path))
    waiting, calls = asyncio.Event(), []
    real_open = pace.PACER.open

    async def open_after_b(p_, *, ticked=False):
        calls.append(ticked)
        if len(calls) == 1:
            waiting.set()
            await asyncio.Event().wait()  # the budget never has room for it
        await real_open(p_, ticked=ticked)

    monkeypatch.setattr(pace.PACER, "open", open_after_b)
    await r.follow(a)
    task = await _following()
    try:
        await asyncio.wait_for(waiting.wait(), 5)
        await r.follow(b)
        await _eventually(lambda: computer_at.runtime.opened >= 1, timeout=3)
        [script] = computer_at.runtime.stream_scripts
        assert a.job_ref["state_dir"] in script and b.job_ref["state_dir"] in script
        _write(b, "[dl] 5/10")
        await _eventually(lambda: _seen(cache, "bg-b") == [5])
        assert computer_at.runtime.opened == 1
    finally:
        await _stopped(task)


async def test_a_job_that_left_is_not_read_again_by_held_reads(
    computer_at, cache, tmp_path
):
    a, b = _address("bg-a", str(tmp_path)), _address("bg-b", str(tmp_path))
    _write(a, "[dl] 1/10")
    _write(b, "[up] 1/10")
    await r.follow(a)
    await r.follow(b)
    runtime = computer_at.runtime
    with patch.object(f.Pace, "of", return_value=pace.Pace(1.0, 20.0, stream=False)):
        task = await _following()
        try:
            await _eventually(lambda: _seen(cache, "bg-a") == [1] and _seen(cache, "bg-b") == [1])
            await job_progress.end_job(b)
            # Seen gone by the follower, then a write that ends the read
            # under way, which still named it.
            await asyncio.sleep(f.DISCOVER_S * 4)
            _write(a, "[dl] 2/10")
            await _eventually(lambda: _seen(cache, "bg-a") == [1, 2])
            # The read after it names A alone.
            await _eventually(
                lambda: b.job_ref["state_dir"] not in runtime.exec_scripts[-1], timeout=3
            )
            assert a.job_ref["state_dir"] in runtime.exec_scripts[-1]
        finally:
            await _stopped(task)


async def test_a_job_that_left_during_a_held_read_has_its_part_left_unparsed(
    computer_at, cache, tmp_path, monkeypatch
):
    a, b = _address("bg-a", str(tmp_path)), _address("bg-b", str(tmp_path))
    _write(a, "[dl] 1/10")
    _write(b, "[up] 1/10")
    taken = []
    real_take = ProgressCursor.take

    def spy(self, read, **kwargs):
        got = real_take(self, read, **kwargs)
        taken.extend((x.id, x.done) for x in got.records)
        return got

    monkeypatch.setattr(ProgressCursor, "take", spy)
    # The read that carries B's new line returns only after the follower has
    # seen B leave: the read under way when a job leaves.
    holding = asyncio.Event()
    real_read = f.Follower._held_read

    async def read_outliving_b(self, runtime, pace_, refs, cursors, hold):
        got = await real_read(self, runtime, pace_, refs, cursors, hold)
        if "bg-b" in got and "9/10" in got["bg-b"].text:
            holding.set()
            while "bg-b" in self._followed:
                await asyncio.sleep(0.02)
        return got

    monkeypatch.setattr(f.Follower, "_held_read", read_outliving_b)
    await r.follow(a)
    await r.follow(b)
    with patch.object(f.Pace, "of", return_value=pace.Pace(1.0, 20.0, stream=False)):
        task = await _following()
        try:
            await _eventually(lambda: _seen(cache, "bg-a") == [1] and _seen(cache, "bg-b") == [1])
            # B's line lands in a read that still names it, held there.
            _write(b, "[up] 9/10")
            _write(a, "[dl] 2/10")
            await asyncio.wait_for(holding.wait(), 5)
            await job_progress.end_job(b)
            await _eventually(lambda: _seen(cache, "bg-a") == [1, 2])
            assert _seen(cache, "bg-b") == [1]
            assert ("up", 9) not in taken
        finally:
            await _stopped(task)


async def test_a_stream_opened_again_at_its_life_leaves_out_a_job_that_left(
    computer_at, cache, tmp_path, monkeypatch
):
    # Every clean end counts as the stream's life running out.
    monkeypatch.setattr(f, "STREAM_LIFE_S", 30)
    a, b = _address("bg-a", str(tmp_path)), _address("bg-b", str(tmp_path))
    await r.follow(a)
    await r.follow(b)
    runtime = computer_at.runtime
    follower = f.Follower(COMPUTER, TOKEN)
    task = asyncio.ensure_future(follower.run())
    try:
        _write(a, "[dl] 1/10")
        await _eventually(lambda: _seen(cache, "bg-a") == [1])
        await job_progress.end_job(b)
        # Discovery has dropped B: only then does the stream's end reopen it.
        await _eventually(lambda: "bg-b" not in follower._followed, timeout=3)
        assert runtime.opened == 1
        # Its life runs out: the stream ends cleanly and is opened again.
        await runtime.streams[0].close()
        await _eventually(lambda: runtime.opened == 2)
        assert a.job_ref["state_dir"] in runtime.stream_scripts[1]
        assert b.job_ref["state_dir"] not in runtime.stream_scripts[1]
    finally:
        await _stopped(task)


async def test_a_flooding_stream_moves_its_computer_to_held_reads(
    computer_at, cache, tmp_path, monkeypatch
):
    monkeypatch.setattr(f, "STREAM_BYTES_PER_S", 1024)
    monkeypatch.setattr(f, "STREAM_WINDOW_S", 1.0)
    a = _address("bg-a", str(tmp_path))
    await r.follow(a)
    task = await _following()
    try:
        # A line the stream carries proves its size probe has run, so what
        # follows is past its backlog, which the budget does not count.
        _write(a, "[dl] 1/10")
        await _eventually(lambda: 1 in _seen(cache, "bg-a"), timeout=5)
        # Far more than the budget, then a record.
        _write(a, "x" * 64 * 1024)
        _write(a, "[dl] 4/10")
        await _eventually(lambda: computer_at.runtime.execs > 0, timeout=5)
        await _eventually(lambda: 4 in _seen(cache, "bg-a"), timeout=5)
        assert all(s.returncode is not None for s in computer_at.runtime.streams)
    finally:
        await _stopped(task)


async def test_a_reap_that_hangs_never_holds_a_new_job_back(computer_at, cache, monkeypatch):
    # The reap asks the computer, an exec of up to half a minute; meanwhile a
    # job joins, and the registry must still be read every second.
    monkeypatch.setattr(f, "DISCOVER_S", 0.01)
    monkeypatch.setattr(f, "REAP_S", 0.0)
    monkeypatch.setattr(f, "JOIN_AFTER_S", 0.0)
    monkeypatch.setattr(f, "REAP_AFTER_S", -60.0)
    asked = asyncio.Event()

    async def hung(*args, **kwargs):
        asked.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(f.jobs, "read_job_states", hung)
    old = _address("bg-old")
    await r.follow(old)
    follower = f.Follower(COMPUTER, TOKEN)
    follower._followed = {"bg-old": r.Followed(old, time.time())}
    covered = dict(follower._followed)
    changed = asyncio.Event()
    watch = asyncio.ensure_future(follower._discover(covered, changed))
    try:
        await asyncio.wait_for(asked.wait(), 2)
        await r.follow(_address("bg-new"))
        await asyncio.wait_for(changed.wait(), 2)
    finally:
        watch.cancel()
        await asyncio.gather(watch, return_exceptions=True)
        follower._reaping.cancel()
        await asyncio.gather(follower._reaping, return_exceptions=True)
    assert "bg-new" in follower._followed


async def test_a_reap_under_way_outlives_the_read_a_joining_job_starts_over(
    computer_at, cache, monkeypatch
):
    # A slow computer: its reap takes longer than jobs take to join. Each
    # join ends the read session; the reap must finish all the same.
    monkeypatch.setattr(f, "DISCOVER_S", 0.01)
    monkeypatch.setattr(f, "REAP_S", 0.0)
    monkeypatch.setattr(f, "JOIN_AFTER_S", 0.0)
    monkeypatch.setattr(f, "REAP_AFTER_S", -60.0)
    asked, answer = asyncio.Event(), asyncio.Event()
    ended = JobState(found=True, exit_code=0, vanished=False, tail="")

    async def slow(*args, **kwargs):
        asked.set()
        await answer.wait()
        return {"bg-old": ended}

    monkeypatch.setattr(f.jobs, "read_job_states", slow)
    old = _address("bg-old")
    await r.follow(old)
    follower = f.Follower(COMPUTER, TOKEN)
    follower._followed = {"bg-old": r.Followed(old, time.time())}
    changed = asyncio.Event()
    watch = asyncio.ensure_future(follower._discover(dict(follower._followed), changed))
    try:
        await asyncio.wait_for(asked.wait(), 2)
        await r.follow(_address("bg-new"))
        await asyncio.wait_for(changed.wait(), 2)
        await asyncio.wait_for(watch, 2)
        # The session is over; its reap is not.
        assert not follower._reaping.done()
        answer.set()
        await asyncio.wait_for(follower._reaping, 2)
    finally:
        watch.cancel()
        follower._reaping.cancel()
        await asyncio.gather(watch, follower._reaping, return_exceptions=True)
    assert r.ended_key("bg-old") in cache.client.strings


async def test_reads_that_do_not_wait_start_inside_the_budget(cache, monkeypatch):
    # Five computers turn to held reads at once on a budget of two execs a
    # second. Each first read is an exec at once, so two start and the rest
    # wait their turn. The pacer's clock stands still: no turn comes.
    pacer = pace.Pacer()
    monkeypatch.setattr(f, "PACER", pacer)
    monkeypatch.setattr(pace, "time", SimpleNamespace(monotonic=lambda: 1000.0))
    started: list[int] = []

    async def read_progress(exec_fn, jobs, *, hold_s=0, tick_s=1, admit=None):
        await admit()
        started.append(hold_s)
        await asyncio.Event().wait()

    monkeypatch.setattr(f.jobs, "read_progress", read_progress)
    held = pace.Pace(tick_s=1.0, budget=2.0, stream=False)
    polls = []
    for i in range(5):
        address = _address(f"bg-{i}", computer=f"comp-{i}")
        follower = f.Follower(f"comp-{i}", TOKEN)
        covered = {address.command_id: r.Followed(address, time.time())}
        follower._followed = dict(covered)
        polls.append(asyncio.ensure_future(
            follower._poll(SimpleNamespace(exec=None), held, covered, asyncio.Event())
        ))
    try:
        for _ in range(20):
            await asyncio.sleep(0)
        assert started == [0, 0]
    finally:
        for poll in polls:
            poll.cancel()
        await asyncio.gather(*polls, return_exceptions=True)


async def test_a_read_waiting_out_a_long_tick_takes_its_turn_when_it_starts(
    cache, monkeypatch
):
    # A tick longer than the hold is waited out before the exec. The read's
    # turn in the budget is taken as the exec starts, not before the wait,
    # or it starts unpaced alongside opens admitted meanwhile.
    times: dict[str, float] = {}

    class Pacer(pace.Pacer):
        async def open(self, pace_, *, ticked=False):
            await super().open(pace_, ticked=ticked)
            times["admitted"] = time.monotonic()

    async def exec_fn(script, timeout):
        times["exec"] = time.monotonic()
        raise ConnectionError("enough")

    monkeypatch.setattr(f, "PACER", Pacer())
    held = pace.Pace(tick_s=2.0, budget=100.0, stream=False)
    address = _address("bg-1")
    began = time.monotonic()
    with pytest.raises(ConnectionError):
        await f.Follower(COMPUTER, TOKEN)._held_read(
            SimpleNamespace(exec=exec_fn),
            held,
            {"bg-1": f._ref(address)},
            {"bg-1": ProgressCursor()},
            1.0,
        )
    assert times["exec"] - began >= 1.9
    assert 0 <= times["exec"] - times["admitted"] < 0.5


async def test_held_reads_that_fail_back_off_and_go_on(computer_at, cache, tmp_path, monkeypatch):
    monkeypatch.setattr(f, "READ_BACKOFF_S", (0.01,))
    computer_at.runtime = _HostRuntime(refuse=True)
    real = computer_at.runtime.exec
    failing = [2]

    async def exec_(script, timeout=None):
        if failing[0]:
            failing[0] -= 1
            raise ConnectionError("exec refused")
        return await real(script, timeout)

    computer_at.runtime.exec = exec_
    a = _address("bg-a", str(tmp_path))
    _write(a, "[dl] 3/10")
    await r.follow(a)
    task = await _following()
    try:
        await _eventually(lambda: _seen(cache, "bg-a") == [3])
        assert failing[0] == 0 and not task.done()
    finally:
        await _stopped(task)


async def test_a_computer_whose_runtime_never_comes_is_given_up(computer_at, cache, tmp_path, monkeypatch):
    monkeypatch.setattr(f, "STREAM_BACKOFF_S", (0.0,))
    tries = []

    def broken(computer):
        tries.append(1)
        raise ConnectionError("no runtime")

    await r.follow(_address("bg-a", str(tmp_path)))
    with patch("src.server.services.commands.control.computer_jobs_runtime", new=broken):
        drained = await asyncio.wait_for(f.Follower(COMPUTER, TOKEN).run(), 5)
    assert drained is False and len(tries) == f.RUNTIME_FAILURES


async def test_a_job_with_no_directory_yet_is_not_reaped(computer_at, cache, tmp_path, monkeypatch):
    monkeypatch.setattr(f, "REAP_S", 0.05)
    monkeypatch.setattr(f, "REAP_AFTER_S", 0.0)
    a = _address("bg-a", str(tmp_path))
    await r.follow(a)
    missing = JobState(found=False, exit_code=None, vanished=False, tail="")
    read = AsyncMock(return_value={"bg-a": missing})
    with patch.object(f.jobs, "read_job_states", new=read):
        task = await _following()
        try:
            # A second read means the first reap ran to its end, with the
            # missing directory read and the job still followed.
            await _eventually(lambda: read.await_count >= 2, timeout=5)
        finally:
            await _stopped(task)
    # Its launch may take minutes before the directory exists.
    assert set(await r.jobs_on(COMPUTER)) == {"bg-a"}


# -- the manager --------------------------------------------------------------------


async def test_pokes_together_never_pass_the_cap(managers, monkeypatch):
    one, _ = managers
    one._task = asyncio.ensure_future(asyncio.Event().wait())
    capped = SimpleNamespace(progress_followers_max=1)
    # The first lease stays being taken while the other pokes run, so only
    # the lease in progress can be what holds their place under the cap.
    gate, attempts = asyncio.Event(), []

    async def take(computer_id, token):
        attempts.append(computer_id)
        await gate.wait()
        return True

    monkeypatch.setattr(r, "take_lease", take)
    try:
        with patch.object(m, "sandbox_settings", return_value=capped):
            for computer_id in ("comp-1", "comp-2", "comp-3"):
                one.poke(computer_id)
            # The two refused pokes are done; the first is still taking its lease.
            await _eventually(lambda: len(one._pokes) == 1)
            assert attempts == ["comp-1"] and not one.following
            gate.set()
            await asyncio.gather(*list(one._pokes))
        assert attempts == ["comp-1"]
        assert one.following == {"comp-1"}
    finally:
        await one.stop()


async def test_a_lease_still_being_taken_at_shutdown_starts_nothing(managers, cache, monkeypatch):
    # A poke is taking a computer's lease (a slow Redis) as the worker shuts
    # down: stop must cancel it there and wait for it, so it neither takes
    # the lease nor starts a follower once stop returned.
    one, _ = managers
    gate, entered, cancelled = asyncio.Event(), asyncio.Event(), []
    take = r.take_lease

    async def slow_take(computer_id, token):
        entered.set()
        try:
            await gate.wait()
        except asyncio.CancelledError:
            cancelled.append(computer_id)
            raise
        return await take(computer_id, token)

    monkeypatch.setattr(r, "take_lease", slow_take)
    one.start()
    one.poke(COMPUTER)
    [poke] = one._pokes
    await asyncio.wait_for(entered.wait(), 2)
    try:
        await asyncio.wait_for(one.stop(), 2)
        # Joined: done when stop returned, cut off inside the take.
        assert poke.done() and cancelled == [COMPUTER]
        gate.set()
        assert not one.following and _Idle.runs == []
        assert cache.holder(r.lease_key(COMPUTER)) is None
    finally:
        gate.set()
        await one.stop()


async def test_a_follower_that_ran_out_of_jobs_does_not_cool_down(managers, monkeypatch):
    one, _ = managers

    class _Drained:
        def __init__(self, computer_id, token):
            pass

        async def run(self):
            return True

    monkeypatch.setattr(m, "Follower", _Drained)
    try:
        await one._try(COMPUTER)
        await _eventually(lambda: not one.following, timeout=1)
        assert COMPUTER not in one._cooling
    finally:
        await one.stop()
