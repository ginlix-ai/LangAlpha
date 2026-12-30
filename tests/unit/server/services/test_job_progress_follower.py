"""Running jobs' live progress, followed one computer at a time.

The registry says which jobs are followed where; one worker holds each
computer's lease and runs its follower, which streams every followed file
through one ``tail -F`` (or reads them by held reads where it cannot) and
publishes each job's changed slots, the first at once and then coalesced. A
job's end is final: nothing goes out for it after. The follower here runs the
real stream and read scripts in a local shell over job directories in a temp
dir, against an in-memory Redis that runs the progress scripts. Neutral
placeholder data only.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import time
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.agent.host import JobAddress
from harness.core.sandbox.jobs.protocol import JobState, ProgressRecord
from harness.core.sandbox.runtime import ExecResult
from src.server.ports import thread_lifecycle_feed
from src.server.services import job_progress
from src.server.services.job_progress import follower as f
from src.server.services.job_progress import manager as m
from src.server.services.job_progress import publisher as p
from src.server.services.job_progress import registry as r
from src.server.services.job_progress import snapshot
from src.server.services.job_progress.pace import Pace
from tests.unit.server.services.job_progress_fakes import Cache

pytestmark = pytest.mark.asyncio

COMPUTER = "comp-1"
THREAD = "thread-1"
TOKEN = "lease-1"
_PATH = "/usr/bin:/bin:/usr/sbin:/sbin"


@pytest.fixture
def cache():
    c = Cache()
    with (
        patch.object(r, "get_cache_client", return_value=c),
        patch.object(thread_lifecycle_feed, "get_cache_client", return_value=c),
        patch(
            "src.server.services.shared_workspaces.access.shared_org_of",
            new=AsyncMock(return_value=None),
        ),
    ):
        c.client.strings[r.lease_key(COMPUTER)] = TOKEN.encode()
        yield c


def _address(command_id, root=None, *, thread=THREAD, computer=COMPUTER) -> JobAddress:
    state = f"{root or '/r'}/jobs/{command_id}"
    if root is not None:
        os.makedirs(state, exist_ok=True)
    return JobAddress(
        command_id=command_id,
        computer_id=computer,
        job_ref={
            "command_id": command_id,
            "state_dir": state,
            "log_path": f"{state}.log",
            "trace_path": f"{state}.trace",
            "log_relpath": f"{command_id}.log",
        },
        thread_id=thread,
        workspace_id="ws-1",
        user_id="user-1",
        tool_call_id=f"call_{command_id}",
        run_id="run-1",
    )


async def _eventually(check, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("not reached in time")


def _seen(cache, command_id):
    """Each ``done`` the feed carried for a job, in order."""
    return [rec["done"] for e in cache.client.events(command_id) for rec in e["records"]]


def _ended(cache, command_id):
    return [e for e in cache.client.events(command_id) if e.get("ended")]


# -- the registry --------------------------------------------------------------


async def test_a_follow_is_found_by_computer_thread_and_id_until_its_end(cache):
    assert await r.follow(_address("bg-1"))
    assert await r.follow(_address("bg-2"))
    assert set(await r.jobs_on(COMPUTER)) == {"bg-1", "bg-2"}
    assert (await r.jobs_on(COMPUTER))["bg-1"].address == _address("bg-1")
    assert [f.address.command_id for f in await r.thread_jobs(THREAD)] == ["bg-1", "bg-2"]
    assert await r.followed_computers() == [COMPUTER]
    for key in (r.jobs_key(COMPUTER), r.job_key("bg-1"), r.thread_key(THREAD), r.computers_key()):
        assert cache.client.ttl[key] == r.ADDRESS_TTL_S

    await job_progress.end_job(_address("bg-1"))
    assert set(await r.jobs_on(COMPUTER)) == {"bg-2"}
    assert [f.address.command_id for f in await r.thread_jobs(THREAD)] == ["bg-2"]
    assert r.job_key("bg-1") not in cache.client.strings
    # A computer leaves the scanned set only once it has no job left.
    assert not await r.drop_computer_if_empty(COMPUTER)
    await job_progress.end_job(_address("bg-2"))
    assert await r.drop_computer_if_empty(COMPUTER)
    assert await r.followed_computers() == []


async def test_a_computer_another_worker_dropped_reads_as_empty(cache):
    # Its last job ended and another worker dropped it already: a follower
    # that took its lease meanwhile must still see there is nothing to do.
    await r.follow(_address("bg-1"))
    await job_progress.end_job(_address("bg-1"))
    assert await r.drop_computer_if_empty(COMPUTER)
    assert await r.drop_computer_if_empty(COMPUTER)
    assert await r.followed_computers() == []


async def test_a_job_launched_under_a_capital_spelling_is_read_and_ended(cache):
    # The message route takes the thread from its path as written; the
    # thread's reads and its row spell the UUID in lower case.
    thread = "0b3c5f8e-6a1d-4c2b-9e7f-1a2b3c4d5e6f"
    launched = _address("bg-1", thread=thread.upper())
    assert await r.follow(launched)
    for spelling in (thread, thread.upper()):
        (found,) = await r.thread_jobs(spelling)
        assert found.address.thread_id == thread
    await job_progress.end_job(launched)
    assert await r.thread_jobs(thread) == []
    assert not cache.client.sets.get(r.thread_key(thread))


async def test_a_job_with_no_computer_is_not_followed(cache):
    assert not await r.follow(JobAddress(**{**_address("bg-1").__dict__, "computer_id": ""}))
    assert await r.followed_computers() == []


async def test_a_thread_reads_only_its_own_jobs(cache):
    await r.follow(_address("bg-1"))
    await r.follow(_address("bg-2", thread="thread-2"))
    assert [f.address.command_id for f in await r.thread_jobs(THREAD)] == ["bg-1"]


async def test_a_threads_read_leaves_out_a_job_that_ended_while_it_read(cache, monkeypatch):
    # bg-1 ends between the read of the thread's jobs and of their
    # snapshots: listed with no slots, a page that missed the end would keep
    # it running. bg-2, running with nothing written yet, is listed bare.
    one, two = _address("bg-1"), _address("bg-2")
    await r.follow(one)
    await r.follow(two)
    await p.Publisher(TOKEN).add(one, [_rec(1)])
    read_kept = snapshot.read_kept

    async def ending_first(command_ids):
        await job_progress.end_job(one)
        return await read_kept(command_ids)

    monkeypatch.setattr(snapshot, "read_kept", ending_first)
    jobs = await job_progress.thread_progress(THREAD)
    assert [(j.command_id, j.records) for j in jobs] == [("bg-2", [])]


async def test_a_thread_is_read_by_any_spelling_of_its_uuid(cache):
    # Its address names the thread as its row does; a request may spell the
    # same UUID in capitals, which the thread's access check accepts.
    thread = "0b3c5f8e-6a1d-4c2b-9e7f-1a2b3c4d5e6f"
    await r.follow(_address("bg-1", thread=thread))
    for spelling in (thread, thread.upper()):
        assert [f.address.command_id for f in await r.thread_jobs(spelling)] == ["bg-1"]


async def test_redis_down_follows_nothing_and_raises_nothing(cache):
    cache.client.fail = True
    assert not await r.follow(_address("bg-1"))
    await job_progress.end_job(_address("bg-1"))
    # A follower takes None as no change, never as no jobs.
    assert await r.jobs_on(COMPUTER) is None
    # A page must never take an unread registry for no jobs.
    with pytest.raises(r.ProgressUnavailable):
        await r.thread_jobs(THREAD)
    assert await r.followed_computers() == []


async def test_a_refresh_pushes_every_key_out(cache):
    await r.follow(_address("bg-1"))
    # A snapshot that exists, so its TTL is the one the refresh gave it.
    await p.Publisher(TOKEN).add(_address("bg-1"), [_rec(1)])
    assert r.snapshot_key("bg-1") in cache.client.hashes
    cache.client.ttl.clear()
    await r.refresh(COMPUTER, await r.jobs_on(COMPUTER))
    registry_keys = {r.jobs_key(COMPUTER), r.computers_key(), r.job_key("bg-1"), r.thread_key(THREAD)}
    assert set(cache.client.ttl) == registry_keys | {r.snapshot_key("bg-1")}
    for key in registry_keys:
        assert cache.client.ttl[key] == r.ADDRESS_TTL_S
    assert cache.client.ttl[r.snapshot_key("bg-1")] == r.SNAPSHOT_TTL_S


# -- a job's end ---------------------------------------------------------------


async def test_a_jobs_end_closes_its_slots_once_addressed_as_it_was_followed(cache):
    followed = JobAddress(**{**_address("bg-1").__dict__, "agent": "task:t1"})
    await r.follow(followed)
    await p.Publisher(TOKEN).add(followed, [_rec(1)])
    # Its call (or the reaper) ends it, then its settle, from its row.
    await job_progress.end_job(followed)
    await job_progress.end_job(_address("bg-1"))
    (end,) = _ended(cache, "bg-1")
    assert (end["agent"], end["tool_call_id"], end["records"]) == ("task:t1", "call_bg-1", [])
    assert isinstance(end["at"], float)
    # One whose progress was never shown ends with no event at all.
    await r.follow(_address("bg-2"))
    await job_progress.end_job(_address("bg-2"))
    assert cache.client.events("bg-2") == []


async def test_an_end_whose_audience_is_unread_is_told_once_it_reads(cache, monkeypatch):
    # The end claims the job and drops its snapshot first; an audience read
    # that fails then must not lose the event, which no later end can send.
    monkeypatch.setattr(job_progress, "END_RETRY_S", (0.01, 0.01))
    from src.server.services.job_progress.audience import Audience, AudienceUnread

    class Flaky(Audience):
        tries = 0

        async def route(self, address, event):
            Flaky.tries += 1
            if Flaky.tries == 1:
                raise AudienceUnread("organization unread")
            return await super().route(address, event)

    address = _address("bg-1")
    await r.follow(address)
    await p.Publisher(TOKEN).add(address, [_rec(1)])
    await job_progress.end_jobs([address], audience=Flaky())
    assert _ended(cache, "bg-1") == []
    await _eventually(lambda: len(_ended(cache, "bg-1")) == 1, timeout=2)
    # Never twice, by another end.
    await job_progress.end_job(address)
    await asyncio.sleep(0.05)
    assert len(_ended(cache, "bg-1")) == 1


async def test_an_end_is_tried_again_only_while_its_told_mark_lasts(cache, monkeypatch):
    # The end went out but its reply was lost, and the worker then paused
    # past the life of the mark that says it went: a try after that would
    # find no mark and send it again.
    monkeypatch.setattr(job_progress, "END_RETRY_S", (0.01, 0.01))
    wall = [1000.0]
    monkeypatch.setattr(
        job_progress, "time", SimpleNamespace(time=lambda: wall[0], monotonic=time.monotonic)
    )
    address = _address("bg-1")
    await r.follow(address)
    await p.Publisher(TOKEN).add(address, [_rec(1)])
    real_eval, tries, retried = cache.client.eval, [], asyncio.Event()

    async def lost_reply(script, numkeys, *args):
        result = await real_eval(script, numkeys, *args)
        if script is job_progress._TELL_LUA:
            tries.append(result)
            if len(tries) == 1:
                wall[0] += job_progress.TOLD_TTL_S + 1
                cache.client.strings.pop(r.told_key("bg-1"), None)
                raise ConnectionError("reply lost")
            retried.set()
        return result

    monkeypatch.setattr(cache.client, "eval", lost_reply)
    await job_progress.end_jobs([address])
    await asyncio.gather(*list(job_progress._telling))
    assert not retried.is_set() and len(tries) == 1
    assert len(_ended(cache, "bg-1")) == 1


async def test_a_cancel_during_one_end_never_loses_the_others(cache):
    # The reaper ends two jobs that showed progress and is cancelled while
    # the first end is being told: both ends are claimed by then, so no
    # later end can tell either. Both must still go out.
    from src.server.services.job_progress.audience import Audience

    gate, telling = asyncio.Event(), asyncio.Event()

    class Slow(Audience):
        async def route(self, address, event):
            if event.get("ended") and address.command_id == "bg-1":
                telling.set()
                await gate.wait()
            return await super().route(address, event)

    a, b = _address("bg-1"), _address("bg-2")
    for address in (a, b):
        await r.follow(address)
        await p.Publisher(TOKEN).add(address, [_rec(1)])
    reaper = asyncio.ensure_future(job_progress.end_jobs([a, b], audience=Slow()))
    await asyncio.wait_for(telling.wait(), 2)
    reaper.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reaper
    gate.set()
    await _eventually(lambda: len(_ended(cache, "bg-1")) == 1 and len(_ended(cache, "bg-2")) == 1, timeout=2)


async def test_ends_together_are_one_round_trip(cache):
    for c in ("bg-1", "bg-2", "bg-3"):
        await r.follow(_address(c))
    cache.client.round_trips.clear()
    await job_progress.end_jobs([_address(c) for c in ("bg-1", "bg-2", "bg-3")])
    # Their stored addresses, then their ends.
    assert cache.client.round_trips == [["get"] * 3, ["eval"] * 3]
    assert await r.jobs_on(COMPUTER) == {}


async def test_a_deleted_threads_jobs_are_forgotten_and_nobody_told(cache):
    await r.follow(_address("bg-1"))
    # Its progress was shown, so an end would announce it.
    await p.Publisher(TOKEN).add(_address("bg-1"), [_rec(1)])
    assert r.snapshot_key("bg-1") in cache.client.hashes
    shown = len(cache.client.published)
    row = {
        "command_id": "bg-1", "computer_id": COMPUTER, "job_ref": _address("bg-1").job_ref,
        "conversation_thread_id": THREAD,
    }
    await job_progress.forget_jobs([row])
    assert await r.jobs_on(COMPUTER) == {}
    assert r.snapshot_key("bg-1") not in cache.client.hashes
    assert len(cache.client.published) == shown and _ended(cache, "bg-1") == []


# -- the publisher -------------------------------------------------------------


def _rec(done, id="dl", **kw):
    return ProgressRecord(id=id, done=done, total=10, **kw)


def _kept(cache, command_id):
    return [rec for key, rec in cache.client.kept if key == r.snapshot_key(command_id)]


async def test_the_first_update_goes_at_once_and_the_rest_are_coalesced(cache, monkeypatch):
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.2)
    # The publisher's clock held still: every add after the first waits for
    # the pace's timer (a real sleep), however late the test gets to it.
    still = time.monotonic()
    monkeypatch.setattr(p, "time", SimpleNamespace(monotonic=lambda: still, time=time.time))
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    await pub.add(address, [_rec(1)])
    first = time.monotonic()
    assert _seen(cache, "bg-1") == [1]
    for done in (2, 3, 4):
        await pub.add(address, [_rec(done)])
    await pub.add(address, [_rec(1, id="other")])
    assert len(cache.client.events()) == 1
    await _eventually(lambda: len(cache.client.events()) == 2)
    assert time.monotonic() - first >= 0.19
    # One record a slot, the newest.
    assert cache.client.events()[1]["records"] == [_rec(4).wire(), _rec(1, id="other").wire()]


async def test_a_slot_already_shown_is_not_sent_again(cache, monkeypatch):
    # Another worker's follower kept the slot at 7 in the snapshot: this one,
    # reading the file again from its newest bytes, sends only what moved.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    address = _address("bg-1")
    await p.Publisher(TOKEN).add(address, [_rec(7, data={"x": [1]})])
    cache.client.published.clear()
    pub = p.Publisher(TOKEN)
    await pub.add(address, [_rec(7)])
    assert cache.client.published == []
    await pub.add(address, [_rec(8)])
    await pub.add(address, [_rec(8)])
    assert _seen(cache, "bg-1") == [8]


async def test_each_kept_slot_is_stamped_when_it_last_changed(cache, monkeypatch):
    # A quiet slot keeps the time of its own last change, not the time of a
    # later event about another slot: a reload must draw it as quiet.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    with patch.object(p.time, "time", return_value=100.0):
        await pub.add(address, [_rec(1, id="quiet"), _rec(1)])
    with patch.object(p.time, "time", return_value=160.0):
        await pub.add(address, [_rec(2)])
    with patch.object(snapshot.time, "time", return_value=170.0):
        quiet, busy = (await snapshot.read_snapshots(["bg-1"]))["bg-1"]
    assert (quiet.id, quiet.at, quiet.age_s) == ("quiet", 100.0, 70.0)
    assert (busy.id, busy.at, busy.age_s) == ("dl", 160.0, 10.0)


async def test_closing_sends_what_is_held(cache, monkeypatch):
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 30)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    await pub.add(address, [_rec(1)])
    await pub.add(address, [_rec(2)])
    await pub.close({"bg-1"})
    assert _seen(cache, "bg-1") == [1, 2]


async def test_data_rides_the_feed_once_a_period_and_the_snapshot_always(cache, monkeypatch):
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(p, "DATA_EVERY_S", 0.2)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")

    def fed():
        return [rec.get("data") for e in cache.client.events() for rec in e["records"]]

    await pub.add(address, [_rec(1, data={"nav": [1]})])
    await pub.add(address, [_rec(2, data={"nav": [1, 2]})])
    # Held back on the feed, never in the snapshot.
    assert fed() == [{"nav": [1]}, None]
    assert _kept(cache, "bg-1")[-1]["data"] == {"nav": [1, 2]}
    # What was held back goes once it is due, with no new line.
    await _eventually(lambda: len(fed()) == 3)
    assert fed()[-1] == {"nav": [1, 2]}
    # A record with no data keeps the slot's last; data already sent is not
    # sent again; a slot's last record carries its data at once.
    await pub.add(address, [_rec(3)])
    assert _kept(cache, "bg-1")[-1]["data"] == {"nav": [1, 2]} and fed()[-1] is None
    await pub.add(address, [_rec(4, data={"nav": [1, 2, 4]}, state="done")])
    assert fed()[-1] == {"nav": [1, 2, 4]}


async def test_held_back_data_goes_at_the_time_of_its_change(cache, monkeypatch):
    # A slot that changed with its data held back, then went quiet: the
    # data goes later on its own, at the change's time, which a page keeps
    # as when it last heard the slot, as a reload does from the snapshot.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(p, "DATA_EVERY_S", 0.2)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    await pub.add(address, [_rec(1, data={"nav": [1]})])
    await pub.add(address, [_rec(2, data={"nav": [1, 2]})])
    changed = cache.client.events()[-1]
    assert "data" not in changed["records"][0] and "at" not in changed["records"][0]
    await _eventually(lambda: len(cache.client.events()) == 3)
    late = cache.client.events()[-1]
    assert late["records"][0]["data"] == {"nav": [1, 2]}
    assert late["records"][0]["at"] == changed["at"] < late["at"]
    assert _kept(cache, "bg-1")[-1]["at"] == changed["at"]
    # A change sends its data at the event's own time.
    await pub.add(address, [_rec(3, data={"nav": [3]}, state="done")])
    assert "at" not in cache.client.events()[-1]["records"][0]
    await pub.close(set())


async def test_nothing_goes_out_for_a_job_after_its_end(cache, monkeypatch):
    # The follower still holds records for the job when its end lands: the
    # coalescing timer, and the close as its session ends, must not bring
    # the snapshot back or send progress after the end.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.1)
    address = _address("bg-1")
    await r.follow(address)
    # The timer's write of the held record, after the end: waited for by
    # what it wrote, never by elapsed time.
    write, timed_wrote = p.snapshot.write, []
    timed_done = asyncio.Event()

    async def watched_write(address, kept, route, **kwargs):
        result = await write(address, kept, route, **kwargs)
        if any(k.record.done == 2 for k in kept):
            timed_wrote.append(result)
            timed_done.set()
        return result

    monkeypatch.setattr(p.snapshot, "write", watched_write)
    timed, closed = p.Publisher(TOKEN), p.Publisher(TOKEN)
    await timed.add(address, [_rec(1)])
    await timed.add(address, [_rec(2)])
    await closed.add(address, [_rec(3, id="up")])
    await closed.add(address, [_rec(4, id="up")])
    await job_progress.end_job(address)
    await closed.close({"bg-1"})
    await asyncio.wait_for(timed_done.wait(), 2)
    assert timed_wrote == [False]  # refused by the end's fence
    assert r.snapshot_key("bg-1") not in cache.client.hashes
    assert cache.client.events("bg-1")[-1].get("ended") is True
    assert _seen(cache, "bg-1") == [1, 3]


async def test_a_follower_past_its_lease_sends_nothing_it_still_holds(cache, monkeypatch):
    # A worker paused past its lease wakes with values seconds old; another
    # worker follows the computer by then.
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    pub = p.Publisher(TOKEN)
    address = _address("bg-1")
    await pub.add(address, [_rec(78)])
    cache.client.strings[r.lease_key(COMPUTER)] = b"another worker"
    await pub.add(address, [_rec(73)])
    await pub.close({"bg-1"})
    assert _seen(cache, "bg-1") == [78]
    assert [k["done"] for k in _kept(cache, "bg-1")] == [78]


# -- the follower --------------------------------------------------------------


class _HostStream:
    def __init__(self, proc):
        self.proc = proc
        self.stdout = proc.stdout

    @property
    def returncode(self):
        return self.proc.returncode

    async def close(self):
        if self.proc.returncode is None:
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        await self.proc.wait()


class _HostRuntime:
    """Runs a follower's scripts in a local bash: what a computer would."""

    def __init__(self, *, refuse=False, fail_streams=0):
        self.refuse, self.fail_streams = refuse, fail_streams
        self.opened, self.execs = 0, 0
        #: Each exec's and each stream's script, in order.
        self.exec_scripts: list[str] = []
        self.stream_scripts: list[str] = []
        self.streams: list[_HostStream] = []
        self.kept_awake: list[bool] = []

    async def exec(self, script, timeout=None):
        self.execs += 1
        self.exec_scripts.append(script)
        proc = await asyncio.create_subprocess_exec(
            "/bin/bash", "-c", script, env={"PATH": _PATH},
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
        )
        try:
            out, err = await proc.communicate()
        except asyncio.CancelledError:
            # A read cancelled mid-way ends its child and pipes before it
            # lets go.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            await proc.wait()
            raise
        return ExecResult(out.decode(), err.decode(), proc.returncode)

    async def open_stream(self, script, *, keep_awake=True):
        self.opened += 1
        self.stream_scripts.append(script)
        self.kept_awake.append(keep_awake)
        if self.refuse:
            raise NotImplementedError
        if self.fail_streams:
            self.fail_streams -= 1
            raise ConnectionError("stream refused")
        proc = await asyncio.create_subprocess_exec(
            "/bin/bash", "-c", script, env={"PATH": _PATH},
            stdout=subprocess.PIPE, stdin=subprocess.DEVNULL, start_new_session=True,
        )
        stream = _HostStream(proc)
        self.streams.append(stream)
        return stream


@pytest.fixture
def computer_at(cache, monkeypatch):
    """A running computer whose runtime is ``runtime``, followed fast."""
    monkeypatch.setattr(f, "DISCOVER_S", 0.05)
    monkeypatch.setattr(f, "JOIN_AFTER_S", 0.0)
    monkeypatch.setattr(p, "PUBLISH_EVERY_S", 0.0)
    monkeypatch.setattr(f, "STREAM_BACKOFF_S", (0.0,))
    state = SimpleNamespace(runtime=_HostRuntime(), computer={
        "status": "running", "provider_ref": "sbx-1", "kind": "docker",
    })

    @asynccontextmanager
    async def jobs_runtime(computer):
        yield state.runtime

    with (
        patch("src.server.database.computer.get_computer",
              new=AsyncMock(side_effect=lambda _: state.computer)),
        patch("src.server.services.commands.control.computer_jobs_runtime", new=jobs_runtime),
    ):
        yield state


def _write(address, line):
    with open(f"{address.job_ref['state_dir']}/progress", "a") as fh:
        fh.write(line + "\n")


async def _following():
    return asyncio.ensure_future(f.Follower(COMPUTER, TOKEN).run())


async def _stopped(task):
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def test_a_stream_publishes_each_write_and_takes_a_new_job_at_once(computer_at, cache, tmp_path):
    a, b = _address("bg-a", str(tmp_path)), _address("bg-b", str(tmp_path))
    _write(a, "[dl] 1/10")
    await r.follow(a)
    task = await _following()
    try:
        # What the file held before it was followed comes first.
        await _eventually(lambda: _seen(cache, "bg-a") == [1])
        for done in range(2, 8):
            _write(a, f"[dl] {done}/10")
            await _eventually(lambda: _seen(cache, "bg-a")[-1:] == [done])
        assert _seen(cache, "bg-a") == list(range(1, 8))
        # A new job restarts the stream over both files, from fresh cursors.
        await r.follow(b)
        _write(b, "[dl] 5/10")
        await _eventually(lambda: _seen(cache, "bg-b") == [5])
        assert computer_at.runtime.opened == 2 and computer_at.runtime.execs == 0
        # Its last job ended, the follower leaves the computer.
        await job_progress.end_jobs([a, b])
        await asyncio.wait_for(task, 5)
        assert await r.followed_computers() == []
        assert all(s.returncode is not None for s in computer_at.runtime.streams)
    finally:
        await _stopped(task)


async def test_a_stream_opened_again_never_moves_a_slot_back(computer_at, cache, tmp_path):
    # A new job restarts the stream, which reads each file's newest bytes
    # again: the jobs already shown must keep their last state, never replay
    # from their oldest line, in the feed or the snapshot.
    a, b = _address("bg-a", str(tmp_path)), _address("bg-b", str(tmp_path))
    for done in range(1, 8):
        _write(a, f"[dl] {done}/10")
        _write(b, f"[up] {done}/10")
    await r.follow(a)
    await r.follow(b)
    task = await _following()
    try:
        await _eventually(lambda: _seen(cache, "bg-a")[-1:] == [7] and _seen(cache, "bg-b")[-1:] == [7])
        # The backlog went as one read: its last state alone.
        assert _seen(cache, "bg-a") == [7] and _seen(cache, "bg-b") == [7]
        c = _address("bg-c", str(tmp_path))
        await r.follow(c)
        _write(c, "[x] 1/10")
        await _eventually(lambda: _seen(cache, "bg-c") == [1])
        assert computer_at.runtime.opened == 2
        _write(a, "[dl] 8/10")
        await _eventually(lambda: _seen(cache, "bg-a")[-1:] == [8])
        for command_id in ("bg-a", "bg-b"):
            sent = _seen(cache, command_id)
            assert sent == sorted(sent), (command_id, sent)
            kept = [k["done"] for k in _kept(cache, command_id)]
            assert kept == sorted(kept), (command_id, kept)
        assert _seen(cache, "bg-b") == [7]
    finally:
        await _stopped(task)


async def test_a_rotations_copy_of_a_quiet_slot_is_no_heartbeat(computer_at, cache, tmp_path, monkeypatch):
    # Another slot's writes rotate the file: the quiet slot's last line is
    # copied into the new file unchanged. Its writer wrote nothing, so the
    # held read that starts over on the new file must not send it again;
    # the same line appended to the file it reads on is a heartbeat.
    monkeypatch.setattr(p, "HEARTBEAT_S", 0.0)
    computer_at.runtime = _HostRuntime(refuse=True)
    a = _address("bg-a", str(tmp_path))
    path = f"{a.job_ref['state_dir']}/progress"
    _write(a, "[quiet] 1/10")
    await r.follow(a)

    def sent(slot_id):
        return [x for e in cache.client.events("bg-a") for x in e["records"] if x["id"] == slot_id]

    task = await _following()
    try:
        await _eventually(lambda: len(sent("quiet")) == 1)
        with open(f"{path}.tmp", "w") as fh:
            fh.write("[quiet] 1/10\n[busy] 1/10\n")
        os.replace(f"{path}.tmp", path)
        await _eventually(lambda: len(sent("busy")) == 1)
        assert len(sent("quiet")) == 1
        _write(a, "[quiet] 1/10")
        await _eventually(lambda: len(sent("quiet")) == 2)
    finally:
        await _stopped(task)


async def test_a_cancel_as_a_stream_opens_never_leaves_it_open():
    # The manager cancels the follower at any point of an open: a stream
    # the open returned is closed, or handed to the caller, never dropped.
    for turns in range(1, 8):
        opened, closed = [], []

        class Opened:
            async def close(self):
                closed.append(True)

        async def opening():
            opened.append(Opened())
            return opened[-1]

        opener = asyncio.ensure_future(f._unless_changed(opening(), asyncio.Event()))
        for _ in range(turns):
            await asyncio.sleep(0)
        opener.cancel()
        try:
            stream = await opener
        except asyncio.CancelledError:
            assert len(closed) == len(opened), turns
        else:
            assert isinstance(stream, Opened) and closed == [], turns


class _SlowToLetGo:
    """A stream whose read, cancelled, lets go only once the test says so
    (``let_go``), saying when it starts to (``letting_go``), and which says
    when it is closed. The test cancels the follower in between, so the
    cancel lands inside the clean-up however late the test gets to it."""

    def __init__(self):
        self.reading, self.closed = asyncio.Event(), asyncio.Event()
        self.letting_go, self.let_go = asyncio.Event(), asyncio.Event()
        self.stdout = self
        self.returncode = None

    async def read(self, n):
        self.reading.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.letting_go.set()
            await self.let_go.wait()
            raise

    async def close(self):
        self.closed.set()


async def test_a_cancel_while_the_reader_lets_go_still_closes_the_stream(tmp_path):
    # A job joins, so the stream's reader is cancelled and waited for; the
    # manager cancels the follower during that wait. Nothing else closes the
    # stream (the runtime's context does not), so the follower must.
    stream = _SlowToLetGo()

    class Runtime:
        async def open_stream(self, script, *, keep_awake=True):
            return stream

    follower = f.Follower(COMPUTER, TOKEN)
    a = _address("bg-a", str(tmp_path))
    followed = {"bg-a": r.Followed(a, time.time())}
    changed = asyncio.Event()
    task = asyncio.ensure_future(
        follower._stream(Runtime(), Pace(1.0, 20.0, stream=True), followed, changed)
    )
    await asyncio.wait_for(stream.reading.wait(), 2)
    changed.set()
    try:
        await asyncio.wait_for(stream.letting_go.wait(), 2)
        task.cancel()
    finally:
        stream.let_go.set()
    await asyncio.gather(task, return_exceptions=True)
    await asyncio.wait_for(stream.closed.wait(), 2)


async def test_a_cancel_while_a_given_up_open_winds_down_still_closes_what_it_opens():
    # The jobs changed while a stream opened, so the open is given up and
    # waited for; it returns a stream all the same, after the follower was
    # cancelled during that wait.
    stream = _SlowToLetGo()
    opening_began = asyncio.Event()

    async def opening():
        opening_began.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            stream.letting_go.set()
            await stream.let_go.wait()
            return stream

    changed = asyncio.Event()
    opener = asyncio.ensure_future(f._unless_changed(opening(), changed))
    await asyncio.wait_for(opening_began.wait(), 2)
    changed.set()
    try:
        await asyncio.wait_for(stream.letting_go.wait(), 2)
        opener.cancel()
    finally:
        stream.let_go.set()
    await asyncio.gather(opener, return_exceptions=True)
    await asyncio.wait_for(stream.closed.wait(), 2)


class _Ended:
    """A stream whose output ended at once, as a provider ends one it lost
    (``failure``) or as a process that exited ends it."""

    def __init__(self, failure=None):
        self.stdout = self
        self.returncode = -1 if failure else 0
        self.failure = failure

    async def read(self, n):
        return b""

    async def close(self):
        pass


async def _one_stream(monkeypatch, tmp_path, stream):
    """One ``_stream`` over a stream that ends at once: whether it counted as
    a drop, and why."""
    follower = f.Follower(COMPUTER, TOKEN)
    dropped = []

    async def drop(why):
        dropped.append(why)

    monkeypatch.setattr(follower, "_dropped", drop)

    class Runtime:
        async def open_stream(self, script, *, keep_awake=True):
            return stream

    a = _address("bg-a", str(tmp_path))
    followed = {"bg-a": r.Followed(a, time.time())}
    result = await follower._stream(
        Runtime(), Pace(1.0, 20.0, stream=True), followed, asyncio.Event()
    )
    return result, dropped


async def test_a_stream_the_provider_lost_near_the_end_of_its_life_is_a_drop(monkeypatch, tmp_path):
    # Its life less 30 s is zero, so every end reads as the stream ending
    # itself: one the provider lost must count as a drop all the same.
    monkeypatch.setattr(f, "STREAM_LIFE_S", 30)
    assert await _one_stream(monkeypatch, tmp_path, _Ended("the exec socket was lost")) == (
        True,
        ["the exec socket was lost"],
    )
    assert await _one_stream(monkeypatch, tmp_path, _Ended()) == (False, [])


async def test_a_streams_life_counts_from_its_open_not_its_wait_for_the_budget(monkeypatch, tmp_path):
    # Half a second waiting its turn, past its life less 30 s: a stream that
    # then ends at once ended early, a drop.
    monkeypatch.setattr(f, "STREAM_LIFE_S", 30.2)

    async def slow_turn(pace, *, ticked=False):
        await asyncio.sleep(0.5)

    monkeypatch.setattr(f.PACER, "open", slow_turn)
    assert await _one_stream(monkeypatch, tmp_path, _Ended()) == (True, ["ended (0)"])


@pytest.mark.parametrize("why", ["runtime", "kind"])
async def test_a_computer_that_does_not_stream_is_read_by_held_reads(computer_at, cache, tmp_path, why):
    if why == "runtime":
        computer_at.runtime = _HostRuntime(refuse=True)
    a = _address("bg-a", str(tmp_path))
    await r.follow(a)
    with patch.object(f.Pace, "of", return_value=Pace(1.0, 20.0, stream=why == "runtime")):
        task = await _following()
        try:
            _write(a, "[dl] 1/10")
            await _eventually(lambda: _seen(cache, "bg-a") == [1])
            _write(a, "[dl] 2/10")
            await _eventually(lambda: _seen(cache, "bg-a") == [1, 2])
            # A runtime that cannot stream is asked once, never again.
            assert computer_at.runtime.opened == (1 if why == "runtime" else 0)
            assert computer_at.runtime.execs >= 2
        finally:
            await _stopped(task)


async def test_streams_that_keep_dropping_move_to_held_reads_for_a_while(computer_at, cache, tmp_path):
    computer_at.runtime = _HostRuntime(fail_streams=f.STREAM_FAILURES)
    a = _address("bg-a", str(tmp_path))
    await r.follow(a)
    task = await _following()
    try:
        _write(a, "[dl] 1/10")
        await _eventually(lambda: _seen(cache, "bg-a") == [1])
        assert computer_at.runtime.opened == f.STREAM_FAILURES
        assert computer_at.runtime.execs >= 1 and not computer_at.runtime.streams
    finally:
        await _stopped(task)


async def test_once_the_fallback_runs_out_it_streams_again(computer_at, cache, tmp_path, monkeypatch):
    # Held reads for a while after the streams kept dropping; the fallback
    # runs out while a held read waits on the computer, and the follower
    # streams again once that read returns.
    skew = [0.0]
    monkeypatch.setattr(f, "time", SimpleNamespace(
        monotonic=lambda: time.monotonic() + skew[0],
        time=time.time,
        thread_time=time.thread_time,
    ))
    computer_at.runtime = _HostRuntime(fail_streams=f.STREAM_FAILURES)
    a = _address("bg-a", str(tmp_path))
    await r.follow(a)
    task = await _following()
    try:
        _write(a, "[dl] 1/10")
        await _eventually(lambda: _seen(cache, "bg-a") == [1])
        # The first read is at once; the next waits on the computer.
        await _eventually(lambda: computer_at.runtime.execs >= 2)
        assert not computer_at.runtime.streams
        skew[0] = f.FALLBACK_S + 1
        _write(a, "[dl] 2/10")
        await _eventually(lambda: _seen(cache, "bg-a") == [1, 2])
        await _eventually(lambda: computer_at.runtime.streams)
        _write(a, "[dl] 3/10")
        await _eventually(lambda: _seen(cache, "bg-a") == [1, 2, 3])
    finally:
        await _stopped(task)


async def test_a_job_no_longer_running_is_reaped(computer_at, cache, tmp_path, monkeypatch):
    monkeypatch.setattr(f, "REAP_S", 0.05)
    monkeypatch.setattr(f, "REAP_AFTER_S", 0.0)
    a, b = _address("bg-a", str(tmp_path)), _address("bg-b", str(tmp_path))
    await r.follow(a)
    await r.follow(b)
    running = JobState(found=True, exit_code=None, vanished=False, tail="")
    ended = JobState(found=True, exit_code=0, vanished=False, tail="")
    states = {"bg-a": ended, "bg-b": running}
    with patch.object(f.jobs, "read_job_states", new=AsyncMock(return_value=states)):
        task = await _following()
        try:
            await _eventually(lambda: set(cache.client.hashes.get(r.jobs_key(COMPUTER), {})) == {b"bg-b"})
        finally:
            await _stopped(task)
    assert r.ended_key("bg-a") in cache.client.strings
    assert r.ended_key("bg-b") not in cache.client.strings


async def test_a_gone_computer_ends_its_jobs(computer_at, cache, tmp_path):
    computer_at.computer = None
    await r.follow(_address("bg-a", str(tmp_path)))
    await asyncio.wait_for(f.Follower(COMPUTER, TOKEN).run(), 5)
    assert await r.jobs_on(COMPUTER) == {}
    assert await r.followed_computers() == []
    # It never showed progress, so nobody is told.
    assert _ended(cache, "bg-a") == []


async def test_a_computer_between_states_is_left_for_later(computer_at, tmp_path):
    computer_at.computer = {"status": "starting", "provider_ref": "sbx-1", "kind": "docker"}
    await r.follow(_address("bg-a", str(tmp_path)))
    await asyncio.wait_for(f.Follower(COMPUTER, TOKEN).run(), 5)
    # Its jobs may still run: they stay followed.
    assert set(await r.jobs_on(COMPUTER)) == {"bg-a"}


# -- the manager and its leases -------------------------------------------------


class _Idle:
    runs: list[str] = []

    def __init__(self, computer_id, token):
        self.computer_id = computer_id

    async def run(self):
        _Idle.runs.append(self.computer_id)
        await asyncio.Event().wait()


@pytest.fixture
def managers(cache, monkeypatch):
    del cache.client.strings[r.lease_key(COMPUTER)]
    monkeypatch.setattr(r, "LEASE_RENEW_S", 0.02)
    monkeypatch.setattr(m, "Follower", _Idle)
    _Idle.runs = []
    return [m.ProgressFollowers(), m.ProgressFollowers()]


async def _shut(*managers):
    for each in managers:
        await each.stop()


async def test_one_worker_follows_a_computer_and_another_takes_it_once_released(managers, cache):
    one, two = managers
    try:
        await asyncio.gather(one._try(COMPUTER), two._try(COMPUTER))
        await _eventually(lambda: _Idle.runs == [COMPUTER])
        assert (one.following, two.following) in [({COMPUTER}, set()), (set(), {COMPUTER})]
        holder, other = (one, two) if one.following else (two, one)
        await holder.stop()
        assert cache.holder(r.lease_key(COMPUTER)) is None
        await other._try(COMPUTER)
        assert other.following == {COMPUTER}
    finally:
        await _shut(one, two)


async def test_a_lost_lease_stops_its_follower_at_once(managers, cache):
    one, _ = managers
    try:
        await one._try(COMPUTER)
        assert one.following == {COMPUTER}
        cache.client.strings[r.lease_key(COMPUTER)] = b"another worker"
        await _eventually(lambda: not one.following, timeout=1)
        # Its own release never takes the other's lease.
        assert cache.holder(r.lease_key(COMPUTER)) == "another worker"
        assert COMPUTER in one._cooling
    finally:
        await _shut(one)


async def test_a_worker_follows_no_more_computers_than_its_cap(managers):
    one, _ = managers
    capped = SimpleNamespace(progress_followers_max=1)
    try:
        with patch.object(m, "sandbox_settings", return_value=capped):
            await one._try("comp-1")
            await one._try("comp-2")
        assert one.following == {"comp-1"}
    finally:
        await _shut(one)


async def test_a_scan_takes_every_followed_computer_and_a_follow_pokes_it(managers, monkeypatch):
    one, _ = managers
    monkeypatch.setattr(m, "SCAN_S", 0.02)
    await r.follow(_address("bg-1"))
    try:
        one.start()
        await _eventually(lambda: one.following == {COMPUTER})
        await r.follow(_address("bg-2", computer="comp-2"))
        one.poke("comp-2")
        await _eventually(lambda: one.following == {COMPUTER, "comp-2"})
    finally:
        await _shut(one)


# -- the host -----------------------------------------------------------------


async def test_the_hosts_watch_records_the_job_and_pokes_this_workers_manager(cache):
    from src.server.agent_runtime.host import HOST

    poked: list[str] = []
    poke = SimpleNamespace(poke=poked.append)
    with patch.object(m.ProgressFollowers, "get_instance", return_value=poke):
        await HOST.progress.watch(_address("bg-1"))
    assert poked == [COMPUTER]
    assert set(await r.jobs_on(COMPUTER)) == {"bg-1"}
    await HOST.progress.unwatch(_address("bg-1"))
    assert await r.jobs_on(COMPUTER) == {}
    assert r.ended_key("bg-1") in cache.client.strings


async def test_the_job_of_a_cancelled_call_is_found_by_its_call_and_command_once_unwatched(cache):
    from src.server.agent_runtime.host import HOST

    address = _address("bg-1")
    await r.follow(address)
    name = r.call_name(address.agent, address.tool_call_id)
    await HOST.progress.unwatch(address)
    assert await r.unanswered_job(THREAD, name) is None
    await HOST.outputs.keep(address)
    assert await r.jobs_on(COMPUTER) == {}
    for known_by in (name, "bg-1"):
        assert (await r.unanswered_job(THREAD, known_by)).address == r.canonical(address)
    assert await r.unanswered_job(THREAD, r.call_name("task:other", address.tool_call_id)) is None
