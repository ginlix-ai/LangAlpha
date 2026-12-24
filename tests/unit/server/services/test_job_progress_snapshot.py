"""A followed job's snapshot and feed event: one write, fenced by the job's
end and by its computer's lease, and the reads a reload draws from, each
record with its own server time and age; and who the events go to. A Redis
or publish failure never reaches the follower, and a read that fails says so
rather than answer nothing. Neutral placeholder data only.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import tempfile
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from harness.agent.host import JobAddress
from harness.core.sandbox.jobs.protocol import ProgressRecord
from src.server.ports import thread_lifecycle_feed
from src.server.services import job_progress
from src.server.services.job_progress import publisher, registry, snapshot
from src.server.services.job_progress.audience import Audience, AudienceUnread
from tests.unit.server.services.job_progress_fakes import Cache

pytestmark = pytest.mark.asyncio

CMD = "bg-000000000001"
COMPUTER = "comp-1"
TOKEN = "lease-1"
ADDRESS = JobAddress(
    command_id=CMD,
    computer_id=COMPUTER,
    job_ref={"command_id": CMD},
    thread_id="thread-1",
    workspace_id="ws-1",
    user_id="user-1",
    tool_call_id="call_1",
    run_id="run-1",
)
DL = ProgressRecord(id="dl", done=3, total=20)
FIT = ProgressRecord(label="Fit")


@pytest.fixture
def cache():
    c = Cache()
    with (
        patch.object(registry, "get_cache_client", return_value=c),
        patch.object(thread_lifecycle_feed, "get_cache_client", return_value=c),
        patch(
            "src.server.services.shared_workspaces.access.shared_org_of",
            new=AsyncMock(return_value=None),
        ),
    ):
        c.client.strings[registry.lease_key(COMPUTER)] = TOKEN.encode()
        yield c


def _kept(*records, at=100.0, first=100.0):
    return [snapshot.Kept(r, at, first + i) for i, r in enumerate(records)]


async def _write(kept, sent, *, at=100.0, token=TOKEN, address=ADDRESS, evicted=()):
    route = await Audience().route(address, snapshot.event(address, sent, at)) if sent else None
    return await snapshot.write(address, kept, route, token=token, evicted=evicted)


async def test_a_write_keeps_each_slot_and_sends_the_changed_ones_in_one_script(cache):
    assert await _write(_kept(DL, FIT), [DL])
    # One round trip: the TTL can never be left off a write.
    assert cache.client.round_trips == [["eval"]]
    key = registry.snapshot_key(CMD)
    assert key == f"command:progress:{CMD}" and cache.client.ttl[key] == 3600
    stored = {k.decode(): json.loads(v) for k, v in cache.client.hashes[key].items()}
    assert stored == {
        "progress/dl": {"kind": "progress", "id": "dl", "done": 3, "total": 20, "at": 100.0, "first": 100.0},
        "progress/": {"kind": "progress", "id": "", "label": "Fit", "at": 100.0, "first": 101.0},
    }
    ((channel, event),) = cache.client.published
    assert channel == "user:events:user-1"
    assert event["type"] == "command_progress" and event["v"] == 1
    assert (event["thread_id"], event["workspace_id"], event["run_id"]) == ("thread-1", "ws-1", "run-1")
    assert (event["command_id"], event["tool_call_id"], event["computer_id"]) == (CMD, "call_1", COMPUTER)
    # The changed slots alone ride the event, each field given and no other.
    assert event["records"] == [{"kind": "progress", "id": "dl", "done": 3, "total": 20}]
    assert event["at"] == 100.0 and event["agent"] == "main" and "ended" not in event


async def test_a_subagents_event_names_its_lane(cache):
    lane = JobAddress(**{**ADDRESS.__dict__, "agent": "task:abc"})
    await _write([], [DL], at=1.0, address=lane)
    assert cache.client.events()[0]["agent"] == "task:abc"


def _shared(org="org-1", thread=(True, None)):
    return (
        patch("src.server.services.shared_workspaces.access.shared_org_of",
              new=AsyncMock(return_value=org)),
        patch("src.server.database.conversation.thread_reach.thread_audience",
              new=AsyncMock(return_value=thread)),
    )


async def test_a_shared_workspaces_event_goes_to_its_organization(cache):
    org, thread = _shared()
    with org, thread:
        await _write([], [DL])
    channel, event = cache.client.published[0]
    assert channel == "org:shared-events:org-1"
    assert thread_lifecycle_feed.PRIVATE_TO_KEY not in event


async def test_a_private_threads_event_names_its_starter(cache):
    org, thread = _shared(thread=(True, "user-1"))
    with org, thread:
        await _write([], [DL])
    assert cache.client.published[0][1][thread_lifecycle_feed.PRIVATE_TO_KEY] == "user-1"


async def test_a_deleted_threads_progress_goes_to_nobody(cache):
    # Its row is gone: private_to's None would pass it to the organization.
    org, thread = _shared(thread=(False, None))
    with org, thread:
        assert await _write(_kept(DL), [DL])
    assert cache.client.published == []


def _unread(org_of, audience_of, unread: str):
    (org_of if unread == "organization" else audience_of).side_effect = ConnectionError("down")


@pytest.mark.parametrize("unread", ["organization", "thread"])
async def test_an_audience_that_cannot_be_read_sends_nobody_and_goes_again(
    cache, monkeypatch, unread
):
    # The job's user may be a member removed since: only the organization's
    # channel filters by reach, so a failed read sends nothing to the user's
    # own channel. The event waits until who may see it is known.
    monkeypatch.setattr(publisher, "RETRY_S", 0.01)
    org, thread = _shared()
    with org as org_of, thread as audience_of:
        _unread(org_of, audience_of, unread)
        with pytest.raises(AudienceUnread):
            await Audience().route(ADDRESS, snapshot.event(ADDRESS, [DL], 1.0))
        pub = publisher.Publisher(TOKEN)
        await pub.add(ADDRESS, [DL])
        assert cache.client.published == []
        org_of.side_effect = audience_of.side_effect = None
        for _ in range(200):
            if cache.client.published:
                break
            await asyncio.sleep(0.01)
        await pub.close(set())
    assert [channel for channel, _ in cache.client.published] == ["org:shared-events:org-1"]


@pytest.mark.parametrize("unread", ["organization", "thread"])
async def test_a_jobs_end_with_an_unread_audience_is_told_to_nobody(cache, unread):
    org, thread = _shared()
    with org as org_of, thread as audience_of:
        assert await _write(_kept(DL), [DL])
        cache.client.published.clear()
        _unread(org_of, audience_of, unread)
        await job_progress.end_job(ADDRESS)
    assert cache.client.published == []


async def test_an_event_with_no_thread_goes_to_nobody(cache):
    loose = JobAddress(**{**ADDRESS.__dict__, "thread_id": None})
    assert snapshot.event(loose, [DL], 1.0)["thread_id"] == ""
    assert await Audience().route(loose, snapshot.event(loose, [DL], 1.0)) is None


async def test_who_sees_a_job_is_read_once_a_period(cache):
    clock = [0.0]
    audience = Audience(clock=lambda: clock[0])
    org, thread = _shared()
    with org as org_of, thread as audience_of:
        for _ in range(5):
            await audience.route(ADDRESS, snapshot.event(ADDRESS, [DL], 1.0))
        assert (org_of.await_count, audience_of.await_count) == (1, 1)
        # Unshared since: seen within the period.
        org_of.return_value = None
        clock[0] += 5.0
        route = await audience.route(ADDRESS, snapshot.event(ADDRESS, [DL], 1.0))
    assert route[0] == "user:events:user-1" and org_of.await_count == 2


async def test_an_evicted_slot_leaves_the_snapshot_in_the_same_write(cache):
    await _write(_kept(DL, FIT), [])
    assert await _write(_kept(ProgressRecord(id="new")), [], evicted=[DL.slot])
    fields = {k.decode() for k in cache.client.hashes[registry.snapshot_key(CMD)]}
    assert fields == {"progress/", "progress/new"}
    assert cache.client.round_trips == [["eval"], ["eval"]]


@pytest_asyncio.fixture
async def real_redis():
    """A Redis of its own, where one is installed: the scripts run in its
    Lua, whose limits the in-memory one does not have. It listens on a Unix
    socket only, in a folder of its own, so the client can reach no other
    Redis: a TCP port picked free may be taken before the server binds it."""
    server = shutil.which("redis-server")
    if server is None:
        pytest.skip("no redis-server")
    import redis.asyncio as aioredis

    # Short: a socket's path has about 100 bytes, which pytest's own temporary
    # folders can pass on macOS.
    folder = tempfile.mkdtemp(prefix="lp-redis-", dir="/tmp")
    path = os.path.join(folder, "redis.sock")
    proc = await asyncio.create_subprocess_exec(
        server, "--port", "0", "--unixsocket", path, "--unixsocketperm", "700",
        "--save", "", "--appendonly", "no", "--dir", folder,
        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
    )
    client = aioredis.Redis(unix_socket_path=path)
    try:
        for _ in range(100):
            if proc.returncode is not None:
                pytest.fail(f"redis-server exited ({proc.returncode}) before it was ready")
            try:
                await client.ping()
                break
            except Exception:  # noqa: BLE001 - still starting
                await asyncio.sleep(0.05)
        else:
            pytest.fail("redis-server was not ready within 5 s")
        await client.set(registry.lease_key(COMPUTER), TOKEN)
        cache = SimpleNamespace(client=client, enabled=True)
        with patch.object(registry, "get_cache_client", return_value=cache):
            yield client
    finally:
        await client.aclose()
        if proc.returncode is None:
            proc.kill()
        await proc.wait()
        shutil.rmtree(folder, ignore_errors=True)


@pytest.mark.needs_host("unix_socket")
async def test_a_write_removing_more_slots_than_lua_unpacks_at_once_still_goes(real_redis):
    # An audience unread for long, while the job opens slot after slot: the
    # removals owed pile up past what one Lua unpack takes (about 8,000).
    key = registry.snapshot_key(CMD)
    gone = [("progress", f"s{i}") for i in range(9000)]
    await real_redis.hset(key, mapping={snapshot.field(slot): "{}" for slot in gone})
    assert await _write(_kept(ProgressRecord(id="new")), [], evicted=gone)
    assert await real_redis.hkeys(key) == [b"progress/new"]


async def test_a_write_with_no_changed_slot_keeps_the_snapshot_and_sends_nothing(cache):
    assert await _write(_kept(DL), [])
    assert registry.snapshot_key(CMD) in cache.client.hashes and cache.client.published == []


async def test_nothing_is_written_or_sent_for_a_job_that_ended(cache):
    await _write(_kept(DL), [DL])
    await job_progress.end_job(ADDRESS)
    cache.client.published.clear()
    assert not await _write(_kept(FIT), [FIT])
    assert registry.snapshot_key(CMD) not in cache.client.hashes
    assert cache.client.published == []


@pytest.mark.parametrize("holder", [b"another worker", None])
async def test_a_follower_that_lost_its_lease_writes_and_sends_nothing(cache, holder):
    # A worker paused past its lease wakes holding values seconds old: the
    # lease's new holder, or none yet, means none of them goes out.
    await _write(_kept(DL), [DL])
    if holder is None:
        del cache.client.strings[registry.lease_key(COMPUTER)]
    else:
        cache.client.strings[registry.lease_key(COMPUTER)] = holder
    stale = ProgressRecord(id="dl", done=1, total=20)
    assert not await _write(_kept(stale), [stale])
    assert len(cache.client.published) == 1
    (kept,) = (await snapshot.read_kept([CMD]))[CMD]
    assert kept.record == DL


async def test_snapshots_of_many_jobs_are_one_round_trip_in_the_order_slots_appeared(cache):
    other = "bg-000000000002"
    cache.client.hashes[registry.snapshot_key(CMD)] = {
        b"progress/dl": json.dumps({**DL.wire(), "at": 990.0, "first": 900.0}).encode(),
        b"progress/": json.dumps({**FIT.wire(), "at": 980.0, "first": 950.0}).encode(),
        b"progress/bad": b"{not json",
        b"progress/no-time": json.dumps({"kind": "progress", "id": "x"}).encode(),
        b"progress/extra": json.dumps({"id": "y", "at": 1, "first": 1, "html": "<b>"}).encode(),
    }
    with patch.object(snapshot.time, "time", return_value=1000.0):
        snaps = await snapshot.read_snapshots([CMD, other, CMD])
    assert cache.client.round_trips == [["hgetall", "hgetall"]]
    # A job with no snapshot is absent; a malformed value is skipped. Each
    # record keeps its own server time and its age by it.
    assert [r.model_dump(exclude_none=True) for r in snaps[CMD]] == [
        {**DL.wire(), "at": 990.0, "age_s": 10.0},
        {**FIT.wire(), "at": 980.0, "age_s": 20.0},
    ]
    assert set(snaps) == {CMD}


async def test_an_age_is_never_negative(cache):
    await _write(_kept(DL, at=1005.0), [])
    with patch.object(snapshot.time, "time", return_value=1000.0):
        assert (await snapshot.read_snapshots([CMD]))[CMD][0].age_s == 0.0


async def test_an_age_counts_the_time_the_read_took(cache, monkeypatch):
    # 59.8 s old when the read sets out, and Redis takes half a second: the
    # age is the record's as the read answers, past a minute.
    await _write(_kept(DL, at=940.2), [])
    clock = [1000.0]
    read_kept = snapshot.read_kept

    async def slow(command_ids):
        got = await read_kept(command_ids)
        clock[0] += 0.5
        return got

    monkeypatch.setattr(snapshot, "read_kept", slow)
    with patch.object(snapshot.time, "time", side_effect=lambda: clock[0]):
        assert (await snapshot.read_snapshots([CMD]))[CMD][0].age_s == 60.3


async def test_with_redis_off_nothing_is_sent_and_a_read_says_it_could_not():
    off = Cache()
    off.enabled = False
    with patch.object(registry, "get_cache_client", return_value=off):
        with pytest.raises(registry.ProgressUnavailable):
            await snapshot.read_snapshots([CMD])
        assert await _write(_kept(DL), [DL]) is None
        await job_progress.end_job(ADDRESS)
    assert off.client.published == []


async def test_a_write_that_fails_says_so_and_nothing_raises(cache):
    cache.client.fail = True
    # None, not False: the write may be tried again.
    assert await _write(_kept(DL), [DL]) is None
    with pytest.raises(registry.ProgressUnavailable):
        await snapshot.read_snapshots([CMD])
    await job_progress.end_job(ADDRESS)
