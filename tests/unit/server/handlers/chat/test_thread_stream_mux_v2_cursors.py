"""A run the client resumes by cursor keeps its place until the ledger answers.

``unknown_run`` makes the client forget the run and its cursor, so only a
ledger that has no such run may say it. After a read that failed the run waits
on the same socket, and the others stream meanwhile.
"""

import asyncio
import datetime
import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.server.database.runs import lifecycle, subagent_runs
from src.server.handlers.chat import thread_stream_mux_v2 as mux

THREAD = "11111111-1111-1111-1111-111111111111"
RUN = "22222222-2222-2222-2222-222222222222"
CURSOR = "5-0"
LIVE = "99999999-9999-9999-9999-999999999999"
SETTLED = {
    "task_run_id": RUN,
    "task_id": "abc",
    "thread_id": THREAD,
    "status": "completed",
    "started_at": datetime.datetime(2026, 7, 1, tzinfo=datetime.timezone.utc),
    "finalized_at": datetime.datetime(2026, 7, 1, 0, 3, tzinfo=datetime.timezone.utc),
}

pytestmark = pytest.mark.asyncio


@pytest.fixture
def ledger(monkeypatch):
    """The ledger reads, all empty: a test fills in what it needs."""
    answers = MagicMock(
        get_task_run=AsyncMock(return_value=None),
        list_open_runs_for_thread=AsyncMock(return_value=[]),
        list_recently_finalized_runs_for_thread=AsyncMock(return_value=[]),
        get_run=AsyncMock(return_value=None),
        get_active_run=AsyncMock(return_value=None),
    )
    for module, names in (
        (subagent_runs, ("get_task_run", "list_open_runs_for_thread", "list_recently_finalized_runs_for_thread")),
        (lifecycle, ("get_run", "get_active_run")),
    ):
        for name in names:
            monkeypatch.setattr(module, name, getattr(answers, name))
    return answers


@pytest.fixture
def reads():
    """The cursors of every stream read, in order."""
    return []


@pytest.fixture
def frames(ledger, reads, monkeypatch):
    """Runs a socket resuming the runs given until it ends or goes quiet, and
    returns every frame it sent as ``(event, data)``."""

    async def xread(streams, block=None, count=None):
        reads.append(streams)
        await asyncio.sleep(0.01)

    async def quiet_watch(*_a):
        await asyncio.sleep(3600)
        yield ""

    cache = MagicMock(enabled=True)
    cache.client.hgetall = AsyncMock(return_value={})
    cache.client.xrevrange = AsyncMock(return_value=[(b"9-0", {})])
    cache.client.xrange = AsyncMock(return_value=[(b"1-0", {})])
    monkeypatch.setattr(mux, "get_cache_client", lambda: cache)
    monkeypatch.setattr(
        mux.stream_pool, "get_stream_reader_client", AsyncMock(return_value=MagicMock(xread=xread))
    )
    monkeypatch.setattr(mux, "watch_wakes", quiet_watch)
    monkeypatch.setattr(mux, "_LOOKUP_RETRY_S", 0.03)
    monkeypatch.setattr(mux, "_KEEPALIVE_S", 0.3)

    async def run(*run_ids, at_first_frame=None):
        out = []
        gen = mux.stream_thread_mux_v2(THREAD, dict.fromkeys(run_ids, CURSOR))
        try:
            async with asyncio.timeout(5):
                async for frame in gen:
                    if frame.startswith(": ping"):
                        break
                    if at_first_frame == []:
                        at_first_frame.append(ledger.get_task_run.await_count)
                    event, data = frame.strip().split("\n", 1)
                    out.append(
                        (event.removeprefix("event: "), json.loads(data.removeprefix("data: ")))
                    )
        finally:
            await gen.aclose()
        return out

    return run


def _opened(out):
    return [(d["chan"].removeprefix("run:"), d["mode"]) for e, d in out if e == "chan_open"]


async def test_a_live_run_streams_while_the_ledger_is_down(ledger, frames):
    """One lookup is tried at attach, however many cursors wait: each can take
    the pool's whole timeout."""
    ledger.get_active_run.return_value = {"conversation_response_id": LIVE}
    at_first_frame = []
    ledger.get_task_run.side_effect = RuntimeError("db down")

    out = await frames(*(RUN.replace("2", d) for d in "345"), at_first_frame=at_first_frame)

    assert _opened(out) == [(LIVE, "replay")]
    assert ("chan_caught_up", {"chan": f"run:{LIVE}"}) in out
    assert "unknown_run" not in str(out)
    assert at_first_frame == [1]


async def test_a_waiting_run_resumes_at_its_cursor_once_the_ledger_answers(ledger, frames, reads):
    ledger.get_active_run.return_value = {"conversation_response_id": LIVE}
    ledger.get_task_run.side_effect = [RuntimeError("db down")] * 2 + [SETTLED] * 9

    out = await frames(RUN)

    assert _opened(out) == [(LIVE, "replay"), (RUN, "drain")]
    stream = f"subagent:stream:{THREAD}:{RUN}".encode()
    assert next(r[stream] for r in reads if stream in r) == CURSOR.encode()


async def test_a_waiting_run_the_ledger_disowns_is_unknown(ledger, frames):
    ledger.get_task_run.side_effect = [RuntimeError("db down")] + [None] * 9

    assert await frames(RUN) == [("chan_close", {"chan": f"run:{RUN}", "reason": "unknown_run"})]


async def test_no_list_opens_a_waiting_run_from_its_start(ledger, frames):
    ledger.list_recently_finalized_runs_for_thread.return_value = [SETTLED]
    ledger.get_task_run.side_effect = RuntimeError("db down")

    assert await frames(RUN) == []


async def test_a_waiting_cursor_holds_its_place_under_the_cap(ledger, frames, monkeypatch):
    """The client sends it beside the cursor of every open run, and is refused
    past the cap. A run that just settled is kept for the next socket instead,
    whose lists may no longer reach back to it."""
    kept = AsyncMock(return_value=True)
    monkeypatch.setattr(mux, "_store_pending", kept)
    monkeypatch.setattr(mux, "_MAX_CHANNELS", 1)
    ledger.list_recently_finalized_runs_for_thread.return_value = [{**SETTLED, "task_run_id": LIVE}]
    ledger.get_task_run.side_effect = RuntimeError("db down")

    assert await frames(RUN) == []
    assert [c.args[1:] for c in kept.await_args_list] == [(THREAD, LIVE, "task:abc")]


async def test_a_run_new_to_the_client_takes_no_cursors_place(ledger, frames, monkeypatch):
    """The client keeps every cursor it sent, so opening one more run beside
    them would put its next request past the cap. The new run is kept for the
    next socket too."""
    kept = AsyncMock(return_value=True)
    monkeypatch.setattr(mux, "_store_pending", kept)
    monkeypatch.setattr(mux, "_MAX_CHANNELS", 2)
    ledger.get_active_run.return_value = {"conversation_response_id": LIVE}
    ledger.get_task_run.side_effect = [RuntimeError("db down")] + [SETTLED] * 9
    other = RUN.replace("2", "3")

    assert sorted(_opened(await frames(RUN, other))) == [(RUN, "drain"), (other, "drain")]
    assert [c.args[1:] for c in kept.await_args_list] == [(THREAD, LIVE, "main")]


async def test_a_run_left_out_at_attach_opens_once_it_has_settled(ledger, frames, monkeypatch):
    """A short run can end before the first rescan, when no list of open runs
    names it any more: the client still hears of it and its end."""
    monkeypatch.setattr(mux, "_MAX_CHANNELS", 1)
    monkeypatch.setattr(mux, "_RESCAN_INTERVAL_S", 0.05)
    monkeypatch.setattr(mux, "_store_pending", AsyncMock(return_value=True))
    mux.get_cache_client().client.xrange.return_value = []
    ledger.get_active_run.side_effect = [{"conversation_response_id": LIVE}] + [None] * 99
    ledger.get_task_run.return_value = SETTLED
    ledger.get_run.return_value = {"status": "completed", "conversation_thread_id": THREAD}

    assert _opened(await frames(RUN)) == [(RUN, "drain"), (LIVE, "drain")]


async def test_waiting_runs_share_a_few_ledger_reads(ledger, frames):
    """Their streams gone, each asks for its row once more: every read holds a
    pooled connection."""
    mux.get_cache_client().client.xrange.return_value = []
    asking = most = calls = 0

    async def read(_run_id):
        nonlocal asking, most, calls
        calls += 1
        if calls == 1:
            raise RuntimeError("db down")
        asking += 1
        most = max(most, asking)
        await asyncio.sleep(0.01)
        asking -= 1
        return SETTLED

    ledger.get_task_run.side_effect = read

    out = await frames(*(RUN.replace("2", d) for d in "23456789"))

    assert len([e for e, _ in out if e == "chan_close"]) == 8
    assert most == mux._LOOKUPS_AT_ONCE


async def test_a_lookup_that_keeps_failing_holds_up_no_other_run(ledger, frames):
    failing = RUN.replace("2", "3")

    async def read(run_id):
        if run_id == failing:
            raise RuntimeError("bad page")
        return SETTLED

    ledger.get_task_run.side_effect = read

    assert _opened(await frames(failing, RUN)) == [(RUN, "drain")]


async def test_a_waiting_run_opens_and_is_read_while_the_ledgers_next_read_stalls(ledger, frames, reads):
    """One answer is all a waiting run needs to open at its cursor and have
    its stream read until it runs dry."""
    ledger.get_active_run.return_value = {"conversation_response_id": LIVE}
    asked = 0

    async def read(_run_id):
        nonlocal asked
        asked += 1
        if asked == 1:
            raise RuntimeError("db down")
        if asked > 2:
            await asyncio.sleep(3600)
        return SETTLED

    ledger.get_task_run.side_effect = read

    out = await frames(RUN)

    assert (RUN, "drain") in _opened(out)
    stream = f"subagent:stream:{THREAD}:{RUN}".encode()
    assert len([r for r in reads if stream in r]) > 1


@pytest.mark.parametrize("run_id", [RUN, "not-a-uuid", "2-" + "2" * 31])
async def test_a_run_the_ledger_does_not_have_is_unknown_at_once(ledger, frames, run_id):
    """An id not spelled as the server writes one can name no run, and asked of
    the ledger could fail on every read."""
    if run_id != RUN:
        ledger.get_task_run.side_effect = RuntimeError("invalid input syntax for type uuid")

    assert await frames(run_id) == [("chan_close", {"chan": f"run:{run_id}", "reason": "unknown_run"})]
