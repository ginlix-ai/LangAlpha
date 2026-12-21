"""A message that asked for a report-back has its watch reserved where it is
taken in: around the POST of its own turn (``_take_in``), kept only if that
turn may have been admitted; or around a live turn's hold
(``watch_for_hold``), kept only if the hold wins it. A watch that cannot be
had then sends the message anyway, telling its reader to message the sender
instead. Run on the Redis fake the hand-off suite runs ``reserve``'s
scripts on."""

from __future__ import annotations

import asyncio

from unittest.mock import AsyncMock, patch

import pytest
from harness.agent.middleware.steering import SteeredReport

from src.server.contracts import handoff_keys as keys
from src.server.contracts.handoff_keys import ORIGIN_THREAD_META
from src.server.database.agent_messages import AGENT_MESSAGE_HOOK
from src.server.models.chat import AgentMessageReport
from src.server.services.report_back import agent_message as rb
from src.server.services.report_back.notify_turn import TakenIn
from tests.unit.server.handlers.chat.redis_fakes import FakeCache, seed_dispatched

RECEIVER = "33333333-3333-3333-3333-333333333333"
HOME = "22222222-2222-2222-2222-222222222222"
OTHER_HOME = "44444444-4444-4444-4444-444444444444"
USER = "u-1"


def _job(job_id: str = "job-1", *, sender: str = HOME, report_back: str | None = "requested") -> dict:
    payload = {
        "sender_thread_id": sender,
        "sender_kind": "home",
        "message_id": f"m-{job_id}",
        "text": "Add Q3 to the table.",
        "user_id": USER,
    }
    if report_back:
        payload["report_back"] = report_back
    return {
        "hook_outbox_id": job_id,
        "hook_type": AGENT_MESSAGE_HOOK,
        "conversation_thread_id": RECEIVER,
        "payload": payload,
    }


def _owed() -> rb.OwedNotice:
    report = AgentMessageReport(
        kind="agent_message",
        thread_id=HOME,
        sender_kind="home",
        message_id="m-1",
        text="Add Q3 to the table.",
    )
    return rb.OwedNotice(report, USER, "ws-r", sender="home")


@pytest.fixture
def world():
    """Both threads there, no run of the job's key yet, the receiving run
    reporting nowhere; Redis the fake."""
    cache = FakeCache()
    threads = {
        RECEIVER: {"workspace_id": "ws-r"},
        HOME: {"workspace_id": "home-ws"},
        OTHER_HOME: {"workspace_id": "home-ws"},
    }
    found = AsyncMock(return_value=None)
    run = AsyncMock(return_value={"metadata": {}})
    with (
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch.object(rb, "read_thread", AsyncMock(side_effect=lambda t: threads.get(t))),
        patch("src.server.database.runs.lifecycle.find_run_by_request_key", found),
        patch("src.server.database.runs.lifecycle.get_run", run),
    ):
        yield type("World", (), {"cache": cache, "threads": threads, "found": found, "run": run})


def _watching(cache) -> bool:
    return RECEIVER in cache.client.sets.get(keys.watch_key(HOME), set())


# -- around its own turn's POST ----------------------------------------------


@pytest.mark.asyncio
async def test_the_turn_carries_the_watch_reserved_around_its_post(world):
    async with rb._take_in(_job(), _owed()) as taken:
        route, body = rb.PIPELINES[AGENT_MESSAGE_HOOK].turn(taken.owed, "key-1")
        gen = world.cache.kv[keys.origin_key(RECEIVER)]["dispatch_gen"]
        assert body[ORIGIN_THREAD_META] == HOME and body["origin_dispatch_gen"] == gen
        assert body["query_type"] == "system" and "report_source" in body
        taken.settle("dispatched")

    assert _watching(world.cache)
    assert world.cache.kv[keys.origin_key(RECEIVER)]["dispatch_gen"] == gen


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["cap", "full", "superseded", "deleted", "drop", "lost"])
async def test_a_post_that_started_nothing_gives_the_watch_back(world, outcome):
    async with rb._take_in(_job(), _owed()) as taken:
        assert _watching(world.cache)
        taken.settle(outcome)

    assert not _watching(world.cache)
    assert keys.origin_key(RECEIVER) not in world.cache.kv


@pytest.mark.asyncio
@pytest.mark.parametrize("carries", [True, False], ids=["its-own-run", "an-earlier-posts-run"])
async def test_a_post_answered_with_a_run_keeps_the_watch_only_if_the_run_took_it(
    world, carries
):
    """A POST answered with the run an earlier POST of the job started (a
    reclaimed job's ``duplicate_request``) did not admit this generation:
    nothing would ever clear it."""
    has = AsyncMock(return_value=carries)
    with patch("src.server.database.runs.lifecycle.run_has_dispatch_gen", has):
        async with rb._take_in(_job(), _owed()) as taken:
            gen = taken.owed.watch["origin_dispatch_gen"]
            taken.settle("dispatched", "run-1")

    has.assert_awaited_once_with("run-1", gen)
    assert _watching(world.cache) is carries


@pytest.mark.asyncio
async def test_a_cancel_while_the_run_is_read_keeps_the_watch(world):
    """Cancelled while it reads whether the run took the watch: the read is
    shielded and the watch kept, never rolled back under a run that may
    carry it."""
    import asyncio

    reading, release = asyncio.Event(), asyncio.Event()

    async def slow_read(run_id, gen):
        reading.set()
        await release.wait()
        return True

    async def take_in():
        async with rb._take_in(_job(), _owed()) as taken:
            taken.settle("dispatched", "run-1")

    with patch("src.server.database.runs.lifecycle.run_has_dispatch_gen", slow_read):
        task = asyncio.create_task(take_in())
        await reading.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()

    assert _watching(world.cache)


@pytest.mark.asyncio
async def test_a_post_with_no_definite_answer_keeps_the_watch(world):
    """Its turn may have been admitted under the watch: the retry's
    request-key dedup finds it."""
    async with rb._take_in(_job(), _owed()) as taken:
        await taken.on_unanswered()
        taken.settle("lost")

    assert _watching(world.cache)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "unanswered", "kept"),
    [
        (asyncio.CancelledError, False, True),
        (RuntimeError, True, True),
        (RuntimeError, False, False),
    ],
    ids=["cancel-mid-post", "error-after-an-unanswered-post", "error-before-any-post"],
)
async def test_a_post_cut_short_keeps_the_watch_only_if_a_post_may_have_gone(
    world, error, unanswered, kept
):
    """A cancel may land while a POST is out, and an unanswered POST may
    have been admitted: the watch stays. An error outside any POST (the
    recheck before the first one failing) admitted nothing: it goes back."""
    with pytest.raises(error):
        async with rb._take_in(_job(), _owed()) as taken:
            if unanswered:
                await taken.on_unanswered()
            raise error("cut short")

    assert _watching(world.cache) is kept
    assert (keys.origin_key(RECEIVER) in world.cache.kv) is kept


@pytest.mark.asyncio
async def test_a_turn_an_earlier_post_started_takes_nothing_again(world):
    world.found.return_value = {"conversation_response_id": "run-1"}

    async with rb._take_in(_job(), _owed()) as taken:
        assert taken.owed.watch is None and not taken.owed.unwired
        taken.settle("dispatched")

    assert keys.origin_key(RECEIVER) not in world.cache.kv


@pytest.mark.asyncio
@pytest.mark.parametrize("report_back", [None, "elsewhere", "not_analyst"])
async def test_a_message_that_asked_for_no_watch_reserves_none(world, report_back):
    async with rb._take_in(_job(report_back=report_back), _owed()) as taken:
        assert taken.owed.watch is None and not taken.owed.unwired
        taken.settle("dispatched")

    assert keys.origin_key(RECEIVER) not in world.cache.kv


@pytest.mark.asyncio
async def test_a_watch_another_thread_took_since_the_send_asks_the_reader_to_write(world):
    """The message still goes; the sender hears from the reader instead."""
    seed_dispatched(world.cache, OTHER_HOME, [RECEIVER], USER)

    async with rb._take_in(_job(), _owed()) as taken:
        _, body = rb.PIPELINES[AGENT_MESSAGE_HOOK].turn(taken.owed, "key-1")
        taken.settle("dispatched")

    assert ORIGIN_THREAD_META not in body
    assert body["messages"][0]["content"].endswith(rb.UNWIRED_NOTE)
    assert world.cache.kv[keys.origin_key(RECEIVER)]["home_thread_id"] == OTHER_HOME


@pytest.mark.asyncio
async def test_a_sender_gone_since_the_send_reserves_nothing(world):
    del world.threads[HOME]

    async with rb._take_in(_job(), _owed()) as taken:
        assert taken.owed.watch is None and not taken.owed.unwired

    assert keys.origin_key(RECEIVER) not in world.cache.kv


def test_taken_in_keeps_only_what_may_have_been_admitted():
    taken = TakenIn(None)
    taken.settle("dispatched")
    assert taken.admitted_maybe
    for outcome in ("cap", "full", "superseded", "deleted", "drop", "lost", "taken", "busy"):
        taken = TakenIn(None)
        taken.settle(outcome)
        assert not taken.admitted_maybe, outcome
    taken = TakenIn(None, unanswered=True)
    taken.settle("cap")
    assert taken.admitted_maybe


# -- around a live turn's hold -------------------------------------------------


def _offer(job_id: str) -> SteeredReport:
    return SteeredReport(job_id=job_id, content=f"message {job_id}")


@pytest.mark.asyncio
async def test_a_hold_that_wins_the_message_keeps_its_watch(world):
    async with rb.watch_for_hold("run-1", RECEIVER, [_job()]) as taking:
        assert taking.offers([_offer("job-1")]) == [_offer("job-1")]
        gen = world.cache.kv[keys.origin_key(RECEIVER)]["dispatch_gen"]
        assert (taking.watch.home, taking.watch.gen) == (HOME, gen)
        assert list(taking.watch.job_ids) == ["job-1"]
        await taking.held({"job-1"})

    assert _watching(world.cache)


@pytest.mark.asyncio
async def test_a_hold_of_several_messages_records_every_request(world):
    """Held at once under one watch, each message's request is recorded,
    oldest first, so the report reaches where each was asked, an
    automation's delivery included; a message that recorded none adds
    none."""
    from src.server.services.report_back.handoff import requested_from as RF

    older, newer = _job("job-1"), _job("job-2")
    older["payload"]["requested_from"] = {"asked": "a", "delivery": {"id": "run-a"}}
    newer["payload"]["requested_from"] = {"asked": "b"}
    jobs = [older, _job("job-0"), newer]

    async with rb.watch_for_hold("run-1", RECEIVER, jobs) as taking:
        await taking.held({"job-1", "job-2"})

    origin = world.cache.kv[keys.origin_key(RECEIVER)]
    assert origin[RF.KEY] == [{"asked": "a", "delivery": {"id": "run-a"}}, {"asked": "b"}]


@pytest.mark.asyncio
async def test_a_hold_records_only_the_requests_of_the_messages_it_won(world):
    """A message claimed for its own turn between the listing and the hold
    reserves its request there: the run that never read it does not recall
    it, while the requests already waiting on the pair stay."""
    from src.server.services.report_back.handoff import requested_from as RF

    seed_dispatched(world.cache, HOME, [RECEIVER], USER)
    world.cache.kv[keys.origin_key(RECEIVER)][RF.KEY] = [{"asked": "earlier"}]
    lost, won = _job("job-1"), _job("job-2")
    lost["payload"]["requested_from"] = {"asked": "a", "delivery": {"id": "run-a"}}
    won["payload"]["requested_from"] = {"asked": "b"}

    async with rb.watch_for_hold("run-1", RECEIVER, [lost, won]) as taking:
        assert world.cache.kv[keys.origin_key(RECEIVER)][RF.KEY] == [
            {"asked": "earlier"},
            {"asked": "a", "delivery": {"id": "run-a"}},
            {"asked": "b"},
        ]
        await taking.held({"job-2"})

    origin = world.cache.kv[keys.origin_key(RECEIVER)]
    assert origin["dispatch_gen"] == taking.watch.gen
    assert origin[RF.KEY] == [{"asked": "earlier"}, {"asked": "b"}]


@pytest.mark.asyncio
async def test_a_hold_that_loses_the_message_gives_the_watch_back(world):
    """The run ended, or its executor claimed the row first: the turn that
    reads it reserves again."""
    async with rb.watch_for_hold("run-1", RECEIVER, [_job()]) as taking:
        await taking.held(set())

    assert not _watching(world.cache)
    assert keys.origin_key(RECEIVER) not in world.cache.kv


@pytest.mark.asyncio
async def test_a_hold_refreshing_the_runs_own_watch_restores_it_when_lost(world):
    """The run took a hand-off from the same Home; the message's watch is a
    newer generation of the same pair, and a lost hold puts the run's back."""
    seed_dispatched(world.cache, HOME, [RECEIVER], USER)
    world.cache.kv[keys.origin_key(RECEIVER)]["dispatch_gen"] = "g-run"
    world.run.return_value = {"metadata": {"origin_home_thread_id": HOME}}

    async with rb.watch_for_hold("run-1", RECEIVER, [_job()]) as taking:
        assert taking.watch.gen != "g-run"

    assert world.cache.kv[keys.origin_key(RECEIVER)]["dispatch_gen"] == "g-run"
    assert _watching(world.cache)


@pytest.mark.asyncio
async def test_a_run_reports_to_one_thread_and_leaves_the_others_for_later(world):
    """The run reports to Home already: a watched message from another
    thread waits for a turn of its own; unwatched messages are taken in."""
    world.run.return_value = {"metadata": {"origin_home_thread_id": HOME}}
    jobs = [_job("job-1"), _job("job-2", sender=OTHER_HOME), _job("job-3", report_back=None)]

    async with rb.watch_for_hold("run-1", RECEIVER, jobs) as taking:
        offers = taking.offers([_offer(j["hook_outbox_id"]) for j in jobs])
        assert [r.job_id for r in offers] == ["job-1", "job-3"]
        assert list(taking.watch.job_ids) == ["job-1"]
        await taking.held({"job-1", "job-3"})

    assert keys.origin_key(RECEIVER) in world.cache.kv
    assert RECEIVER not in world.cache.client.sets.get(keys.watch_key(OTHER_HOME), set())


@pytest.mark.asyncio
async def test_a_run_reporting_nowhere_reports_to_the_oldest_watched_sender(world):
    jobs = [_job("job-1", sender=OTHER_HOME), _job("job-2")]

    async with rb.watch_for_hold("run-1", RECEIVER, jobs) as taking:
        assert taking.watch.home == OTHER_HOME
        assert [r.job_id for r in taking.offers([_offer("job-1"), _offer("job-2")])] == ["job-1"]


@pytest.mark.asyncio
async def test_a_watch_that_cannot_be_had_takes_the_message_in_with_the_note(world):
    seed_dispatched(world.cache, OTHER_HOME, [RECEIVER], USER)

    async with rb.watch_for_hold("run-1", RECEIVER, [_job()]) as taking:
        assert taking.watch is None
        (offer,) = taking.offers([_offer("job-1")])
        await taking.held({"job-1"})

    assert offer.content == f"message job-1\n{rb.UNWIRED_NOTE}"
    assert world.cache.kv[keys.origin_key(RECEIVER)]["home_thread_id"] == OTHER_HOME


@pytest.mark.asyncio
async def test_a_hold_with_no_watched_message_reserves_nothing(world):
    async with rb.watch_for_hold("run-1", RECEIVER, [_job(report_back=None)]) as taking:
        assert taking.watch is None
        assert taking.offers([_offer("job-1")]) == [_offer("job-1")]

    world.run.assert_not_awaited()
    assert keys.origin_key(RECEIVER) not in world.cache.kv
