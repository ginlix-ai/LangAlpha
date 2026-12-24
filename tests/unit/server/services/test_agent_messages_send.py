"""``agent_messages.send``: reach, a retried or cancelled send counting once
toward the loop limit and answered with where it went, and the limit's keys."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from harness.agent.wire import TurnOrigin

from src.server.services import agent_messages as svc

USER = "11111111-1111-1111-1111-111111111111"
SENDER = "22222222-2222-2222-2222-222222222222"
TARGET = "33333333-3333-3333-3333-333333333333"
WS = "55555555-5555-5555-5555-555555555555"
#: A send's first write, as a retry reads it back.
_FIRST = svc.db.Written(TARGET)


def _thread(thread_id, **extra):
    return {
        "thread_id": thread_id,
        "user_id": USER,
        "personal": True,
        "archived_at": None,
        "workspace_status": "active",
        "workspace_id": WS,
        "workspace_name": "Ws",
        "title": "t",
        **extra,
    }


@pytest.fixture
def db():
    reads = {TARGET: _thread(TARGET), SENDER: _thread(SENDER)}
    with (
        patch.object(svc.db, "read_thread", AsyncMock(side_effect=lambda t: reads.get(t))),
        patch.object(svc.db, "written", AsyncMock(return_value=None)),
        patch.object(svc.db, "enqueue_agent_message", AsyncMock(return_value="written")) as enq,
        patch.object(svc, "_count_pair", AsyncMock(return_value=("k", 1))),
        patch.object(svc, "_uncount", AsyncMock()) as uncount,
        patch.object(svc, "_nudge"),
        patch.object(svc, "is_home_id", lambda user, ws: False),
    ):
        yield enq, uncount


async def _send(**kw):
    return await svc.send(
        **{
            "user_id": USER,
            "sender_thread_id": SENDER,
            "run_id": "r-1",
            "target_thread_id": TARGET,
            "text": "hi",
            "message_id": "m-1",
            **kw,
        }
    )


def _written_after_write(enq, *, ours: bool = True, report_back=None):
    """``db.written`` for a send whose write raised or was cancelled: nothing
    at the send's opening read, then the row the write left, made by this
    attempt (its mark from the payload the write was given) or by a copy;
    ``ours=None`` finds nothing."""
    reads = iter([None])

    def written(message_id):
        if next(reads, "probe") is None or ours is None:
            return None
        mark = enq.await_args.kwargs["payload"]["attempt"] if ours else "a-copy"
        return svc.db.Written(TARGET, report_back, mark)

    return AsyncMock(side_effect=written)


@pytest.mark.asyncio
async def test_a_retried_send_is_sent_and_uncounted(db):
    enq, uncount = db
    enq.return_value = "duplicate"
    origin = TurnOrigin("agent", "cli", thread_id=TARGET)

    result = await _send(origin=origin)

    assert result.sent and result.message_id == "m-1"
    uncount.assert_awaited_once_with("k")


@pytest.mark.asyncio
async def test_a_first_send_stays_counted(db):
    enq, uncount = db
    result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.sent
    uncount.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_receiver_gone_since_the_read_is_refused_and_uncounted(db):
    enq, uncount = db
    enq.return_value = "no_receiver"

    result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.refusal == "archived"
    uncount.assert_awaited_once_with("k")


@pytest.mark.asyncio
async def test_reach_does_not_depend_on_what_started_the_turn(db):
    """No computer or origin is weighed: a turn nothing started reaches the
    same threads."""
    assert (await _send(origin=None)).sent


@pytest.mark.asyncio
async def test_an_automations_message_says_whose_run_it_is(db):
    enq, _ = db
    origin = TurnOrigin("automation", name="Nightly", saved_from=TARGET)

    await _send(origin=origin)

    payload = enq.await_args.kwargs["payload"]
    assert payload["sender_kind"] == "automation"
    assert payload["sender_name"] == "Nightly"
    assert payload["sent_by_run_id"] == "r-1"


def _bot(bot_id, name, handle):
    return {"bot_id": bot_id, "bot_name": name, "bot_handle": handle}


@pytest.mark.asyncio
async def test_a_bots_conversation_is_named_as_the_bot_at_either_end(db):
    """The sender's bot rides the message, for the reader and its row; the
    receiver's comes back on the result, for the sender's slip."""
    enq, _ = db
    reads = {
        SENDER: _thread(SENDER, **_bot("b-rio", "Rio", "rio")),
        TARGET: _thread(TARGET, **_bot("b-otto", "Otto", "otto")),
    }
    with patch.object(svc.db, "read_thread", AsyncMock(side_effect=lambda t: reads.get(t))):
        result = await _send()

    assert result.sent
    assert result.bot == {"bot_id": "b-otto", "name": "Otto", "handle": "otto"}
    payload = enq.await_args.kwargs["payload"]
    assert payload["sender_bot"] == {"bot_id": "b-rio", "name": "Rio", "handle": "rio"}
    assert payload["sender_kind"] == "workspace"


@pytest.mark.asyncio
async def test_a_thread_that_is_no_bots_names_no_bot(db):
    enq, _ = db
    reads = {
        SENDER: _thread(SENDER, **_bot(None, None, None)),
        TARGET: _thread(TARGET, **_bot(None, None, None)),
    }
    with patch.object(svc.db, "read_thread", AsyncMock(side_effect=lambda t: reads.get(t))):
        result = await _send()

    assert result.sent and result.bot is None
    assert "sender_bot" not in enq.await_args.kwargs["payload"]


@pytest.mark.asyncio
async def test_a_retry_of_a_written_send_at_the_limit_is_sent_not_refused(db):
    """The send at the limit went through; its retry would count past it."""
    enq, uncount = db
    with (
        patch.object(svc.db, "written", AsyncMock(return_value=_FIRST)),
        patch.object(svc, "_count_pair", AsyncMock(return_value=("k", svc.PAIR_LIMIT + 1))) as count,
    ):
        result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.sent and result.message_id == "m-1"
    count.assert_not_awaited()
    enq.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_copy_over_the_limit_whose_twin_wrote_the_message_is_sent(db):
    """Two copies of one call at the limit: one writes, the other counts past
    it; the message went, so the second answers sent, its slot given back."""
    enq, uncount = db
    with (
        patch.object(svc.db, "written", AsyncMock(side_effect=[None, _FIRST])),
        patch.object(svc, "_count_pair", AsyncMock(return_value=("k", svc.PAIR_LIMIT + 1))),
    ):
        result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.sent and result.message_id == "m-1"
    uncount.assert_awaited_once_with("k")
    enq.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_send_over_the_limit_with_nothing_written_is_refused(db):
    enq, uncount = db
    with patch.object(svc, "_count_pair", AsyncMock(return_value=("k", svc.PAIR_LIMIT + 1))):
        result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.refusal == "loop_limit"
    uncount.assert_awaited_once_with("k")


@pytest.mark.asyncio
async def test_a_send_cancelled_before_its_write_gives_its_slot_back(db):
    enq, uncount = db
    enq.side_effect = asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    uncount.assert_awaited_once_with("k")


@pytest.mark.asyncio
async def test_a_send_cancelled_after_its_write_committed_keeps_its_slot(db):
    enq, uncount = db
    enq.side_effect = asyncio.CancelledError()
    with patch.object(svc.db, "written", _written_after_write(enq)):
        with pytest.raises(asyncio.CancelledError):
            await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    uncount.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("spelling", [str.upper, lambda t: t.replace("-", "")], ids=["upper", "bare"])
async def test_a_sender_spelled_another_way_still_names_the_target_as_itself(db, spelling):
    """The route takes a thread id in any spelling; a self-send must not slip
    past the comparison by being written differently."""
    enq, _ = db

    result = await svc.send(
        user_id=USER,
        sender_thread_id=spelling(TARGET),
        run_id="r-1",
        target_thread_id=TARGET,
        text="hi",
        message_id="m-1",
        origin=TurnOrigin("agent", "cli", thread_id=TARGET),
    )

    assert result.refusal == "self"
    enq.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_write_whose_answer_was_lost_but_committed_is_sent_and_stays_counted(db):
    """The commit can land before its answer is lost; telling the model it
    failed would have it send the message twice."""
    enq, uncount = db
    enq.side_effect = RuntimeError("connection reset")
    with patch.object(svc.db, "written", _written_after_write(enq)):
        result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.sent and result.message_id == "m-1"
    uncount.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failed_write_nothing_shows_was_made_fails_and_gives_its_slot_back(db):
    enq, uncount = db
    enq.side_effect = RuntimeError("connection reset")
    with patch.object(svc.db, "written", AsyncMock(side_effect=[None, None])):
        result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.refusal == "failed"
    uncount.assert_awaited_once_with("k")


@pytest.mark.asyncio
async def test_a_failed_write_that_cannot_be_checked_keeps_its_slot(db):
    """It may have gone: keeping the slot only refuses a message sooner."""
    enq, uncount = db
    enq.side_effect = RuntimeError("connection reset")
    with patch.object(svc.db, "written", AsyncMock(side_effect=[None, RuntimeError("db")])):
        result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.refusal == "failed"
    uncount.assert_not_awaited()


# --- The loop limit's keys ---------------------------------------------------


def test_every_spelling_of_a_thread_counts_under_one_key():
    upper, bare = SENDER.upper(), TARGET.replace("-", "")

    assert svc.wrote_key(upper) == svc.wrote_key(SENDER)
    assert svc.pair_key(upper, "g1", bare, "g2") == svc.pair_key(SENDER, "g1", TARGET, "g2")
    # Either direction is the same pair.
    assert svc.pair_key(TARGET, "g2", SENDER, "g1") == svc.pair_key(SENDER, "g1", TARGET, "g2")


class _Cache:
    """The cache client calls the loop limit makes, over a dict."""

    def __init__(self):
        self.values: dict = {}
        self.client = MagicMock()
        self.client.eval = AsyncMock(return_value=0)

    async def set(self, key, value, ttl=None):
        self.values[key] = value
        return True

    async def mget(self, keys, *, strict=False):
        return [self.values.get(k) for k in keys]

    async def bump(self, key, ttl):
        self.values[key] = self.values.get(key, 0) + 1
        return self.values[key]


@pytest.fixture
def cache():
    fake = _Cache()
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=fake):
        yield fake


@pytest.mark.asyncio
async def test_each_user_message_gives_the_thread_a_generation_never_used_before(cache):
    await svc.note_user_wrote(SENDER)
    first = cache.values[svc.wrote_key(SENDER)]
    await svc.note_user_wrote(SENDER)

    assert cache.values[svc.wrote_key(SENDER)] != first


@pytest.mark.asyncio
async def test_the_user_writing_starts_the_pairs_count_again(cache):
    for _ in range(3):
        key, count = await svc._count_pair(SENDER, TARGET)
    assert count == 3

    await svc.note_user_wrote(TARGET)
    fresh, count = await svc._count_pair(SENDER, TARGET)

    assert count == 1 and fresh != key


@pytest.mark.asyncio
async def test_a_pair_neither_user_wrote_in_is_counted(cache):
    key, count = await svc._count_pair(SENDER, TARGET)

    assert count == 1
    assert key == svc.pair_key(SENDER, "0", TARGET, "0")


@pytest.mark.asyncio
async def test_uncounting_is_one_redis_step(cache):
    """A decrement then a separate delete could drop a count another send
    added between them."""
    await svc._uncount("k")

    cache.client.eval.assert_awaited_once_with(svc._UNCOUNT, 1, "k")
    assert "DECR" in svc._UNCOUNT and "DEL" in svc._UNCOUNT


@pytest.mark.asyncio
async def test_a_retry_goes_where_the_first_copy_went(db):
    """The target the retry names now (a handle given to another thread
    meanwhile, or an archived receiver) does not change where it went."""
    enq, uncount = db
    other = "44444444-4444-4444-4444-444444444444"
    with patch.object(svc.db, "written", AsyncMock(return_value=_FIRST)):
        moved = await _send(target_thread_id=other)
        gone = await _send(target_thread_id=None)

    for result in (moved, gone):
        assert (result.thread_id, result.sent, result.message_id) == (TARGET, True, "m-1")
        assert result.title == "t"
    enq.assert_not_awaited()
    uncount.assert_not_awaited()


# -- place_refusal: the check send makes ---------------------------------------------


@pytest.mark.parametrize(
    "target, refusal",
    [
        pytest.param(None, "not_found", id="no-thread"),
        pytest.param({"user_id": "someone"}, "not_found", id="anothers"),
        pytest.param({"personal": False}, "not_found", id="shared-workspace"),
        pytest.param({"archived_at": "x"}, "archived", id="archived"),
        pytest.param({"workspace_status": "deleted"}, "archived", id="deleted"),
        pytest.param({"workspace_id": "home"}, None, id="home"),
        pytest.param({"side_chat_closed": True}, "archived", id="closed-side-chat"),
        pytest.param({"bot_id": "b-1"}, None, id="a-bot"),
    ],
)
def test_place_refusal(target, refusal):
    row = None if target is None else {**_thread(TARGET), **target}
    assert svc.place_refusal(USER, row) == refusal


# ---------------------------------------------------------------------------
# Report-back: the send prechecks the watch and keeps the request
# ---------------------------------------------------------------------------


@pytest.fixture
def precheck():
    """``reserve.precheck`` as the send asks it: binding nothing."""
    with patch(
        "src.server.services.report_back.handoff.reserve.precheck",
        AsyncMock(return_value="free"),
    ) as check:
        yield check


@pytest.mark.asyncio
async def test_a_send_that_asks_for_none_checks_nothing(db, precheck):
    enq, _ = db

    result = await _send()

    assert result.sent and result.report_back is None
    precheck.assert_not_awaited()
    payload = enq.await_args.kwargs["payload"]
    assert "report_back" not in payload and "requested_from" not in payload


@pytest.mark.asyncio
async def test_a_message_to_an_analyst_carries_the_request_its_taker_sets_up(db, precheck):
    """The watch is free now: the message goes asking for it, with where the
    sending turn came from, and the turn that takes it in reserves it."""
    enq, uncount = db

    result = await _send(report_back=True, requested_from={"asked": "hi"})

    precheck.assert_awaited_once_with(SENDER, TARGET, USER)
    payload = enq.await_args.kwargs["payload"]
    assert payload["report_back"] == "requested"
    assert payload["requested_from"] == {"asked": "hi"}
    assert "origin" not in payload
    assert result.sent and result.report_back == "requested"
    uncount.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "receiver", [{"bot_id": "b", "bot_name": "Otto", "bot_handle": "otto"}, {"home": True}]
)
async def test_home_or_a_bot_is_sent_the_message_with_no_watch(db, precheck, receiver):
    """Only an analyst's conversation reports back: Home's and a bot's turns
    answer whoever wrote in them. The message still goes, and says so."""
    enq, _ = db
    home = receiver.pop("home", False)
    reads = {TARGET: _thread(TARGET, **receiver), SENDER: _thread(SENDER)}
    with (
        patch.object(svc.db, "read_thread", AsyncMock(side_effect=lambda t: reads.get(t))),
        patch.object(svc, "is_home_id", lambda user, ws: home),
    ):
        result = await _send(report_back=True, requested_from={"asked": "hi"})

    assert result.sent and result.report_back == "not_analyst"
    precheck.assert_not_awaited()
    payload = enq.await_args.kwargs["payload"]
    assert payload["report_back"] == "not_analyst" and "requested_from" not in payload


@pytest.mark.asyncio
@pytest.mark.parametrize(("answer", "why"), [("cross", "elsewhere"), ("off", "unavailable")])
async def test_a_watch_that_cannot_be_had_sends_the_message_and_says_why(
    db, precheck, answer, why
):
    precheck.return_value = answer
    enq, _ = db

    result = await _send(report_back=True, requested_from={"asked": "hi"})

    assert result.sent and result.report_back == why
    payload = enq.await_args.kwargs["payload"]
    assert payload["report_back"] == why and "requested_from" not in payload


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("answer", "refusal", "limit"),
    [("cap_thread", "report_back_cap_thread", 5), ("cap_user", "report_back_cap_user", 10)],
)
async def test_a_full_watch_refuses_the_send_and_gives_its_count_back(
    db, precheck, answer, refusal, limit
):
    """A message with a report-back counts toward the hand-off's caps; over
    one nothing is written, so the model can send it without the watch."""
    precheck.return_value = answer
    enq, uncount = db

    result = await _send(report_back=True)

    assert (result.refusal, result.limit) == (refusal, limit)
    enq.assert_not_awaited()
    uncount.assert_awaited_once_with("k")


@pytest.mark.asyncio
async def test_a_send_cancelled_while_its_watch_is_checked_gives_its_count_back(db, precheck):
    """The pair is counted before the precheck; a cancel there wrote
    nothing, so the next message between the two is not refused early."""
    precheck.side_effect = asyncio.CancelledError()
    enq, uncount = db

    with pytest.raises(asyncio.CancelledError):
        await _send(report_back=True)

    enq.assert_not_awaited()
    uncount.assert_awaited_once_with("k")


@pytest.mark.asyncio
async def test_a_duplicate_answers_as_the_copys_write_went(db, precheck):
    enq, _ = db
    enq.return_value = "duplicate"
    first = svc.db.Written(TARGET, "elsewhere", None)
    with patch.object(svc.db, "written", AsyncMock(side_effect=[None, first])):
        result = await _send(report_back=True)

    assert result.sent and result.report_back == "elsewhere"


@pytest.mark.asyncio
@pytest.mark.parametrize("first_watch", ["requested", "elsewhere", "not_analyst", None])
async def test_a_retried_send_answers_as_its_first_write(db, precheck, first_watch):
    """The tool's retry, a resume or a redelivery of the same call carries
    the same message id: what the first copy asked for, or why not, is what
    every retry is told."""
    enq, _ = db
    other = "44444444-4444-4444-4444-444444444444"
    first = svc.db.Written(TARGET, first_watch, "a-0")
    with patch.object(svc.db, "written", AsyncMock(return_value=first)):
        result = await _send(report_back=True, target_thread_id=other)

    precheck.assert_not_awaited()
    enq.assert_not_awaited()
    assert result.sent and result.thread_id == TARGET and result.report_back == first_watch


@pytest.mark.asyncio
async def test_a_copy_over_the_limit_answers_with_the_first_writes_watch(db, precheck):
    first = svc.db.Written(TARGET, "requested", "a-0")
    with (
        patch.object(svc.db, "written", AsyncMock(side_effect=[None, first])),
        patch.object(svc, "_count_pair", AsyncMock(return_value=("k", svc.PAIR_LIMIT + 1))),
    ):
        result = await _send(report_back=True)

    assert result.sent and result.report_back == "requested"
    precheck.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("ours", [True, False], ids=["this-attempt", "a-copy"])
async def test_a_lost_write_answer_keeps_the_count_only_if_this_send_wrote_it(
    db, precheck, ours
):
    """The write's answer was lost but a row is there: the row's attempt mark
    says which copy wrote it. This attempt's write keeps its count; a copy's
    counted for itself, so this attempt's goes back, or a retried call would
    spend the pair's allowance twice. The answer is the row's either way."""
    enq, uncount = db
    enq.side_effect = RuntimeError("connection reset")
    with patch.object(svc.db, "written", _written_after_write(enq, ours=ours, report_back="requested")):
        result = await _send(report_back=True)

    assert result.sent and result.report_back == "requested"
    assert uncount.await_count == (0 if ours else 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(("after", "kept"), [("nothing", False), ("ours", True), ("a-copy", False)])
async def test_a_send_cancelled_mid_write_keeps_its_count_only_if_its_write_went(
    db, precheck, after, kept
):
    enq, uncount = db
    enq.side_effect = asyncio.CancelledError()
    ours = {"nothing": None, "ours": True, "a-copy": False}[after]
    with patch.object(svc.db, "written", _written_after_write(enq, ours=ours, report_back="requested")):
        with pytest.raises(asyncio.CancelledError):
            await _send(report_back=True)

    assert uncount.await_count == (0 if kept else 1)


# The precheck against ``reserve``'s keys, on the Redis fake the hand-off
# suite runs its scripts on: it answers, and reserves nothing.


@pytest.fixture
def redis_watch():
    from tests.unit.server.handlers.chat.redis_fakes import FakeCache

    cache = FakeCache()
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        yield cache


@pytest.mark.asyncio
async def test_a_send_reserves_no_watch(db, redis_watch):
    from src.server.contracts import handoff_keys as keys

    result = await _send(report_back=True)

    assert result.report_back == "requested"
    assert keys.origin_key(TARGET) not in redis_watch.kv
    assert redis_watch.client.sets.get(keys.watch_key(SENDER), set()) == set()


@pytest.mark.asyncio
async def test_the_watch_counts_toward_the_hand_off_cap(db, redis_watch):
    from src.server.contracts import handoff_keys as keys
    from src.server.services.report_back.handoff.reserve import MAX_DISPATCH_PER_THREAD

    redis_watch.client.sets[keys.watch_key(SENDER)] = {
        f"analyst-{i}" for i in range(MAX_DISPATCH_PER_THREAD)
    }
    for i in range(MAX_DISPATCH_PER_THREAD):
        redis_watch.kv[keys.origin_key(f"analyst-{i}")] = {"home_thread_id": SENDER}
    enq, _ = db

    result = await _send(report_back=True)

    assert (result.refusal, result.limit) == ("report_back_cap_thread", MAX_DISPATCH_PER_THREAD)
    enq.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_watch_held_by_another_thread_sends_unwatched_as_elsewhere(db, redis_watch):
    """The analyst's watch is another Chief of Staff thread's: the message
    goes and its row says ``elsewhere``."""
    from src.server.contracts import handoff_keys as keys

    redis_watch.kv[keys.origin_key(TARGET)] = {"home_thread_id": "another-home", "dispatch_gen": "g"}
    enq, _ = db

    result = await _send(report_back=True)

    assert result.report_back == "elsewhere"
    assert enq.await_args.kwargs["payload"]["report_back"] == "elsewhere"
    assert redis_watch.kv[keys.origin_key(TARGET)]["home_thread_id"] == "another-home"


@pytest.mark.asyncio
async def test_a_written_row_of_another_account_answers_with_nothing_of_it(db):
    """A row under the same key sent for another account is never this
    send's retry: none of its receiver's names come back."""
    enq, _ = db
    theirs = svc.db.Written(TARGET, None, "a-0", "99999999-9999-9999-9999-999999999999")
    with patch.object(svc.db, "written", AsyncMock(return_value=theirs)):
        result = await _send()

    assert (result.thread_id, result.refusal, result.title) == (None, "failed", None)
    enq.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_call_saved_before_ids_were_scoped_answers_from_its_unscoped_write(db):
    """A call written under the id it had before message ids were scoped by
    their sender, run again now, is answered as that write went rather than
    sent a second time."""
    enq, uncount = db
    first = svc.db.Written(TARGET, None, "a-0", USER, SENDER)
    with patch.object(
        svc.db, "written", AsyncMock(side_effect=lambda m: first if m == "m-old" else None)
    ):
        result = await _send(unscoped_message_id="m-old", sender_thread_id=SENDER.upper())

    assert (result.thread_id, result.message_id, result.sent) == (TARGET, "m-old", True)
    enq.assert_not_awaited()
    uncount.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first",
    [
        svc.db.Written(TARGET, None, "a-0", "99999999-9999-9999-9999-999999999999", SENDER),
        svc.db.Written(TARGET, None, "a-0", USER, "44444444-4444-4444-4444-444444444444"),
    ],
    ids=["another-account", "another-thread"],
)
async def test_an_unscoped_write_another_sender_made_is_not_this_sends(db, first):
    """An unscoped id is not unique across accounts: a row under it that
    another account, or another of the user's threads, wrote is passed over
    and the message is sent."""
    enq, _ = db
    with patch.object(
        svc.db, "written", AsyncMock(side_effect=lambda m: first if m == "m-old" else None)
    ):
        result = await _send(unscoped_message_id="m-old")

    assert result.sent and result.message_id == "m-1"
    enq.assert_awaited_once()
