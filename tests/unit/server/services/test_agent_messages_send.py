"""``agent_messages.send``: reach from the turn's origin, a retried or
cancelled send counting once toward the loop limit, and the limit's keys."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from harness.agent.wire import TurnOrigin

from src.server.services import agent_messages as svc

USER = "11111111-1111-1111-1111-111111111111"
SENDER = "22222222-2222-2222-2222-222222222222"
TARGET = "33333333-3333-3333-3333-333333333333"
SAVED = "44444444-4444-4444-4444-444444444444"
WS = "55555555-5555-5555-5555-555555555555"


def _thread(thread_id, **extra):
    return {
        "thread_id": thread_id,
        "user_id": USER,
        "personal": True,
        "archived_at": None,
        "workspace_status": "active",
        "workspace_id": WS,
        "workspace_name": "Ws",
        "computer_id": None,
        "title": "t",
        **extra,
    }


@pytest.fixture
def db():
    reads = {TARGET: _thread(TARGET), SENDER: _thread(SENDER)}
    with (
        patch.object(svc.db, "read_thread", AsyncMock(side_effect=lambda t: reads.get(t))),
        patch.object(svc.db, "has_messaged", AsyncMock(return_value=False)),
        patch.object(svc.db, "message_written", AsyncMock(return_value=False)),
        patch.object(svc.db, "enqueue_agent_message", AsyncMock(return_value="written")) as enq,
        patch.object(svc, "_count_pair", AsyncMock(return_value=("k", 1))),
        patch.object(svc, "_uncount", AsyncMock()) as uncount,
        patch.object(svc, "_nudge"),
        patch.object(svc, "is_home_id", lambda user, ws: False),
    ):
        yield enq, uncount


async def _send(**kw):
    return await svc.send(
        user_id=USER,
        role="analyst",
        sender_thread_id=SENDER,
        run_id="r-1",
        target_thread_id=TARGET,
        text="hi",
        message_id="m-1",
        **kw,
    )


@pytest.mark.asyncio
async def test_a_retried_send_is_sent_and_uncounted(db):
    enq, uncount = db
    enq.return_value = "duplicate"
    # Another computer: reachable only through the origin.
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
async def test_the_turns_origin_makes_its_threads_reachable(db):
    refused = await _send(origin=None)
    assert refused.refusal == "other_computer"

    from_agent = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))
    assert from_agent.sent

    saved = TurnOrigin("automation", name="Nightly", saved_from=TARGET)
    assert (await _send(origin=saved)).sent
    assert (await _send(origin=TurnOrigin("automation", name="Nightly", saved_from=SAVED))).refusal


@pytest.mark.asyncio
async def test_an_automations_message_says_whose_run_it_is(db):
    enq, _ = db
    origin = TurnOrigin("automation", name="Nightly", saved_from=TARGET)

    await _send(origin=origin)

    payload = enq.await_args.kwargs["payload"]
    assert payload["sender_kind"] == "automation"
    assert payload["sender_name"] == "Nightly"
    assert payload["sent_by_run_id"] == "r-1"


@pytest.mark.asyncio
async def test_a_retry_of_a_written_send_at_the_limit_is_sent_not_refused(db):
    """The send at the limit went through; its retry would count past it."""
    enq, uncount = db
    with (
        patch.object(svc.db, "message_written", AsyncMock(return_value=True)),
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
        patch.object(svc.db, "message_written", AsyncMock(side_effect=[False, True])),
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
    with patch.object(svc.db, "message_written", AsyncMock(side_effect=[False, True])):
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
        role="analyst",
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
    with patch.object(svc.db, "message_written", AsyncMock(side_effect=[False, True])):
        result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.sent and result.message_id == "m-1"
    uncount.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failed_write_nothing_shows_was_made_fails_and_gives_its_slot_back(db):
    enq, uncount = db
    enq.side_effect = RuntimeError("connection reset")
    with patch.object(svc.db, "message_written", AsyncMock(side_effect=[False, False])):
        result = await _send(origin=TurnOrigin("agent", "cli", thread_id=TARGET))

    assert result.refusal == "failed"
    uncount.assert_awaited_once_with("k")


@pytest.mark.asyncio
async def test_a_failed_write_that_cannot_be_checked_keeps_its_slot(db):
    """It may have gone: keeping the slot only refuses a message sooner."""
    enq, uncount = db
    enq.side_effect = RuntimeError("connection reset")
    with patch.object(svc.db, "message_written", AsyncMock(side_effect=[False, RuntimeError("db")])):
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
