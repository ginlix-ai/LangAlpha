"""Paid relay calls against one budget: the balance read and its cache, the
rate the platform returns, a hold shrunk to what is left, the credits each
row stores, and the sweep that charges what no turn comes for.

Each test names the defect it pins: a funded user paused by the owed cap, a
cap refused though a smaller run fits, a figure re-read on every call of a
fan-out, an outage blip that refused every call, a vendor with no meter
silently dropped while marked collected, a price that is a string.
"""

from __future__ import annotations

import time
from contextlib import asynccontextmanager, contextmanager
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.services import metered_charges
from src.server.services.egress import paid_balance
from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.paid_balance import Balance

USER = "user-1"


# ---------------------------------------------------------------------------
# What the platform sends
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("quota", "owed", "rate"),
    [
        ({}, 0.0, 1.0),
        ({"paid_calls_owed_credits": 12.5, "tool_rate": 1.5}, 12.5, 1.5),
        ({"paid_calls_owed_credits": None, "tool_rate": None}, 0.0, 1.0),
        ({"paid_calls_owed_credits": -3, "tool_rate": 0}, 0.0, 1.0),
        ({"paid_calls_owed_credits": "lots", "tool_rate": float("nan")}, 0.0, 1.0),
        ({"tool_rate": -2}, 0.0, 1.0),
        ({"tool_rate": True}, 0.0, 1.0),
    ],
)
async def test_the_owed_part_and_the_rate_default_when_absent_or_invalid(quota, owed, rate):
    from src.server.dependencies import usage_limits

    with patch.object(
        usage_limits,
        "_admitted_quota",
        AsyncMock(return_value={"allowed": True, "spendable_credits": 40.0, **quota}),
    ):
        got = await usage_limits.paid_call_quota(USER)

    assert (got.spendable, got.owed, got.rate) == (40.0, owed, rate)


def test_the_balance_adds_back_what_the_platform_counted_as_owed():
    """The ledger subtracts its own live sum of owed calls, so the platform's
    count of them is added back rather than taken twice."""
    assert Balance(10.0, owed=5.0).allowed == 15.0
    assert Balance(None, owed=5.0).allowed is None


# ---------------------------------------------------------------------------
# The balance read: cached briefly, kept through an outage
# ---------------------------------------------------------------------------


class _Cache:
    """The cache calls a balance read makes, with the fence as Redis keeps
    it: a write lands only while the counter reads as expected."""

    def __init__(self):
        self.store: dict = {}
        self.ttls: dict = {}
        self.deleted: list = []
        # The raw client, for the counter's renewal.
        self.client = self

    async def expire(self, key, ttl):
        if key not in self.store:
            return False
        self.ttls[key] = ttl
        return True

    async def get(self, key):
        return self.store.get(key)

    async def mget(self, keys, *, strict=False):
        return [self.store.get(key) for key in keys]

    async def set_many_fenced(self, items, *, counter, delete=()):
        key, expected, ttl = counter
        if (self.store.get(key) or 0) != expected:
            return False
        self.ttls[key] = ttl
        for item, value, item_ttl in items:
            self.store[item] = value
            self.ttls[item] = item_ttl
        return True

    async def bump(self, key, ttl, *, also_set=None, also_delete=()):
        self.store[key] = (self.store.get(key) or 0) + 1
        self.ttls[key] = ttl
        self.deleted.extend(also_delete)
        for item in also_delete:
            self.store.pop(item, None)
        return self.store[key]


@contextmanager
def _platform(cache, quota):
    with (
        patch("src.server.services.platform_client.platform_gating_active", lambda: True),
        patch.object(paid_balance, "_cache", lambda: cache),
        patch.object(paid_balance, "paid_call_quota", quota),
    ):
        yield


def _quota(spendable=40.0, owed=5.0, rate=1.25):
    from src.server.dependencies.usage_limits import PaidCallQuota

    return AsyncMock(return_value=PaidCallQuota(spendable, owed, rate))


def _outage():
    return AsyncMock(side_effect=HTTPException(503, detail={"type": "service_unavailable"}))


@pytest.mark.asyncio
async def test_a_read_serves_every_admission_for_a_few_seconds():
    """A script fanning out paid calls read the auth service once per call."""
    cache, quota = _Cache(), _quota()
    with _platform(cache, quota):
        first = await paid_balance.read_balance(USER)
        second = await paid_balance.read_balance(USER)

    quota.assert_awaited_once()
    assert first == second
    assert (first.spendable, first.owed, first.rate) == (40.0, 5.0, 1.25)
    fresh, last, _ = paid_balance._keys(USER)
    assert (cache.ttls[fresh], cache.ttls[last]) == (paid_balance.FRESH_S, paid_balance.LAST_GOOD_S)
    # The read carries the wall-clock instant it began, so a worker that
    # finds it cached counts the charges since on its own clock.
    assert abs(first.read_at - time.time()) < 5


@pytest.mark.asyncio
async def test_a_read_cached_on_another_worker_keeps_its_own_read_time():
    cache = _Cache()
    fresh, _, _ = paid_balance._keys(USER)
    read_at = time.time() - 1
    cache.store[fresh] = {"spendable": 7.0, "owed": 1.0, "rate": 2.0, "read_at": read_at}
    quota = _quota()
    with _platform(cache, quota):
        got = await paid_balance.read_balance(USER)

    quota.assert_not_awaited()
    assert got == Balance(7.0, 1.0, 2.0, read_at)


@pytest.mark.asyncio
async def test_a_cached_read_serves_for_a_few_seconds_from_when_it_began():
    """A read that took a while to answer was kept fresh for the whole window
    from its answer, so a figure older than the window served admissions."""
    from src.server.dependencies.usage_limits import PaidCallQuota

    cache = _Cache()
    fresh, last, _ = paid_balance._keys(USER)
    clock = SimpleNamespace(now=1000.0, took=0.0)
    # Read before the window on another worker: a miss.
    cache.store[fresh] = {
        "spendable": 7.0, "owed": 1.0, "rate": 2.0,
        "read_at": clock.now - paid_balance.FRESH_S - 0.5,
    }

    async def _slow(user_id, **_):
        clock.now += clock.took
        return PaidCallQuota(40.0, 5.0, 1.25)

    with (
        _platform(cache, _slow),
        patch.object(paid_balance, "time", SimpleNamespace(time=lambda: clock.now)),
    ):
        clock.took = 1.2
        got = await paid_balance.read_balance(USER)
        assert got.read_at == 1000.0 and got.spendable == 40.0
        # 1.2 s of the window went on the read: fresh for what is left.
        assert cache.ttls[fresh] == 2

        # A read slower than the window is kept only as the last good one.
        del cache.store[fresh]
        clock.took = paid_balance.FRESH_S + 0.5
        await paid_balance.read_balance(USER)
        assert fresh not in cache.store and cache.store[last]["read_at"] == 1001.2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stored",
    [
        # Read this instant, so only the bad field makes it a miss.
        {"spendable": 7.0, "owed": 1.0, "rate": 0, "read_at": 1000.0},
        {"spendable": "7", "owed": 1.0, "rate": 1.0, "read_at": 1000.0},
        {"spendable": 7.0, "owed": -1.0, "rate": 1.0, "read_at": 1000.0},
        "junk",
    ],
)
async def test_a_stored_read_that_does_not_parse_is_a_miss(stored):
    cache = _Cache()
    cache.store[paid_balance._keys(USER)[0]] = stored
    quota = _quota()
    with (
        _platform(cache, quota),
        patch.object(paid_balance, "time", SimpleNamespace(time=lambda: 1000.0)),
    ):
        await paid_balance.read_balance(USER)

    quota.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_stored_read_with_no_read_time_is_a_miss():
    cache = _Cache()
    stored = {"spendable": 7.0, "owed": 1.0, "rate": 1.0}
    cache.store[paid_balance._keys(USER)[0]] = stored
    quota = _quota()
    with _platform(cache, quota):
        await paid_balance.read_balance(USER)

    quota.assert_awaited_once()


@pytest.mark.asyncio
async def test_an_outage_uses_a_read_from_the_last_minute_with_its_read_time():
    """A blip in the auth service refused every paid call."""
    cache = _Cache()
    read_at = time.time() - 30
    cache.store[paid_balance._keys(USER)[1]] = {
        "spendable": 9.0, "owed": 0.0, "rate": 1.0, "read_at": read_at,
    }
    with _platform(cache, _outage()):
        got = await paid_balance.read_balance(USER)

    # Its own read time, so the ledger counts every charge since.
    assert got == Balance(9.0, 0.0, 1.0, read_at)


@pytest.mark.asyncio
async def test_an_outage_with_no_recent_read_is_refused_as_before():
    cache = _Cache()
    cache.store[paid_balance._keys(USER)[1]] = {
        "spendable": 9.0, "owed": 0.0, "rate": 1.0,
        "read_at": time.time() - paid_balance.LAST_GOOD_S - 5,
    }
    with _platform(cache, _outage()):
        with pytest.raises(RelayRejection) as refused:
            await paid_balance.read_balance(USER)

    assert refused.value.code is RelayError.CREDIT_CHECK_UNAVAILABLE


@pytest.mark.asyncio
async def test_a_denial_is_never_cached_nor_overridden_and_clears_the_last_read():
    cache = _Cache()
    fresh, last, fence = paid_balance._keys(USER)
    cache.store[last] = {"spendable": 9.0, "owed": 0.0, "rate": 1.0, "read_at": time.time()}
    with _platform(cache, _denied()):
        with pytest.raises(RelayRejection) as refused:
            await paid_balance.read_balance(USER)

    assert refused.value.code is RelayError.CREDITS_EXHAUSTED
    assert cache.store == {fence: 1} and set(cache.deleted) == {fresh, last}

    # And an outage right after has no read to fall back on.
    with _platform(cache, _outage()):
        with pytest.raises(RelayRejection) as refused:
            await paid_balance.read_balance(USER)
    assert refused.value.code is RelayError.CREDIT_CHECK_UNAVAILABLE


def _denied():
    return AsyncMock(
        side_effect=HTTPException(429, detail={"type": "credit_limit", "message": "Out."})
    )


@pytest.mark.asyncio
async def test_a_read_that_answers_after_a_denial_cannot_put_its_figure_back():
    """A read that began before a denial and answered after it rewrote both
    copies, so the fallback admitted a user the service had just refused."""
    import asyncio

    from src.server.dependencies.usage_limits import PaidCallQuota

    cache = _Cache()
    fresh, last, _ = paid_balance._keys(USER)
    answer = asyncio.Event()

    async def _quota_calls(user_id, **_):
        if not answer.is_set():
            await answer.wait()
            return PaidCallQuota(40.0, 0.0, 1.0)
        raise HTTPException(429, detail={"type": "credit_limit", "message": "Out."})

    with _platform(cache, _quota_calls):
        older = asyncio.create_task(paid_balance.read_balance(USER))
        await asyncio.sleep(0)
        answer.set()
        # The denial lands while the older read is still out.
        with pytest.raises(RelayRejection):
            await paid_balance.read_balance(USER)
        got = await older

    # Its own caller still gets the answer it read; the cache keeps nothing.
    assert got.spendable == 40.0
    assert fresh not in cache.store and last not in cache.store


@pytest.mark.asyncio
async def test_a_read_that_begins_after_a_denial_is_cached():
    from src.server.dependencies.usage_limits import PaidCallQuota

    cache = _Cache()
    fresh, last, fence = paid_balance._keys(USER)
    with _platform(cache, _denied()):
        with pytest.raises(RelayRejection):
            await paid_balance.read_balance(USER)
    with _platform(cache, AsyncMock(return_value=PaidCallQuota(40.0, 0.0, 1.0))):
        await paid_balance.read_balance(USER)

    assert cache.store[fresh]["spendable"] == 40.0 and cache.store[last]["spendable"] == 40.0
    assert cache.store[fence] == 1


@pytest.mark.asyncio
async def test_a_counter_gone_mid_read_writes_nothing():
    """A counter seen at 1 that expires during the read may be recreated at 1
    by a denial; the read cannot tell, so it puts nothing back."""
    from src.server.dependencies.usage_limits import PaidCallQuota

    cache = _Cache()
    fresh, last, fence = paid_balance._keys(USER)
    cache.store[fence] = 1

    async def _gone(key, ttl):
        return False

    cache.expire = _gone
    with _platform(cache, AsyncMock(return_value=PaidCallQuota(40.0, 0.0, 1.0))):
        balance = await paid_balance.read_balance(USER)

    assert balance.spendable == 40.0
    assert fresh not in cache.store and last not in cache.store


@pytest.mark.asyncio
async def test_without_redis_every_admission_reads_the_service():
    quota = _quota()
    with _platform(None, quota):
        await paid_balance.read_balance(USER)
        await paid_balance.read_balance(USER)
        with patch.object(paid_balance, "paid_call_quota", _outage()):
            with pytest.raises(RelayRejection):
                await paid_balance.read_balance(USER)

    assert quota.await_count == 2


@pytest.mark.asyncio
async def test_with_no_platform_there_is_no_limit_and_no_redis():
    cache = MagicMock()
    with (
        patch("src.server.services.platform_client.platform_gating_active", lambda: False),
        patch.object(paid_balance, "_cache", lambda: cache),
    ):
        assert await paid_balance.read_balance(USER) == Balance(None)

    assert not cache.mock_calls


# ---------------------------------------------------------------------------
# Admission of a call whose vendor enforces the ceiling it is sent
# ---------------------------------------------------------------------------


def _monid_prepared(channel: str = "c"):
    from src.server.services.egress.jsonrpc import CanonicalRequest
    from src.server.services.egress.monid_meter import MonidMeter

    prepared = MagicMock()
    prepared.grant = {"user_id": USER, "server_name": "monid", "destination_url": "http://m"}
    prepared.canonical = CanonicalRequest(
        body=b"", method="tools/call", tool_name="run_channel", is_notification=False,
        arguments={"channel": channel, "inputs": {}},
    )
    prepared.platform.account.meter = MonidMeter()
    prepared.credential.headers = {}
    prepared.claims = MagicMock(computer_id=None, workspace_id=None)
    prepared.claims.page = None
    return prepared


def test_the_route_learns_once_whether_a_call_is_paid():
    """The shared-key limits re-ran admission's checks of the call on fields
    it read by name; the meter of a paid call is now found once."""
    from src.server.services.egress.jsonrpc import CanonicalRequest
    from src.server.services.egress.metering import paid_meter

    prepared = _monid_prepared()
    assert paid_meter(prepared) is prepared.platform.account.meter

    prepared.canonical = CanonicalRequest(
        body=b"", method="tools/list", tool_name=None, is_notification=False, arguments=None
    )
    assert paid_meter(prepared) is None

    prepared = _monid_prepared()
    prepared.canonical = CanonicalRequest(
        body=b"", method="tools/call", tool_name="other", is_notification=False, arguments={}
    )
    with pytest.raises(RelayRejection) as refused:
        paid_meter(prepared)
    assert refused.value.code is RelayError.TOOL_BLOCKED

    prepared = _monid_prepared()
    prepared.platform = None
    assert paid_meter(prepared) is None


@pytest.mark.asyncio
async def test_a_monid_call_is_shrunk_and_sends_its_hold_as_the_ceiling():
    """A run whose card cap passed the balance was refused though most runs
    cost far less; held at what is left, Monid is told that ceiling."""
    from src.server.database.metered_vendor_calls import Reservation
    from src.server.services.egress import metering

    seen = {}

    async def _reserve(**kwargs):
        seen.update(kwargs)
        return Reservation("ok", 5, 300.0)

    card = SimpleNamespace(id="reddit.search", max_cost_micro_usd=1_000_000)
    with (
        patch("src.server.services.egress.monid_meter.channel", lambda name: card),
        patch.object(metering, "read_balance", AsyncMock(return_value=Balance(0.3, rate=1.0, read_at=1.0))),
        patch.object(metering, "user_credits", lambda meter, n: 0.001 * n),
        patch.object(metering, "reserve", _reserve),
    ):
        prepared = _monid_prepared()
        call = await metering.admit(prepared, {}, metering.paid_meter(prepared))

    assert seen["shrink"] is True and seen["estimate"] == 1_000_000.0
    # The ledger names the channel, not the one tool every channel runs on.
    assert (seen["vendor"], seen["tool"]) == ("monid", "reddit.search")
    assert call.estimate == 300.0
    assert call.ceiling_headers() == {"x-relay-max-cost-micro-usd": "300"}


# ---------------------------------------------------------------------------
# Near the limit: the hold is checked again against a read begun after it
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_fresh_read_skips_the_cached_copy_and_never_falls_back():
    cache = _Cache()
    fresh, last, _ = paid_balance._keys(USER)
    now = time.time()
    cache.store[fresh] = {"spendable": 7.0, "owed": 1.0, "rate": 2.0, "read_at": now}
    cache.store[last] = {"spendable": 7.0, "owed": 1.0, "rate": 2.0, "read_at": now}
    quota = _quota(spendable=3.0)
    with _platform(cache, quota):
        got = await paid_balance.read_balance(USER, fresh=True)
    quota.assert_awaited_once()
    assert got.spendable == 3.0 and got.read_at >= now
    # Cached as any read is.
    assert cache.store[fresh]["spendable"] == 3.0

    # Asked once, not through a restart: its caller has a read to stand on.
    assert quota.await_args.kwargs == {"retry": False}

    # A minute-old figure answers nothing a fresh read is for.
    with _platform(cache, _outage()):
        with pytest.raises(RelayRejection) as refused:
            await paid_balance.read_balance(USER, fresh=True)
    assert refused.value.code is RelayError.CREDIT_CHECK_UNAVAILABLE


@contextmanager
def _near_limit(reservation, *, fresh_read, confirmed=None):
    """Admission of a Monid call whose hold is ``reservation``, the first
    balance read 0.3 credits at t=1 and the fresh one ``fresh_read`` (a
    Balance, or a rejection to raise)."""
    from src.server.services.egress import metering

    async def _read(user_id, *, fresh=False):
        if not fresh:
            return Balance(0.3, rate=1.0, read_at=1.0)
        if isinstance(fresh_read, BaseException):
            raise fresh_read
        return fresh_read

    async def _reserve(**kwargs):
        kwargs["on_hold"](reservation.hold_id)
        return reservation

    read = AsyncMock(side_effect=_read)
    confirm = AsyncMock(return_value=confirmed)
    release = AsyncMock()
    card = SimpleNamespace(id="reddit.search", max_cost_micro_usd=1_000_000)
    with (
        patch("src.server.services.egress.monid_meter.channel", lambda name: card),
        patch.object(metering, "read_balance", read),
        patch.object(metering, "user_credits", lambda meter, n: 0.001 * n),
        patch.object(metering, "reserve", _reserve),
        patch.object(metering, "confirm", confirm),
        patch.object(metering, "release", release),
    ):
        yield SimpleNamespace(read=read, confirm=confirm, release=release)


async def _admit_monid():
    from src.server.services.egress import metering

    prepared = _monid_prepared()
    return await metering.admit(prepared, {}, metering.paid_meter(prepared))


def _fresh_reads(read: AsyncMock) -> int:
    return sum(1 for c in read.await_args_list if c.kwargs.get("fresh"))


@pytest.mark.asyncio
async def test_a_hold_near_the_limit_is_held_at_what_a_read_begun_after_it_leaves():
    """A model turn that took credits between the balance read and the hold
    was invisible to both. A read begun after the hold has it, and its figure
    is checked against the ledger: an answer alone can allow a hold the auth
    service did not count."""
    from src.server.database.metered_vendor_calls import Reservation

    with _near_limit(
        Reservation("ok", 5, 300.0, left=0.0),
        fresh_read=Balance(0.1, rate=1.0, read_at=2.0),
        confirmed=Reservation("ok", 5, 100.0, left=0.0),
    ) as seen:
        call = await _admit_monid()

    (hold_id,), kwargs = seen.confirm.await_args
    assert hold_id == 5
    assert kwargs["allowed"] == 0.1 and kwargs["balance_read_at"] == 2.0
    assert kwargs["price"] == 0.001 and kwargs["shrink"] is True
    # The confirmed hold is the estimate and the ceiling Monid is sent.
    assert call.estimate == 100.0
    assert call.ceiling_headers() == {"x-relay-max-cost-micro-usd": "100"}


@pytest.mark.asyncio
async def test_a_hold_the_fresh_figure_has_no_room_for_is_refused_before_the_send():
    from src.server.database.metered_vendor_calls import Reservation

    with _near_limit(
        Reservation("ok", 5, 300.0, left=0.0),
        fresh_read=Balance(0.0, rate=1.0, read_at=2.0),
        confirmed=Reservation("exhausted"),
    ) as seen:
        with pytest.raises(RelayRejection) as refused:
            await _admit_monid()

    assert refused.value.code is RelayError.CREDITS_EXHAUSTED
    # ``confirm`` deleted the hold in its own transaction.
    seen.release.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_hold_with_room_left_is_not_read_again():
    from src.server.database.metered_vendor_calls import Reservation
    from src.server.services.egress.metering import CONFIRM_BELOW_CREDITS

    with _near_limit(
        Reservation("ok", 5, 300.0, left=CONFIRM_BELOW_CREDITS), fresh_read=None
    ) as seen:
        await _admit_monid()

    assert seen.read.await_count == 1 and _fresh_reads(seen.read) == 0
    seen.confirm.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_hold_the_fresh_read_denies_is_freed_and_the_denial_is_the_answer():
    from src.server.database.metered_vendor_calls import Reservation

    denial = RelayRejection(402, RelayError.CREDITS_EXHAUSTED, "Monthly credit limit reached")
    with _near_limit(Reservation("ok", 5, 300.0, left=0.0), fresh_read=denial) as seen:
        with pytest.raises(RelayRejection) as refused:
            await _admit_monid()

    assert refused.value is denial
    seen.confirm.assert_not_awaited()
    seen.release.assert_awaited_once_with(5)


@pytest.mark.asyncio
async def test_a_call_cancelled_during_the_fresh_read_frees_its_hold():
    import asyncio

    from src.server.database.metered_vendor_calls import Reservation

    with _near_limit(
        Reservation("ok", 5, 300.0, left=0.0), fresh_read=asyncio.CancelledError()
    ) as seen:
        with pytest.raises(asyncio.CancelledError):
            await _admit_monid()

    seen.release.assert_awaited_once_with(5)


@pytest.mark.asyncio
async def test_no_verdict_on_the_fresh_read_keeps_the_hold_on_the_first():
    from src.server.database.metered_vendor_calls import Reservation

    with _near_limit(
        Reservation("ok", 5, 300.0, left=0.0),
        fresh_read=RelayRejection(503, RelayError.CREDIT_CHECK_UNAVAILABLE, "x"),
    ) as seen:
        call = await _admit_monid()

    seen.confirm.assert_not_awaited()
    seen.release.assert_not_awaited()
    assert call.estimate == 300.0


def test_a_channel_with_no_card_sends_a_ceiling_of_one():
    from src.server.services.egress.metering import MeteredCall
    from src.server.services.egress.monid_meter import MonidMeter

    meter = MonidMeter()
    with patch("src.server.services.egress.monid_meter.channel", lambda name: None):
        estimate = meter.estimate("run_channel", {"channel": "nope"}, {})
    call = MeteredCall(
        meter=meter, prepared=_monid_prepared("nope"), hold_id=1, call_id=None,
        thread_id=None, catalog={}, estimate=estimate, price=0.001,
    )

    assert call.ceiling_headers() == {"x-relay-max-cost-micro-usd": "1"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("hold", "reported"),
    [
        # Shrunk to what the user had left.
        (300.0, 450),
        # At the card's cap, which a hold never passes: over the cap too.
        (1_000_000.0, 5_000_000),
    ],
)
async def test_a_report_over_the_hold_is_billed_at_the_hold(hold, reported):
    """The user was admitted for the hold, which Monid was told; a report
    above it is billed at it."""
    import json

    from src.server.services.egress import metering
    from src.server.services.egress.metering import MeteredCall
    from src.server.services.egress.monid_meter import MonidMeter

    card = SimpleNamespace(max_cost_micro_usd=1_000_000, id="c", summary="")
    call = MeteredCall(
        meter=MonidMeter(), prepared=_monid_prepared(), hold_id=1, call_id=None,
        thread_id=None, catalog={}, estimate=hold, price=0.001,
    )
    call.dispatch.status = 200
    text = json.dumps({"data": [], "cost_micro_usd": reported})
    call.observe(json.dumps(
        {"jsonrpc": "2.0", "id": 1, "result": {"content": [{"type": "text", "text": text}]}}
    ).encode())
    settle = AsyncMock()
    with (
        patch("src.server.services.egress.monid_meter.channel", lambda name: card),
        patch.object(metering, "settle_call", settle),
    ):
        await call.finish(200, complete=True)

    settle.assert_awaited_once_with(USER, 1, credits=hold, job_ref=None, price=0.001, page_limit=None)


# ---------------------------------------------------------------------------
# Charging: the credits each row stores
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _connection(conn):
    yield conn


def _row(id_, vendor, units, credits, thread="t", workspace="w"):
    return {"id": id_, "vendor": vendor, "tool": "x", "vendor_credits": units,
            "credits": credits, "thread_id": thread, "thread_workspace_id": workspace}


@pytest.mark.asyncio
async def test_at_rate_one_a_usage_row_carries_what_the_price_list_charged():
    """Billing from stored credits must not move a total at rate 1: the sum
    of each row's ceil(units) x price is what the price list gave."""
    from src.server.database.metered_vendor_calls import _credits
    from src.server.services.infrastructure_costs import calculate_infrastructure_credits

    prices = {"FirecrawlCredits": 4.0, "MonidCredits": 0.001}
    vendors = {"firecrawl": "FirecrawlCredits", "monid": "MonidCredits"}
    calls = [("firecrawl", 1.0), ("firecrawl", 2.4), ("monid", 330.0), ("monid", 1.0),
             ("monid", 999_999.0), ("monid", 12_345.6)]
    rows = [
        _row(i, v, u, _credits(u, prices[vendors[v]], 1.0)) for i, (v, u) in enumerate(calls)
    ]
    write = AsyncMock(return_value=True)
    meters = {
        "firecrawl": SimpleNamespace(tracking="FirecrawlCredits"),
        "monid": SimpleNamespace(tracking="MonidCredits"),
    }
    with (
        patch.object(metered_charges, "_meter", meters.get),
        patch("src.server.services.persistence.usage.persist_between_turns", new=write),
    ):
        await metered_charges._charge(object(), USER, "t", "w", rows)

    for c in write.await_args_list:
        (name, units), = c.kwargs["tool_usage"].items()
        today = calculate_infrastructure_credits({name: units}, {name: {"credits_per_use": prices[name]}})
        assert float(c.kwargs["infrastructure_credits"]) == today["total_credits"]
    assert {tuple(c.kwargs["tool_usage"].items())[0] for c in write.await_args_list} == {
        ("FirecrawlCredits", 1 + 3), ("MonidCredits", 330 + 1 + 999_999 + 12_346),
    }


@pytest.mark.asyncio
async def test_a_usage_row_carries_its_rows_credits_rate_included():
    write = AsyncMock(return_value=True)
    rows = [_row(1, "monid", 1000.0, Decimal("1.250")), _row(2, "monid", 10.0, Decimal("0.015"))]
    with (
        patch.object(metered_charges, "_meter", lambda v: SimpleNamespace(tracking="MonidCredits")),
        patch("src.server.services.persistence.usage.persist_between_turns", new=write),
    ):
        await metered_charges._charge(object(), USER, "t", "w", rows)

    (c,) = write.await_args_list
    assert c.kwargs["tool_usage"] == {"MonidCredits": 1010}
    assert c.kwargs["infrastructure_credits"] == Decimal("1.265")


class _TakeCursor:
    """The take's statements: the owed rows it locks, then the update that
    returns each row it charges, as ``charged`` holds them."""

    def __init__(self, owed: list, charged: dict):
        self.owed = owed
        self.charged = charged
        self.executed: list = []

    async def execute(self, sql, params=()):
        self.executed.append((sql, params))

    async def fetchall(self):
        sql, params = self.executed[-1]
        if "FOR UPDATE" in sql:
            return list(self.owed)
        if sql.lstrip().startswith("UPDATE"):
            _, ids = params
            return [self.charged[i] for i in ids]
        return []

    async def fetchone(self):
        return None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


def _owed(id_, vendor, *, priced=True):
    return {"id": id_, "vendor": vendor, "job_ref": None, "status": "estimated",
            "created_at": None, "vendor_credits": 1.0, "priced": priced}


async def _charge_owed_through_the_take(cursor, prices: dict):
    """``charge_owed`` with the real take on ``cursor``; ``prices`` names
    each metered vendor's price per unit. Returns what it charged, what it
    stamped, and the usage rows written."""
    from src.server.database import metered_vendor_calls

    conn = MagicMock()
    conn.transaction = lambda: _connection(None)
    conn.cursor = lambda **kwargs: cursor
    meters = [
        SimpleNamespace(vendor=vendor, tracking=f"{vendor.title()}Credits") for vendor in prices
    ]
    stamp = AsyncMock()
    write = AsyncMock(return_value=True)
    with (
        patch("src.server.database.pool.get_db_connection", new=lambda: _connection(conn)),
        patch.object(metered_vendor_calls, "has_owed", AsyncMock(return_value=True)),
        patch.object(metered_vendor_calls, "stamp_collected", stamp),
        patch("src.server.services.egress.platform_accounts.meters", lambda: meters),
        patch.object(metered_charges, "_per_unit", lambda name: prices[name[:-7].lower()]),
        patch("src.server.services.persistence.usage.persist_between_turns", new=write),
    ):
        charged = await metered_charges.charge_owed(USER, "t", "w")
    return charged, stamp, write


@pytest.mark.asyncio
async def test_a_vendor_with_no_meter_stays_owed_and_the_rest_is_charged(caplog):
    """Rows of a vendor with no meter were skipped while stamped collected,
    so their spend was lost for good; then raising on one rolled back every
    other owed row of the user, on every pass, for good."""
    cursor = _TakeCursor(
        [_owed(1, "firecrawl"), _owed(2, "gone")],
        {1: _row(1, "firecrawl", 1.0, Decimal("4.0"))},
    )
    with caplog.at_level("ERROR"):
        charged, stamp, write = await _charge_owed_through_the_take(cursor, {"firecrawl": 4.0})

    assert charged == 1
    ((_, (_, ids)),) = [e for e in cursor.executed if e[0].lstrip().startswith("UPDATE")]
    assert ids == [1]
    assert stamp.await_args.args[1] == [1]
    (c,) = write.await_args_list
    assert c.kwargs["tool_usage"] == {"FirecrawlCredits": 1}
    assert c.kwargs["infrastructure_credits"] == Decimal("4.0")
    # Said once for the pass, naming what is left owed.
    (record,) = [r for r in caplog.records if "stay owed" in r.getMessage()]
    assert "gone" in record.getMessage()

    # Should a row with no meter or price reach a charge, it rolls back.
    with pytest.raises(RuntimeError):
        metered_charges._by_service([_row(3, "firecrawl", 1.0, None)])


@pytest.mark.asyncio
async def test_a_vendor_priced_at_zero_leaves_its_unpriced_rows_owed():
    """A vendor whose price read 0 collected its rows from before rows stored
    their credits for nothing. A row that stored its credits is still
    charged at them."""
    cursor = _TakeCursor(
        [_owed(1, "firecrawl", priced=False), _owed(2, "monid", priced=False),
         _owed(3, "monid")],
        {1: _row(1, "firecrawl", 1.0, Decimal("4.0")), 3: _row(3, "monid", 1.0, Decimal("0.5"))},
    )
    charged, stamp, write = await _charge_owed_through_the_take(
        cursor, {"firecrawl": 4.0, "monid": 0.0}
    )

    assert charged == 2
    ((_, (prices, ids)),) = [e for e in cursor.executed if e[0].lstrip().startswith("UPDATE")]
    assert ids == [1, 3]
    # The price list for rows from before credits were stored has no zero,
    # so such a row prices as NULL rather than 0.
    assert prices.obj == {"firecrawl": 4.0}
    assert stamp.await_args.args[1] == [1, 3]


@pytest.mark.asyncio
async def test_a_commands_line_reports_the_credits_its_rows_store():
    """Each vendor's units under their own name: a Monid run's cost is in
    micro-dollars, which the line called "Monid credits" beside the credits
    actually charged."""
    from src.server.database import metered_vendor_calls
    from src.server.services.egress.firecrawl_meter import FirecrawlMeter
    from src.server.services.egress.monid_meter import MonidMeter

    rows = [
        {"vendor": "monid", "tool": "run_channel", "vendor_credits": 1000.0,
         "credits": Decimal("1.5"), "status": "settled"},
        {"vendor": "monid", "tool": "run_channel", "vendor_credits": 1.0,
         "credits": Decimal("0.00125"), "status": "settled"},
        {"vendor": "firecrawl", "tool": "firecrawl_scrape", "vendor_credits": 1.0,
         "credits": Decimal("4"), "status": "settled"},
    ]
    meters = {"monid": MonidMeter(), "firecrawl": FirecrawlMeter()}
    with (
        patch.object(metered_vendor_calls, "calls_of", AsyncMock(return_value=rows)),
        patch.object(metered_charges, "_meter", meters.get),
    ):
        line = await metered_charges.command_charges(USER, "abcdef0123456789")

    assert line == (
        "Paid data calls in this run: firecrawl_scrape x1 = 1 Firecrawl credits; "
        "run_channel x2 = 1001 Monid micro-dollars (5.50125 credits charged)."
    )


@pytest.mark.asyncio
async def test_a_between_turns_row_takes_the_callers_credits_over_the_price_list():
    from src.server.services.persistence import usage

    written = {}

    async def _create(data, conn=None):
        written.update(data)

    with patch("src.server.database.conversation.create_usage_record", _create):
        await usage.persist_between_turns(
            thread_id="t", workspace_id="w", user_id=USER, verb="paid_data_calls",
            tool_usage={"MonidCredits": 1000}, infrastructure_credits=Decimal("1.25"),
            conn=object(),
        )

    assert written["infrastructure_credits"] == 1.25 and written["total_credits"] == 1.25
    assert written["infrastructure_usage"]["services"]["monid_credits"]["count"] == 1000


# ---------------------------------------------------------------------------
# Prices checked at load
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "price"),
    [(0.001, 0.001), ("4", 4.0), (2, 2.0), ("four", 0.0), (-1, 0.0), (float("nan"), 0.0),
     (float("inf"), 0.0), (None, 0.0), (True, 0.0), ([1], 0.0)],
)
def test_a_price_that_is_not_a_finite_number_of_at_least_zero_reads_as_unpriced(
    value, price, caplog
):
    """A string price raised inside every charge that multiplied it; a
    negative one would credit the user."""
    from src.server.services.infrastructure_costs import _valid_price

    with caplog.at_level("ERROR"):
        assert _valid_price("X", value) == price
    assert bool(caplog.records) == (price == 0.0)


def test_the_pricing_table_holds_only_float_prices():
    from src.server.services.infrastructure_costs import INFRASTRUCTURE_PRICING

    prices = [e["credits_per_use"] for e in INFRASTRUCTURE_PRICING.values() if "credits_per_use" in e]
    assert prices and all(type(p) is float for p in prices)


# ---------------------------------------------------------------------------
# The sweep outside turns
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_sweep_charges_each_owing_user_on_their_latest_thread_page_by_page(
    monkeypatch,
):
    from src.server.database import metered_vendor_calls
    from src.server.services import paid_call_sweep
    from src.server.services.egress.metering import STALE_HOLD_S

    monkeypatch.setattr(paid_call_sweep, "SWEEP_BATCH_LIMIT", 2)
    pages = [
        [{"user_id": "a", "thread_id": "ta", "workspace_id": "wa"},
         {"user_id": "b", "thread_id": "tb", "workspace_id": "wb"}],
        [{"user_id": "c", "thread_id": "tc", "workspace_id": "wc"}],
    ]
    asked = []

    async def _owed_users(*, older_than_s, limit, after=None):
        asked.append((older_than_s, limit, after))
        return pages[len(asked) - 1]

    charge = AsyncMock(return_value=2)
    with (
        patch.object(metered_vendor_calls, "owed_users", _owed_users),
        patch.object(metered_charges, "charge_owed", charge),
    ):
        assert await paid_call_sweep.PaidCallSweeper().sweep_once() == 6

    assert asked == [(STALE_HOLD_S, 2, None), (STALE_HOLD_S, 2, "b")]
    assert [c.args for c in charge.await_args_list] == [
        ("a", "ta", "wa"), ("b", "tb", "wb"), ("c", "tc", "wc"),
    ]
    # Never queued behind a settle or a turn's own take.
    assert all(c.kwargs == {"skip_locked": True} for c in charge.await_args_list)


@pytest.mark.asyncio
async def test_the_sweeps_probe_reads_only_uncharged_rows_and_skips_threadless_users():
    from src.server.database import metered_vendor_calls

    executed = []

    class _Cur:
        async def execute(self, sql, params):
            executed.append((sql, params))

        async def fetchall(self):
            return []

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    conn = MagicMock()
    conn.cursor = lambda **kwargs: _Cur()
    with patch.object(metered_vendor_calls, "get_db_connection", lambda: _connection(conn)):
        assert await metered_vendor_calls.owed_users(older_than_s=420.0, limit=50) == []

    (sql, params), = executed
    # The partial index's predicate and range, so a pass with nothing owed
    # is one short scan.
    assert "collected_at IS NULL" in sql and "created_at < NOW()" in sql
    # A user with no thread drops out of the join and waits for a turn.
    assert "CROSS JOIN LATERAL" in sql
    assert params == {"age": 420.0, "after": None, "limit": 50}


@pytest.mark.asyncio
async def test_the_sweeps_take_skips_rows_another_transaction_holds():
    from src.server.database import metered_vendor_calls

    executed = []

    class _Cur:
        async def execute(self, sql, params=()):
            executed.append(sql)

        async def fetchall(self):
            return []

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    conn = MagicMock()
    conn.cursor = lambda **kwargs: _Cur()
    await metered_vendor_calls.take_owed(
        conn, USER, stale_after_s=420.0, vendors=(), legacy_prices={}, skip_locked=True
    )
    await metered_vendor_calls.take_owed(
        conn, USER, stale_after_s=420.0, vendors=(), legacy_prices={}
    )

    assert "FOR UPDATE SKIP LOCKED" in executed[0]
    assert "SKIP LOCKED" not in executed[1]


def test_the_sweep_runs_on_every_worker_with_the_relays_part():
    from src.server.builtin.mcp import PACK
    from src.server.services.paid_call_sweep import PaidCallSweeper

    def strings(fn, visited=None) -> set[str]:
        # The names ``singleton`` closes over: the class and its module.
        visited = visited if visited is not None else set()
        fn = getattr(fn, "__wrapped__", fn)
        if id(fn) in visited:
            return set()
        visited.add(id(fn))
        found: set[str] = set()
        for cell in getattr(fn, "__closure__", None) or ():
            value = cell.cell_contents
            if isinstance(value, str):
                found.add(value)
            elif callable(value):
                found |= strings(value, visited)
        return found

    named = set().union(*(strings(service) for service in PACK.server.services))
    assert {"PaidCallSweeper", "src.server.services.paid_call_sweep"} <= named
    assert PaidCallSweeper.interval <= 300
