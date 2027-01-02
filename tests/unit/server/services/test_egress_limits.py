"""Per-grant rate + concurrency limits for the egress relay.

Limits are protective plumbing rather than the security boundary, so the two
contracts worth pinning are: they bind per grant (one saturated connector never
starves another), and every Redis failure path yields instead of taking the
relay down. The concurrency half holds a member in the shared ZSET slot guard,
so a request that dies without releasing is reaped by score rather than leaking
a slot forever.
"""

from __future__ import annotations

import time as _time
from contextlib import AsyncExitStack
from types import SimpleNamespace

import pytest

from harness.config.core import MAX_RELAY_TIMEOUT_S
from src.server.services.egress import limits as limits_mod
from src.server.services.egress.relay_jwt import LANE_PAGE
from src.server.services.egress.limits import (
    CONCURRENCY_LIMIT,
    RATE_LIMIT_RPM,
    RelayLimited,
    acquire_slot,
)
from src.server.services.egress.relay import WALL_CLOCK_S
from src.utils.cache import slot_guard

GRANT_A = "grant-egress-a"
GRANT_B = "grant-egress-b"

# Two deliberately tiny budgets so boundary arms stay cheap, each applied by a
# fixture that isolates a single dimension (a low rpm would otherwise trip
# first in the concurrency arms). The shipped budgets get their own test.
TIGHT_RPM = 2
NARROW_CONCURRENCY = 2


class _FakeRedis:
    """Only the commands acquire_slot issues: the rate counter's incr/expire
    and the concurrency ZSET's zremrangebyscore/zadd/zcard/expire/zrem."""

    def __init__(self) -> None:
        self.values: dict[str, int] = {}
        self.zsets: dict[str, dict[str, float]] = {}
        self.ttls: dict[str, int] = {}
        self.fail: set[str] = set()
        self.calls: list[tuple[str, str]] = []

    def _guard(self, command: str, key: str) -> None:
        self.calls.append((command, key))
        if command in self.fail:
            raise ConnectionError(f"redis {command} unavailable")

    async def incr(self, key: str) -> int:
        self._guard("incr", key)
        self.values[key] = self.values.get(key, 0) + 1
        return self.values[key]

    async def expire(self, key: str, ttl: int, nx: bool = False, gt: bool = False) -> bool:
        self._guard("expire", key)
        held = self.ttls.get(key)
        if (nx and held is not None) or (gt and (held is None or ttl <= held)):
            return False
        self.ttls[key] = ttl
        return True

    async def zremrangebyscore(self, key: str, low: str, high: float) -> int:
        self._guard("zremrangebyscore", key)
        members = self.zsets.setdefault(key, {})
        stale = [m for m, score in members.items() if score <= float(high)]
        for member in stale:
            del members[member]
        return len(stale)

    async def zadd(self, key: str, mapping: dict[str, float], xx: bool = False) -> int:
        self._guard("zadd", key)
        members = self.zsets.setdefault(key, {})
        if xx:
            mapping = {m: score for m, score in mapping.items() if m in members}
        members.update(mapping)
        return 0 if xx else len(mapping)

    async def zcard(self, key: str) -> int:
        self._guard("zcard", key)
        return len(self.zsets.get(key, {}))

    async def zrem(self, key: str, member: str) -> int:
        self._guard("zrem", key)
        return 1 if self.zsets.get(key, {}).pop(member, None) is not None else 0

    def pipeline(self, *_args, **_kwargs):
        """Both pipeline shapes the callers use: an async context manager and a
        bare queue. Batching does not change WHICH commands are sent, and that
        is what these tests assert, so the queue replays onto this client."""
        client = self

        class _Pipe:
            def __init__(self) -> None:
                self._ops: list = []

            def __getattr__(self, name):
                def _queue(*args, **kwargs):
                    self._ops.append((name, args, kwargs))
                    return self

                return _queue

            async def execute(self) -> list:
                out = []
                for name, args, kwargs in self._ops:
                    out.append(await getattr(client, name)(*args, **kwargs))
                self._ops.clear()
                return out

            async def __aenter__(self):
                return self

            async def __aexit__(self, *_exc):
                return False

        return _Pipe()


@pytest.fixture
def redis(monkeypatch):
    client = _FakeRedis()
    cache = SimpleNamespace(enabled=True, client=client)
    monkeypatch.setattr(
        "src.utils.cache.redis_cache.get_cache_client", lambda: cache
    )
    return client


@pytest.fixture
def tight_rate(monkeypatch):
    """A 2/minute budget, with concurrency left generous so rate trips first."""
    monkeypatch.setattr(limits_mod, "RATE_LIMIT_RPM", TIGHT_RPM)
    monkeypatch.setattr(limits_mod, "CONCURRENCY_LIMIT", 8)


@pytest.fixture
def narrow_concurrency(monkeypatch):
    """A 2-slot cap, with rpm left high so concurrency trips first."""
    monkeypatch.setattr(limits_mod, "RATE_LIMIT_RPM", 1000)
    monkeypatch.setattr(limits_mod, "CONCURRENCY_LIMIT", NARROW_CONCURRENCY)


@pytest.fixture
def frozen_clock(monkeypatch):
    """Pin the minute bucket and the slot scores so a test controls both."""
    clock = SimpleNamespace(now=1_700_000_000.0)
    stub = SimpleNamespace(time=lambda: clock.now, monotonic=_time.monotonic)
    monkeypatch.setattr(limits_mod, "time", stub)
    monkeypatch.setattr(slot_guard, "time", stub)
    return clock


def _conc_key(grant_id: str) -> str:
    return f"egress:conc:{grant_id}"


def _held(redis: _FakeRedis, grant_id: str) -> int:
    return len(redis.zsets.get(_conc_key(grant_id), {}))


# ---------------------------------------------------------------------------
# Rate
# ---------------------------------------------------------------------------


class TestPageLane:
    """A dashboard left open spends a budget of its own on the same grant."""

    @pytest.mark.asyncio
    async def test_a_page_out_of_budget_leaves_the_agent_its_whole_one(self, redis, frozen_clock):
        per_minute, _ = limits_mod.LANE_BUDGETS[LANE_PAGE]
        for _ in range(per_minute):
            async with acquire_slot(GRANT_A, lane=LANE_PAGE):
                pass
        with pytest.raises(RelayLimited):
            async with acquire_slot(GRANT_A, lane=LANE_PAGE):
                pass
        for _ in range(RATE_LIMIT_RPM):
            async with acquire_slot(GRANT_A):
                pass


class TestRateLimit:
    @pytest.mark.asyncio
    async def test_allows_up_to_the_budget_then_denies(self, redis, frozen_clock, tight_rate):
        for _ in range(TIGHT_RPM):
            async with acquire_slot(GRANT_A):
                pass

        with pytest.raises(RelayLimited) as excinfo:
            async with acquire_slot(GRANT_A):
                pass
        assert excinfo.value.kind == "rate"

    @pytest.mark.asyncio
    async def test_the_shipped_budget_is_the_one_enforced(self, redis, frozen_clock):
        """No fixture override: the constants the relay actually runs with."""
        for _ in range(RATE_LIMIT_RPM):
            async with acquire_slot(GRANT_A):
                pass

        with pytest.raises(RelayLimited) as excinfo:
            async with acquire_slot(GRANT_A):
                pass
        assert excinfo.value.kind == "rate"

    @pytest.mark.asyncio
    async def test_a_denied_request_takes_no_concurrency_slot(
        self, redis, frozen_clock, tight_rate
    ):
        for _ in range(TIGHT_RPM):
            async with acquire_slot(GRANT_A):
                pass
        assert _held(redis, GRANT_A) == 0

        with pytest.raises(RelayLimited):
            async with acquire_slot(GRANT_A):
                pass
        assert _held(redis, GRANT_A) == 0

    @pytest.mark.asyncio
    async def test_budget_resets_on_the_next_minute_bucket(self, redis, frozen_clock, tight_rate):
        for _ in range(TIGHT_RPM):
            async with acquire_slot(GRANT_A):
                pass
        with pytest.raises(RelayLimited):
            async with acquire_slot(GRANT_A):
                pass

        frozen_clock.now += 60
        async with acquire_slot(GRANT_A):
            pass

        rate_keys = {k for k in redis.values if k.startswith("egress:rate:")}
        assert len(rate_keys) == 2

    @pytest.mark.asyncio
    async def test_counters_carry_a_ttl(self, redis, frozen_clock):
        async with acquire_slot(GRANT_A):
            pass

        assert set(redis.ttls) == {
            f"egress:rate:{GRANT_A}:{int(frozen_clock.now // 60)}",
            _conc_key(GRANT_A),
        }
        assert all(ttl > 0 for ttl in redis.ttls.values())


# ---------------------------------------------------------------------------
# Concurrency
# ---------------------------------------------------------------------------


class TestConcurrencyLimit:
    @pytest.mark.asyncio
    async def test_holds_a_slot_for_the_body_and_releases_on_exit(
        self, redis, frozen_clock, narrow_concurrency
    ):
        async with acquire_slot(GRANT_A):
            assert _held(redis, GRANT_A) == 1
        assert _held(redis, GRANT_A) == 0

    @pytest.mark.asyncio
    async def test_given_a_budget_a_full_grant_waits_for_a_slot(self, redis, quick_poll):
        """A thread pool of tool calls slows down rather than failing: the
        call past the cap gets the first slot freed, and one whose budget
        runs out first is refused as limited."""
        import asyncio

        async with AsyncExitStack() as held:
            for _ in range(CONCURRENCY_LIMIT):
                await held.enter_async_context(acquire_slot(GRANT_A))
            waiting = asyncio.create_task(
                AsyncExitStack().enter_async_context(acquire_slot(GRANT_A, budget_s=5))
            )
            await asyncio.sleep(0.02)
            assert not waiting.done()
            with pytest.raises(RelayLimited):
                async with acquire_slot(GRANT_A, budget_s=0.02):
                    pass
        await asyncio.wait_for(waiting, 1)
        assert _held(redis, GRANT_A) == 1

    @pytest.mark.asyncio
    async def test_the_shipped_cap_is_the_one_enforced(self, redis, frozen_clock):
        """No fixture override: the constants the relay actually runs with."""
        async with AsyncExitStack() as held:
            for _ in range(CONCURRENCY_LIMIT):
                await held.enter_async_context(acquire_slot(GRANT_A))

            with pytest.raises(RelayLimited) as excinfo:
                async with acquire_slot(GRANT_A):
                    pass
            assert excinfo.value.kind == "concurrency"

    @pytest.mark.asyncio
    async def test_over_limit_acquisition_is_denied(self, redis, frozen_clock, narrow_concurrency):
        cap = NARROW_CONCURRENCY
        async with AsyncExitStack() as held:
            for _ in range(cap):
                await held.enter_async_context(acquire_slot(GRANT_A))
            assert _held(redis, GRANT_A) == cap

            with pytest.raises(RelayLimited) as excinfo:
                async with acquire_slot(GRANT_A):
                    pass
            assert excinfo.value.kind == "concurrency"
            # The refused attempt takes its own member back out, so a burst of
            # denials cannot wedge the set above the cap forever.
            assert _held(redis, GRANT_A) == cap

    @pytest.mark.asyncio
    async def test_a_released_slot_frees_capacity(self, redis, frozen_clock, narrow_concurrency):
        cap = NARROW_CONCURRENCY
        async with AsyncExitStack() as held:
            for _ in range(cap - 1):
                await held.enter_async_context(acquire_slot(GRANT_A))

            async with acquire_slot(GRANT_A):
                with pytest.raises(RelayLimited):
                    async with acquire_slot(GRANT_A):
                        pass

            # The cap-th holder exited; the next caller fits again.
            async with acquire_slot(GRANT_A):
                assert _held(redis, GRANT_A) == cap

    @pytest.mark.asyncio
    async def test_slot_is_released_when_the_body_raises(self, redis, frozen_clock, narrow_concurrency):
        with pytest.raises(RuntimeError):
            async with acquire_slot(GRANT_A):
                raise RuntimeError("relayed request blew up")

        assert _held(redis, GRANT_A) == 0

    @pytest.mark.asyncio
    async def test_a_slot_whose_holder_died_is_reaped_by_age(
        self, redis, frozen_clock, narrow_concurrency
    ):
        # The pathology the ZSET exists for: a worker that dies mid-request
        # releases nothing, and the key stays alive because traffic keeps
        # touching it. Members past the stale window are dropped on the next
        # admission, so capacity comes back without operator intervention.
        redis.zsets[_conc_key(GRANT_A)] = {
            "dead-holder-1": frozen_clock.now,
            "dead-holder-2": frozen_clock.now,
        }
        with pytest.raises(RelayLimited):
            async with acquire_slot(GRANT_A):
                pass

        frozen_clock.now += limits_mod._CONC_STALE_AFTER + 1
        async with acquire_slot(GRANT_A):
            assert _held(redis, GRANT_A) == 1

    @pytest.mark.asyncio
    async def test_a_long_calls_slot_outlives_the_base_horizon(
        self, redis, frozen_clock, narrow_concurrency
    ):
        # A call under a built-in's 300 s limit moves its own slot on by what
        # the limit adds to the fixed clock, so it is still counted past the
        # horizon a call on the fixed clock is reaped at, and reaped as late.
        started = frozen_clock.now
        extra = MAX_RELAY_TIMEOUT_S - WALL_CLOCK_S
        async with acquire_slot(GRANT_A) as slot:
            await slot.outlast(extra)

            frozen_clock.now = started + limits_mod._CONC_STALE_AFTER + 1
            async with acquire_slot(GRANT_A):
                assert _held(redis, GRANT_A) == 2

            frozen_clock.now = started + extra + limits_mod._CONC_STALE_AFTER + 1
            async with acquire_slot(GRANT_A):
                assert _held(redis, GRANT_A) == 1

    @pytest.mark.asyncio
    async def test_a_dead_short_calls_slot_is_reaped_at_the_base_horizon(
        self, redis, frozen_clock, narrow_concurrency
    ):
        assert limits_mod._CONC_STALE_AFTER == 120
        started = frozen_clock.now
        redis.zsets[_conc_key(GRANT_A)] = {"dead-holder": started}

        frozen_clock.now = started + limits_mod._CONC_STALE_AFTER + 1
        async with acquire_slot(GRANT_A):
            assert _held(redis, GRANT_A) == 1

    @pytest.mark.asyncio
    async def test_the_key_lives_as_long_as_the_longest_call(self, redis, frozen_clock):
        async with acquire_slot(GRANT_A):
            pass
        assert redis.ttls[_conc_key(GRANT_A)] >= (
            limits_mod._CONC_STALE_AFTER + MAX_RELAY_TIMEOUT_S - WALL_CLOCK_S
        )

    @pytest.mark.asyncio
    async def test_a_released_slot_is_not_moved_back_in(self, redis, frozen_clock):
        async with acquire_slot(GRANT_A) as slot:
            pass
        await slot.outlast(100)
        assert _held(redis, GRANT_A) == 0


# ---------------------------------------------------------------------------
# Per-grant keying
# ---------------------------------------------------------------------------


class TestPerGrantIsolation:
    @pytest.mark.asyncio
    async def test_a_saturated_grant_does_not_block_another(self, redis, frozen_clock, narrow_concurrency):
        cap = NARROW_CONCURRENCY
        async with AsyncExitStack() as held:
            for _ in range(cap):
                await held.enter_async_context(acquire_slot(GRANT_A))
            with pytest.raises(RelayLimited):
                async with acquire_slot(GRANT_A):
                    pass

            async with acquire_slot(GRANT_B):
                assert _held(redis, GRANT_B) == 1

    @pytest.mark.asyncio
    async def test_rate_budgets_are_counted_per_grant(self, redis, frozen_clock, tight_rate):
        for _ in range(TIGHT_RPM):
            async with acquire_slot(GRANT_A):
                pass
        with pytest.raises(RelayLimited):
            async with acquire_slot(GRANT_A):
                pass

        async with acquire_slot(GRANT_B):
            pass

        minute = int(frozen_clock.now // 60)
        assert redis.values[f"egress:rate:{GRANT_B}:{minute}"] == 1


# ---------------------------------------------------------------------------
# Fail-open
# ---------------------------------------------------------------------------


class TestFailsOpen:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "cache",
        [
            SimpleNamespace(enabled=False, client=object()),
            SimpleNamespace(enabled=True, client=None),
        ],
        ids=["cache-disabled", "no-client"],
    )
    async def test_unavailable_redis_yields(self, monkeypatch, cache):
        monkeypatch.setattr(
            "src.utils.cache.redis_cache.get_cache_client", lambda: cache
        )
        entered = False
        async with acquire_slot(GRANT_A):
            entered = True
        assert entered is True

    @pytest.mark.asyncio
    async def test_failed_rate_check_yields(self, redis, frozen_clock):
        redis.fail.add("incr")

        entered = False
        async with acquire_slot(GRANT_A):
            entered = True

        assert entered is True
        assert ("zrem", _conc_key(GRANT_A)) not in redis.calls

    @pytest.mark.asyncio
    async def test_failed_concurrency_check_yields(self, redis, frozen_clock):
        # Regression: Redis dying BETWEEN the rate round trip and the
        # concurrency one used to escape acquire_slot as a raw exception
        # (a relay 500), while the docstring promises fail-open for both.
        redis.fail.add("zadd")

        entered = False
        async with acquire_slot(GRANT_A):
            entered = True

        assert entered is True
        # Nothing was acquired, so nothing must be released.
        assert ("zrem", _conc_key(GRANT_A)) not in redis.calls

    @pytest.mark.asyncio
    async def test_failed_release_does_not_surface_to_the_caller(
        self, redis, frozen_clock
    ):
        async with acquire_slot(GRANT_A):
            redis.fail.add("zrem")

        assert ("zrem", _conc_key(GRANT_A)) in redis.calls


# ---------------------------------------------------------------------------
# Rejection shape
# ---------------------------------------------------------------------------


class TestRejectionShape:
    @pytest.mark.parametrize(
        "kind,code", [("rate", "limited_rate"), ("concurrency", "limited_concurrency")]
    )
    def test_a_budget_rejection_is_a_relay_rejection(self, kind, code):
        """The route maps every refusal through one arm, so a limit must carry
        its own status, code and backoff hint rather than a bespoke branch."""
        from src.server.services.egress.errors import RelayRejection

        limited = RelayLimited(kind)
        assert isinstance(limited, RelayRejection)
        assert (limited.status, limited.code, limited.retry_after) == (429, code, 5)
        assert kind in limited.detail


# ---------------------------------------------------------------------------
# A key every user shares: each user's calls in flight, the deployment's minute
# ---------------------------------------------------------------------------


def _limits():
    from src.server.services.egress.limits import SharedKeyLimits

    return SharedKeyLimits(vendor="monid", per_user_in_flight=2, per_minute=3)


def _shared(user_id: str = "u-1", **kwargs):
    from src.server.services.egress.limits import shared_key_slot

    return shared_key_slot(_limits(), user_id, **kwargs)


def _user_slots(redis: _FakeRedis, user_id: str = "u-1") -> int:
    return len(redis.zsets.get(f"egress:shared:conc:monid:{user_id}", {}))


def _minute(redis: _FakeRedis) -> int:
    return len(redis.zsets.get("egress:shared:rate:monid", {}))


@pytest.fixture
def quick_poll(monkeypatch):
    monkeypatch.setattr(limits_mod, "_SLOT_POLL_S", (0.001, 0.002))


class TestSharedKeyLimits:
    @pytest.mark.asyncio
    async def test_a_user_over_their_calls_in_flight_waits_for_one_to_end(self, redis, quick_poll):
        """A call over the user's limit waits for a slot rather than failing,
        and gets the first one freed."""
        import asyncio

        async with AsyncExitStack() as held:
            for _ in range(2):
                await held.enter_async_context(_shared())
            waiting = asyncio.create_task(
                AsyncExitStack().enter_async_context(_shared(budget_s=5))
            )
            await asyncio.sleep(0.02)
            assert not waiting.done()
        # The two ended: the waiting call is admitted on the next try.
        await asyncio.wait_for(waiting, 1)
        assert _user_slots(redis) == 1

    @pytest.mark.asyncio
    async def test_past_the_wait_a_call_is_refused_as_limited_with_a_retry_after(
        self, redis, quick_poll
    ):
        async with AsyncExitStack() as held:
            for _ in range(2):
                await held.enter_async_context(_shared())
            with pytest.raises(RelayLimited) as refused:
                async with _shared(budget_s=0.02):
                    pass
            # Another user is not held up by this one's calls.
            async with _shared("u-2"):
                pass

        assert refused.value.kind == "concurrency"
        assert refused.value.status == 429 and refused.value.retry_after == 5
        assert _user_slots(redis) == 0

    @pytest.mark.asyncio
    async def test_the_deployments_minute_counts_every_user_and_slides(
        self, redis, frozen_clock, quick_poll
    ):
        for user in ("u-1", "u-2", "u-3"):
            async with _shared(user):
                pass
        with pytest.raises(RelayLimited) as refused:
            async with _shared("u-4", budget_s=0.01):
                pass
        assert refused.value.kind == "rate"
        # A call refused by the minute gave its user's slot back.
        assert _user_slots(redis, "u-4") == 0

        frozen_clock.now += limits_mod._SHARED_RATE_WINDOW_S + 1
        async with _shared("u-4"):
            pass

    @pytest.mark.asyncio
    async def test_a_call_refused_before_it_is_sent_gives_back_its_minute(
        self, redis, frozen_clock, quick_poll
    ):
        """Every call refused at admission (no credits) kept its place in the
        deployment's minute, so a minute of refusals rate-limited the calls
        that could pay."""
        for _ in range(10):
            async with _shared() as slot:
                await slot.unspend()
        assert _minute(redis) == 0

        async with _shared() as slot:
            pass
        # A call that may have been sent keeps its place.
        assert _minute(redis) == 1

    @pytest.mark.asyncio
    async def test_the_slot_is_released_however_the_call_ends(self, redis):
        with pytest.raises(RuntimeError):
            async with _shared():
                assert _user_slots(redis) == 1
                raise RuntimeError("upstream gone")

        assert _user_slots(redis) == 0
        # A holder that died is reaped once it outlasts the longest call.
        assert limits_mod._SHARED_CONC_STALE_AFTER > MAX_RELAY_TIMEOUT_S

    @pytest.mark.asyncio
    async def test_redis_down_fails_open(self, redis, monkeypatch):
        redis.fail.add("zadd")
        async with _shared() as slot:
            await slot.unspend()

        monkeypatch.setattr(
            "src.utils.cache.redis_cache.get_cache_client",
            lambda: SimpleNamespace(enabled=False, client=None),
        )
        async with _shared() as slot:
            await slot.unspend()

    def test_a_shared_key_account_carries_its_limits_and_takes_others(self):
        from src.server.services.egress.monid_meter import MonidMeter
        from src.server.services.egress.platform_accounts import shared_key_account

        default = shared_key_account(
            env_key="K", configured=lambda: True, meter=MonidMeter(), vendor="monid", name="M"
        )
        tuned = shared_key_account(
            env_key="K", configured=lambda: True, meter=MonidMeter(), vendor="monid", name="M",
            max_in_flight_per_user=3, calls_per_minute=60,
        )

        assert (default.shared_limits.per_user_in_flight, default.shared_limits.per_minute) == (8, 300)
        assert (tuned.shared_limits.per_user_in_flight, tuned.shared_limits.per_minute) == (3, 60)
        assert default.shared_limits.vendor == "monid"


# ---------------------------------------------------------------------------
# Cancelled while Redis answers
# ---------------------------------------------------------------------------


def _stall(redis: _FakeRedis, command: str, key: str):
    """Hold ``command`` on ``key`` until the returned event is set; the
    other event says it was reached. A pipeline before it has run."""
    import asyncio

    reached, go = asyncio.Event(), asyncio.Event()
    real = getattr(redis, command)

    async def _held(k, *args, **kwargs):
        if k == key and not go.is_set():
            reached.set()
            await go.wait()
        return await real(k, *args, **kwargs)

    setattr(redis, command, _held)
    return reached, go


async def _cancel_once_reached(enter, reached, go) -> None:
    import asyncio

    task = asyncio.create_task(enter())
    await asyncio.wait_for(reached.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    go.set()
    for _ in range(10):
        await asyncio.sleep(0)


class TestCancelledWhileRedisAnswers:
    """Redis may add a member whose id only its reply carries; a caller
    cancelled before that reply cannot release it, so the try does."""

    @pytest.mark.asyncio
    async def test_a_grant_slot_redis_added_is_released(self, redis):
        reached, go = _stall(redis, "zcard", _conc_key(GRANT_A))

        async def _enter():
            async with acquire_slot(GRANT_A, budget_s=0):
                pass

        await _cancel_once_reached(_enter, reached, go)

        assert _held(redis, GRANT_A) == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "key", ["egress:shared:conc:monid:u-1", "egress:shared:rate:monid"]
    )
    async def test_a_shared_slot_and_minute_redis_added_are_released(self, redis, key):
        reached, go = _stall(redis, "zcard", key)

        async def _enter():
            async with _shared():
                pass

        await _cancel_once_reached(_enter, reached, go)

        assert (_user_slots(redis), _minute(redis)) == (0, 0)

    @pytest.mark.asyncio
    async def test_a_slot_given_back_for_a_full_minute_is_released(
        self, redis, frozen_clock
    ):
        for user in ("u-2", "u-3", "u-4"):
            async with _shared(user):
                pass
        reached, go = _stall(redis, "zrem", "egress:shared:conc:monid:u-1")

        async def _enter():
            async with _shared():
                pass

        await _cancel_once_reached(_enter, reached, go)

        assert _user_slots(redis) == 0
