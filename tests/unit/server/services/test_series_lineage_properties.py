"""Random sequences of writes against one live bar series key, checked
against the cache's invariants after every step, on a daily and an
intraday key and an index's intraday key.

The writes are sync fills (any start, bounded or not, lagging or not), delta
refreshes, live tick flushes at either subscription tier, the WebSocket's
REST backfill, a stale writer that decided on an earlier read and lands
after another write, and a fill another worker's write races at the script
boundary. Time passes too: every key expires at the TTL it was written
with, so the data key, the generation counter, the lineage record, the pin
and the hold each lapse on their own. Answers come from two publishers,
stating any mix of treatment, tier and feed scope or nothing, with history
corrected now and then.

Every bar carries the basis and the history it was priced on, and the
invariants are:

(i) a stored series is one series: every bar is on the resolved treatment
    and feed scope its header states, and every bar but live ticks (which
    carry no final history to check) of one history;
(ii) a revision names one series for a reader that polls at least once per
    lineage margin: a reader that saw a state, stored or served, under a
    revision finds, in any later state under that revision, the same
    resolved basis, every final bar it saw that the new state spans at the
    same price, and the forming bar it saw still there, also when the new
    state is end of day and ends before it; and the revision never goes
    back. A reader silent for longer than the margin starts over;
(iii) a series that states nothing is stored as a series of its
    publisher's row always was: no ``stated`` list and revision 0, but for
    the tier once a delayed subscription's ticks reached it: those state
    delayed, and realtime ticks after them restate realtime.

Besides, while a data key lives its lineage record does, and so does its
generation counter unless the generation is 0 (an absent counter), and what
a fill serves is what the key stores when it returns.

What the model is independent of: the decision table (nothing here restates
:func:`decide`; the invariants read stored and served states and the basis
and history each bar was priced on). What it is not independent of: the
fake's fenced write (``FencedStore``), which imitates the Redis script that
``tests/integration/test_series_generation_redis.py`` runs against a real
Redis; interleavings, which are those of one event loop, other writers
landing only at the script boundary or between a stale writer's read and
write; and the series' own clock, which is the real one.
"""

# The shared fixtures are imported and named again as parameters.
# ruff: noqa: F811

import datetime as dt
import logging
import random
from zoneinfo import ZoneInfo

import pytest

from market_protocol.enums import Tier

from src.data_client.instrument_clock import clock_for
from src.data_client.normalize import SeriesBasis, ref_for_key, stated_lineage
from src.server.services.cache._ohlcv_envelope import _parse_envelope, series_identity
from src.packs.finance.series_lineage import (
    LINEAGE_MARGIN,
    WRITE_TRIES,
    Kind,
    decide,
    generation_key,
    lineage_key,
    read_lineage,
    write_series,
)
from tests.unit.server.services.test_series_cache_core import _DAYS, _FakeCache, _fetch
from tests.unit.server.services.test_series_cache_core import _daily_svc, _intraday_night  # noqa: F401

_ET = ZoneInfo("America/New_York")
# Tiers, freshest first.
_FRESHNESS = ["realtime", "delayed_15m", "eod"]
_DAY_MS = 86_400_000
# Nine older sessions (June 19 is a holiday) ahead of the shared five, so
# starts and windows vary, and REST can lag ticks by more bars than the
# anchor keeps of either kind: each bar's date is its timestamp's, as the
# cache reads it.
_ALL = [_DAYS[0] + k * _DAY_MS for k in (-14, -13, -12, -11, -10, -7, -6, -5, -4)] + _DAYS
_DATES = [dt.datetime.fromtimestamp(t / 1000, _ET).date().isoformat() for t in _ALL]
_SEQUENCES = 4000
_STEPS = 20
_TRAIL: list = []
# The series under test: (fixture, interval, symbol, is_index). An index's
# live feed is delayed by its own declaration, which no REST publisher here
# shares.
_SERIES = {
    "daily": ("_daily_svc", "1day", "AAPL", False),
    "intraday": ("_intraday_night", "1min", "AAPL", False),
    "index": ("_intraday_night", "1min", "^GSPC", True),
}
_PASSES = (300, 3600, 3 * 86_400, 8 * 86_400, 16 * 86_400)


def _price(day: int, treatment: str, scope: str, history: int) -> float:
    """A final bar's close on a basis and a history: far apart for another
    treatment, scope or history, so none of them passes for another."""
    price = 100.0 + day
    if treatment == "raw":
        price *= 2
    if scope == "venue":
        price *= 1.07
    return round(price * (1 + 0.5 * history), 6)


class _Universe:
    def __init__(self, rng: random.Random, plain: bool = False, ref=None, steady: bool = False):
        self.rng = rng
        self.ref = ref
        self.plain = plain
        # One publisher's one history, its tier stated live, end of day or
        # not at all, every answer whole: no final bar ever changes value.
        self.steady = steady
        self.history = 0
        # Bars a source revised after publishing them, alone (a late
        # official close): index -> the factor on its price.
        self.revised: dict = {}
        # yfinance declares its bars delayed, the others realtime. Whether a
        # publisher states its tier does not change from one answer to the
        # next, though the tier it states does (live, or end of day).
        self.publishers = ["acme", "fmp", "yfinance"]
        self.states_tier = {p: rng.random() < 0.5 for p in self.publishers}

    def basis(self, asked=None):
        rng = self.rng
        if self.plain:
            return "fmp", None
        if self.steady:
            return "fmp", stated_lineage({"tier": rng.choice([None, "realtime", "eod"])})
        publisher = asked or rng.choice(self.publishers)
        said = {
            "price_treatment": rng.choice([None, "split_adjusted", "raw"]),
            "tier": rng.choice(["realtime", "eod"]) if self.states_tier.get(publisher) else None,
            "feed_scope": rng.choice([None, "composite", "venue"]),
        }
        return publisher, stated_lineage(said)

    def answer(self, from_date, to_date, asked=None):
        """A source's answer for a window: its bars, publisher and statement;
        a publisher *asked* by name answers as itself."""
        rng = self.rng
        if not (self.plain or self.steady) and rng.random() < 0.1:
            self.history += 1
            self.revised = {}
        publisher, stated = self.basis(asked)
        basis = SeriesBasis.of(publisher, self.ref, stated)
        if from_date is None:
            start = rng.choice([0, 2])
        else:
            start = next((i for i, d in enumerate(_DATES) if d >= from_date[:10]), len(_ALL))
        end = len(_ALL) if to_date is None else sum(d <= to_date[:10] for d in _DATES)
        if self.steady:
            return _fetch([self.bar(i, basis, publisher=publisher) for i in range(start, end)], publisher, stated)
        if basis.tier.value == "eod" or rng.random() < 0.2:
            end = min(end, len(_ALL) - 1)  # no forming bar, or lagging
        if basis.tier.value == "eod" and not self.plain and end > start and rng.random() < 0.1:
            # The newest bar of an end-of-day answer, final, revised alone.
            # A history bump moves every bar, so the merge's seam check
            # always caught it; this correction sits on the one bar that
            # check does not read.
            self.revised[end - 1] = round(self.revised.get(end - 1, 1.0) * 1.02, 6)
        if rng.random() < 0.1:
            # Lagging the live ticks, by up to more bars than the anchor
            # keeps; a plain series lags as before, since a refill after a
            # lapse lagging past the anchor moves the revision where main
            # kept it.
            end = min(end, len(_ALL) - rng.choice([2] if self.plain else [2, 2, 2, 5, 8]))
        bars = [self.bar(i, basis, publisher=publisher) for i in range(start, end)]
        return _fetch(bars, publisher, stated)

    def bar(self, i, basis, forming_jitter=True, *, publisher, tier=None):
        t = _ALL[i]
        close = round(_price(i, basis.treatment.value, basis.feed_scope.value, self.history) * self.revised.get(i, 1.0), 6)
        if forming_jitter and not self.steady and i == len(_ALL) - 1 and basis.tier.value != "eod":
            close = round(close * (1 + self.rng.uniform(-0.001, 0.001)), 6)
        return {
            "time": t, "ts_event": t, "open": close, "high": close, "low": close, "close": close,
            "volume": 1.0, "_basis": [basis.treatment.value, basis.feed_scope.value],
            "_history": self.history, "_publisher": publisher, "_tier": (tier or basis.tier).value,
        }


class _Expiring(_FakeCache):
    """The fake cache on a clock: every key expires at the TTL it was last
    written or renewed with, the counter and the renewed keys included."""

    def __init__(self, store):
        super().__init__(store)
        self.now = 0
        self.expires: dict = {}
        # The header of every series written, in order.
        self.headers: list = []
        # Each fenced write: how many others' ``before_write`` it ran inside,
        # and whether it landed.
        self.landed: list = []
        self.depth = 0

    async def write_at_counters(self, items, **kwargs):
        depth, self.depth = self.depth, self.depth + 1
        try:
            written = await super().write_at_counters(items, **kwargs)
        finally:
            self.depth = depth
        self.landed.append((depth, written))
        return written

    async def set(self, key, value, ttl=None):
        await super().set(key, value, ttl)
        self.expires[key] = self.now + ttl if ttl else None
        if key.startswith("ohlcv:"):
            self.headers.append(value["header"])

    def _expire_in(self, key, ttl):
        if key in self.store:
            self.expires[key] = self.now + ttl

    def advance(self, seconds):
        self.now += seconds
        for key, at in list(self.expires.items()):
            if at is not None and at <= self.now:
                self.store.pop(key, None)
                del self.expires[key]


class _Reader:
    """What a client polling the key saw under each revision."""

    def __init__(self):
        self.seen: dict = {}
        self.highest = -1
        self.last_look = 0

    def look(self, envelope, now):
        if now - self.last_look > LINEAGE_MARGIN:
            self.seen, self.highest = {}, -1
        self.last_look = now
        header = envelope["header"]
        revision = header["revision"]
        assert revision >= self.highest, "the revision went back"
        self.highest = revision
        bars = envelope["records"]
        if not bars:
            return
        basis = (header["price_treatment"], header["feed_scope"])
        span = (bars[0]["time"], bars[-1]["time"])
        by_time = {b["time"]: b["close"] for b in bars}
        for state in self.seen.get(revision, []):
            assert state["basis"] == basis, f"revision {revision} names two bases"
            # A bar the new state lacks is a hole, which the reader's merge
            # keeps filled (:func:`_hole_stays_marked`); one it holds at
            # another price is another series.
            for t, close in state["final"].items():
                if span[0] <= t <= span[1] and t in by_time:
                    assert by_time[t] == close, f"revision {revision} moved a final bar"
            # An end-of-day series ending before the bar a reader holds as
            # forming leaves that bar on the reader's chart for good.
            if header["tier"] == "eod" and state["live"]:
                assert state["forming"] in by_time, f"revision {revision} turned end of day without its forming bar"
        # Every bar of an end-of-day series is final (``/bars``), its newest too.
        final_until = bars[-1]["time"] + 1 if header["tier"] == "eod" else header["watermark"]
        self.seen.setdefault(revision, []).append({
            "basis": basis,
            "final": {b["time"]: b["close"] for b in bars if b["time"] < final_until},
            "forming": bars[-1]["time"],
            "live": header["tier"] != "eod",
        })


def _one_series(envelope):
    header = envelope["header"]
    basis = [header["price_treatment"], header["feed_scope"]]
    bars = envelope["records"]
    assert all(b["_basis"] == basis for b in bars), "a stored series mixes bases"
    # Ticks carry no final history to check, so a correction reaches the
    # series at its next REST refresh, which finds the history moved.
    assert len({b["_history"] for b in bars if not b.get("_tick")}) <= 1, (
        "a stored series mixes histories"
    )
    # Its newest bars speak for it: it reads no fresher than they are.
    newest = bars[-1] if bars else None
    if newest is not None:
        assert _FRESHNESS.index(header["tier"]) >= _FRESHNESS.index(newest["_tier"]), (
            "a series reads fresher than its newest bars"
        )


def _hole_stays_marked(before, after):
    """A hole a backfill left stays marked until REST bars span it: a later
    series that still spans a bar of it, missing, says so. Its other two
    ends never come here: every bar of this universe is inside the regular
    session, and a sequence runs in far less than ``HOLE_MAX_AGE_S``."""
    hole = before and before.get("refetch")
    if not hole or after is None or not after["records"]:
        return
    times = {b["time"] for b in after["records"]}
    first, last = after["records"][0]["time"], after["records"][-1]["time"]
    missing = [t for t in _ALL if hole[0] < t <= hole[1] and first < t < last and t not in times]
    marked = after.get("refetch")
    assert not missing or (marked and all(marked[0] < t <= marked[1] for t in missing)), (
        "a hole the series still has is no longer marked"
    )


def _lineage_outlives_the_data(cache, key):
    envelope = cache.store.get(key)
    if envelope is None:
        return
    assert lineage_key(key) in cache.store, "the lineage record lapsed before the data key"
    assert envelope["header"]["revision"] == 0 or generation_key(key) in cache.store, (
        "the generation lapsed before the data key"
    )


async def _run(svc, cache, monkeypatch, rng: random.Random, series, *, only_plain: bool = False, steady: bool = False):
    import src.data_client as data_client
    from src.server.app import market_data_ws as ws

    _, interval, symbol, is_index = series
    instrument_key, schema = series_identity(symbol, interval, is_index)
    key = f"ohlcv:{instrument_key}:{schema}"
    ref = ref_for_key(instrument_key)
    universe = _Universe(rng, plain=only_plain, ref=ref, steady=steady)

    async def _answer(provider, *args, **kwargs):
        # ([publisher,] symbol, interval, from_date, to_date, is_index, user_id)
        from_date, to_date = args[-4], args[-3]
        return universe.answer(from_date, to_date, args[0] if len(args) == 7 else None)

    class _Provider:
        async def get_intraday_with_source(self, **_kw):
            return universe.answer(None, None)

    async def _provider():
        return _Provider()

    monkeypatch.setattr(svc, "_fetch_from", _answer)
    monkeypatch.setattr(svc, "_fetch_chain", _answer)
    monkeypatch.setattr(ws, "get_cache_client", lambda: cache)
    monkeypatch.setattr(data_client, "get_market_data_provider", _provider)
    failures = []
    monkeypatch.setattr(svc, "_logger", _Failures(failures))
    reader = _Reader()

    from src.server.services.cache import _series_cache_core as core
    from src.packs.finance.series_lineage import Act, Why

    def _rebuilds_alone(write):
        write = getattr(write, "unchecked", write)  # one check per run, not one per seed

        # A write starting a new generation for moved history lands exactly
        # the bars it fetched: the stored bars around them are the history
        # they replace, which no fetched bar checks.
        async def checked(cache_, key_, decision, lineage, build, *args, fetched=None, **kwargs):
            if decision.act is Act.REBUILD and decision.why is Why.HISTORY_MOVED and fetched:
                built = [b["time"] for b in build(lineage.generation + 1)["records"]]
                if built != [b["time"] for b in fetched]:
                    failures.append("a rebuild for moved history kept bars it did not fetch")
            return await write(cache_, key_, decision, lineage, build, *args, fetched=fetched, **kwargs)
        checked.unchecked = write
        return checked

    monkeypatch.setattr(core, "write_series", _rebuilds_alone(core.write_series))
    monkeypatch.setattr(ws, "write_series", _rebuilds_alone(ws.write_series))

    async def fill():
        from_date = rng.choice([None, *_DATES[:5]])
        to_date = None if steady else rng.choice([None, None, _DATES[-2]])
        _, _, served = await svc._fetch_and_store(
            key, symbol, interval, from_date, to_date, is_index, None,
            phase="open", clock=clock_for(symbol, is_index), base_ttl=600,
        )
        assert served == cache.store.get(key), "a fill served a series the key does not store"
        reader.look(served, cache.now)

    async def delta():
        if key in cache.store:
            cache.store[key]["complete"] = False
        await svc._delta_refresh(key, symbol, interval, is_index)

    async def ticks():
        basis = SeriesBasis.of("langalpha-data", ref)
        tier = rng.choice([None, Tier.REALTIME, Tier.DELAYED_15M])
        # Ticks of the forming bar, or of the one before it (a REST answer
        # lagging two bars then leaves room for a hole), or now and then of
        # any of the newest seven, so ticks can hold more bars past REST's
        # last one than the anchor keeps.
        newest = 7 if rng.random() < 0.3 else 2
        i = rng.choice(range(len(_ALL) - newest, len(_ALL)))
        bar = universe.bar(i, basis, publisher="langalpha-data", tier=tier)
        await ws._flush_to_redis(key, [{**bar, "_tick": True}], tier)

    async def backfill():
        ws._backfill_done.pop(key, None)
        writes, depth = len(cache.landed), cache.depth
        await ws._backfill_from_rest(key, symbol, "index" if is_index else "stock", interval)
        if key in ws._backfill_done:
            assert (depth, True) in cache.landed[writes:], "a backfill none of whose writes landed is done"

    async def passes():
        cache.advance(rng.choice(_PASSES))

    async def stale():
        # Decide on this read, let another write land, then write.
        raw = cache.store.get(key)
        stored = _parse_envelope(raw)
        lineage = await read_lineage(cache, key)
        fetched = universe.answer(None, None)
        bars, source, _ = fetched
        fill_basis = SeriesBasis.of(source, ref, fetched.lineage)
        decision = decide(Kind.REFILL, stored, lineage, bars, fill_basis, bars)
        await rng.choice(writers)()
        if decision.writes:
            from src.server.services.cache._ohlcv_envelope import _build_envelope

            basis = SeriesBasis.of(source, ref, decision.stated)
            await write_series(
                cache, key, decision, lineage,
                lambda generation: _build_envelope(
                    bars, "open", False, stored_ttl=600, instrument_key=instrument_key,
                    schema=schema, revision=generation, basis=basis,
                ),
                600, basis,
            )

    async def race():
        # Other workers' writes land at the script boundary of this fill's or
        # backfill's next writes: of one, or of every one it tries.
        from src.server.services.cache.intraday_cache_service import IntradayCacheService

        def boundary(left):
            async def hook():
                # Another worker's: its refresh locks and its record of
                # backfills done are its own.
                owners = {svc, IntradayCacheService.get_instance()}
                held = {owner: owner._refresh_locks for owner in owners}
                done = ws._backfill_done
                for owner in owners:
                    owner._refresh_locks = {}
                monkeypatch.setattr(ws, "_backfill_done", {})
                try:
                    await rng.choice(writers)()
                except AssertionError as e:
                    # The write it raced would swallow it as a cache error.
                    failures.append(f"a racing writer: {e}")
                finally:
                    for owner, locks in held.items():
                        owner._refresh_locks = locks
                    monkeypatch.setattr(ws, "_backfill_done", done)
                if left > 1:
                    cache.before_write = boundary(left - 1)
            return hook

        cache.before_write = boundary(rng.choice([1, 1, WRITE_TRIES]))
        await rng.choice([fill, backfill])()
        cache.before_write = None

    writers = [fill, delta, ticks, backfill]
    ops = writers + [passes, race] + ([] if only_plain or steady else [stale])
    steps = 0
    trail = []
    # A series' publisher is part of its basis: the feed's ticks alone, then
    # another publisher's series, is a handover that moves the revision.
    publisher, handovers, counted = None, 0, 0
    for _ in range(_STEPS):
        if generation_key(key) not in cache.store and lineage_key(key) not in cache.store:
            # The key's lineage lapsed: its generation counts from 0 again.
            publisher, handovers = None, 0
        op = rng.choice(ops)
        before = cache.store.get(key)
        await op()
        steps += 1
        for written in cache.headers[counted:]:
            handovers += publisher not in (None, written["publisher"])
            publisher = written["publisher"]
        counted = len(cache.headers)
        envelope = cache.store.get(key)
        trail.append((op.__name__, cache.now, envelope and (
            envelope["header"]["revision"], envelope["header"]["publisher"],
            envelope["header"]["price_treatment"], envelope["header"]["feed_scope"], envelope["header"]["tier"],
            [(b["time"] // _DAY_MS % 100, b["close"]) for b in envelope["records"]],
        )))
        _TRAIL[:] = trail
        assert not failures, failures
        _lineage_outlives_the_data(cache, key)
        _hole_stays_marked(before, envelope)
        if envelope is None:
            continue
        _one_series(envelope)
        reader.look(envelope, cache.now)
        if steady:
            # The one basis change here is the feed's ticks handing the key
            # to the REST publisher, or back.
            assert envelope["header"]["revision"] == handovers, "the revision moved with no final bar or basis moving"
        if only_plain:
            header = envelope["header"]
            assert header["revision"] == handovers
            # Ticks alone on a key that never held a series are the feed's.
            assert header["publisher"] in ("fmp", "langalpha-data")
            assert (header["price_treatment"], header["feed_scope"]) == ("split_adjusted", "composite")
            # A delayed subscription's ticks leading the series say so, and
            # realtime ticks after them say realtime: once a series stated
            # its tier, ticks restate it rather than leave the old statement.
            assert header.get("stated") in (None, ["tier"])
            assert header["tier"] == "realtime" or header.get("stated") == ["tier"]
    return steps


class _Failures:
    """A logger that keeps a swallowed refresh failure for the test to see."""

    def __init__(self, failures):
        self.failures = failures
        self.real = logging.getLogger("test.series_lineage")

    def warning(self, msg, *args, **kwargs):
        if "failed for" in msg:
            self.failures.append(msg % args)
        self.real.warning(msg, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self.real, name)


async def _sequences(request, monkeypatch, which, count, *, only_plain=False, steady=False):
    series = _SERIES[which]
    svc, fixture_cache = request.getfixturevalue(series[0])
    cache = _Expiring(fixture_cache.store)
    monkeypatch.setattr(svc, "_cache_client", lambda: cache)
    steps = 0
    for seed in range(count):
        cache.store.clear()
        cache.expires.clear()
        cache.headers.clear()
        cache.landed.clear()
        try:
            steps += await _run(
                svc, cache, monkeypatch, random.Random(seed), series, only_plain=only_plain, steady=steady,
            )
        except AssertionError as e:
            raise AssertionError(f"seed {seed}: {e}\n" + "\n".join(map(str, _TRAIL))) from None
    return steps


@pytest.mark.parametrize("which", list(_SERIES))
@pytest.mark.asyncio
async def test_random_write_sequences_keep_every_invariant(request, monkeypatch, which):
    assert await _sequences(request, monkeypatch, which, _SEQUENCES) == _SEQUENCES * _STEPS


@pytest.mark.parametrize("which", ["daily", "intraday"])
@pytest.mark.asyncio
async def test_a_series_that_states_nothing_is_stored_as_before(request, monkeypatch, which):
    await _sequences(request, monkeypatch, which, 50, only_plain=True)


@pytest.mark.parametrize("which", list(_SERIES))
@pytest.mark.asyncio
async def test_a_series_whose_final_bars_never_move_keeps_its_revision(request, monkeypatch, which):
    # Its tier flips between live and end of day, ticks of either tier lead
    # it and its data key lapses, but no final bar changes value and no
    # basis changes: no reader needs a reload, so the revision stays 0.
    await _sequences(request, monkeypatch, which, 500, steady=True)
