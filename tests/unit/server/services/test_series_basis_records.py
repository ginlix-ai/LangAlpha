"""What a fill or a delta leaves behind about a cached series' basis.

Beside the series itself the cache keeps two records of its basis: the pin
(the publisher, and the treatment its series stated) and the basis hold (a
discrepancy just shown to be the source disagreeing with itself). Each is
written only once the series it describes is stored, and only for the series
it describes; a delta the merge takes nothing from leaves the stored
statement as it was.
"""

# The shared fixture is imported and named again as a parameter.
# ruff: noqa: F811

import pytest

from tests.unit.server.services.test_series_cache_core import (
    _DAYS,
    _FakeCache,
    _bar,
    _cold_fill,
    _fetch,
    _seed_envelope,
    _stated,
)
from tests.unit.server.services.test_series_cache_core import _daily_svc  # noqa: F401

_KEY = "ohlcv:AAPL.XNAS:ohlcv-1d"
_PIN = "pin:AAPL.XNAS:ohlcv-1d"
_HOLD = f"basis-hold:{_KEY}"


class _FailingWrites(_FakeCache):
    """A cache whose writes of the series key fail as the client reports them."""

    def __init__(self, inner: _FakeCache):
        super().__init__(inner.store)
        self.ttls = inner.ttls

    async def set(self, key, value, ttl=None):
        if key == _KEY:
            return False
        await super().set(key, value, ttl)
        return True

    async def write_at_counters(self, items, *, counters, ttl, renew=()):
        # One script writes them all, so none lands.
        if any(key == _KEY for key, _, _ in items):
            return None
        return await super().write_at_counters(items, counters=counters, ttl=ttl, renew=renew)


def _failing(monkeypatch, cache):
    from src.server.services.cache import daily_cache_service as dcs

    failing = _FailingWrites(cache)
    monkeypatch.setattr(dcs, "get_cache_client", lambda: failing)
    return failing


async def _fill_from(svc, from_date, key=_KEY, to_date=None):
    from src.data_client.instrument_clock import clock_for

    return await svc._fetch_and_store(
        key, "AAPL", "1day", from_date, to_date, False, None,
        phase="closed", clock=clock_for("AAPL", False), base_ttl=600,
    )


@pytest.mark.asyncio
async def test_an_older_window_clamped_to_the_first_bar_keeps_the_series(_daily_svc, monkeypatch):
    # The start asked is older than the series, the source clamps it to the
    # series' own first bar and stops short of its tail, on another treatment:
    # an older page, not a fetch covering the series.
    svc, cache = _daily_svc
    held = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
    _seed_envelope(cache, _KEY, held, publisher="acme")

    async def _fetch_chain(*_a, **_k):
        return _fetch([dict(b) for b in held[:3]], "acme", _stated("raw", tier="realtime"))

    monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
    bars, _, env = await _fill_from(svc, "2026-06-01")

    assert [b["time"] for b in bars] == _DAYS
    assert (env["header"]["price_treatment"], env["header"]["revision"]) == ("split_adjusted", 0)


@pytest.mark.asyncio
async def test_a_history_page_leaves_the_live_pin(_daily_svc, monkeypatch):
    # A page's own key holds what it stated; the live series' pin is the live
    # series', and its fallback decisions read it.
    svc, cache = _daily_svc
    cache.store[_PIN] = {"publisher": "acme", "price_treatment": "raw"}

    async def _fetch_from(*_a, **_k):
        return _fetch([_bar(t, 100.0) for t in _DAYS], "acme", _stated("dividend_adjusted", tier="realtime"))

    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    page = "ohlcv:AAPL.XNAS:ohlcv-1d:2026-06-01:2026-06-30"
    _, _, env = await _fill_from(svc, "2026-06-01", key=page, to_date="2026-06-30")

    assert env["header"]["price_treatment"] == "dividend_adjusted"
    assert cache.store[_PIN] == {"publisher": "acme", "price_treatment": "raw"}


@pytest.mark.asyncio
async def test_a_failed_series_write_leaves_the_pin(_daily_svc, monkeypatch):
    svc, cache = _daily_svc
    cache.store[_PIN] = {"publisher": "acme", "price_treatment": "split_adjusted"}
    _failing(monkeypatch, cache)

    async def _fetch_from(*_a, **_k):
        return _fetch([_bar(t, 100.0) for t in _DAYS], "acme", _stated("raw", tier="realtime"))

    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    await _cold_fill(svc, "AAPL")

    assert cache.store[_PIN] == {"publisher": "acme", "price_treatment": "split_adjusted"}


def _window_stating(svc, monkeypatch, delta, calls):
    """The source answers deltas with *delta*'s statement and the whole series
    split-adjusted, history moved by a corrected close."""
    whole = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
    whole[1] = _bar(_DAYS[1], 111.0)

    async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
        calls.append(from_date)
        if from_date is None:
            return _fetch([dict(b) for b in whole], "acme", _stated("split_adjusted", tier="realtime"))
        return _fetch([_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)], "acme", delta)

    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)


@pytest.mark.asyncio
async def test_no_hold_outlives_a_whole_series_that_was_not_stored(_daily_svc, monkeypatch):
    svc, cache = _daily_svc
    _seed_envelope(
        cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
        publisher="acme", stated=_stated("split_adjusted", tier="realtime"),
    )
    calls = []
    _window_stating(svc, monkeypatch, _stated("raw", tier="realtime"), calls)
    _failing(monkeypatch, cache)

    await svc._delta_refresh(_KEY, "AAPL", "1day")

    assert calls == ["2026-06-25", None]
    # The corrected history never landed, so the next delta must ask again.
    assert _HOLD not in cache.store


@pytest.mark.asyncio
async def test_a_hold_skips_only_the_discrepancy_it_was_set_for(_daily_svc, monkeypatch):
    svc, cache = _daily_svc
    _seed_envelope(
        cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
        publisher="acme", stated=_stated("split_adjusted", tier="realtime"),
    )
    calls = []
    _window_stating(svc, monkeypatch, _stated("raw", tier="realtime"), calls)
    await svc._delta_refresh(_KEY, "AAPL", "1day")
    assert _HOLD in cache.store
    cache.store[_KEY]["complete"] = False  # still refreshed, as in a session

    # The same discrepancy again is held off.
    await svc._delta_refresh(_KEY, "AAPL", "1day")
    assert calls[2:] == ["2026-06-25"]

    # End of day on the cached treatment is another change: it is refetched.
    _window_stating(svc, monkeypatch, _stated("split_adjusted", tier="eod"), calls)
    await svc._delta_refresh(_KEY, "AAPL", "1day")
    assert calls[3:] == ["2026-06-25", None]


@pytest.mark.parametrize("delta_says", [
    _stated("split_adjusted", tier="realtime", feed_scope="composite"),
    None,
], ids=["a-live-tier", "nothing"])
@pytest.mark.asyncio
async def test_a_delta_the_merge_takes_nothing_from_keeps_the_statement(
    _daily_svc, monkeypatch, delta_says,
):
    # The end-of-day series runs to the watermark; the delta answers only an
    # older bar, unchanged, so nothing of it is merged.
    svc, cache = _daily_svc
    _seed_envelope(
        cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
        publisher="acme", stated=_stated("split_adjusted", tier="eod", feed_scope="composite"),
    )

    async def _fetch_from(*_a, **_k):
        if delta_says is None:
            return [_bar(_DAYS[3], 103.0)], "acme", False
        return _fetch([_bar(_DAYS[3], 103.0)], "acme", delta_says)

    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    await svc._delta_refresh(_KEY, "AAPL", "1day")

    header = cache.store[_KEY]["header"]
    assert [b["time"] for b in cache.store[_KEY]["records"]] == _DAYS
    assert (header["price_treatment"], header["tier"]) == ("split_adjusted", "eod")


@pytest.mark.asyncio
async def test_a_delta_stating_another_feed_scope_is_refetched_whole(_daily_svc, monkeypatch):
    # One venue's bars are not the consolidated series' bars, however close
    # the prices: never spliced, and a whole series on the new scope is a
    # rebuild, as a treatment change is.
    svc, cache = _daily_svc
    _seed_envelope(
        cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
        publisher="acme", stated=_stated("split_adjusted", tier="realtime", feed_scope="composite"),
    )
    venue = _stated("split_adjusted", tier="realtime", feed_scope="venue")
    calls = []

    async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
        calls.append(from_date)
        if from_date is None:
            return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "acme", venue)
        return _fetch([_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)], "acme", venue)

    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    await svc._delta_refresh(_KEY, "AAPL", "1day")

    assert calls == ["2026-06-25", None]
    header = cache.store[_KEY]["header"]
    assert (header["feed_scope"], header["revision"]) == ("venue", 1)


@pytest.mark.asyncio
async def test_a_bounded_page_inside_the_series_keeps_it_on_its_treatment(_daily_svc, monkeypatch):
    # An explicit window answered on another treatment, starting inside the
    # series and ending before its tail, may not replace the series: only a
    # fill reaching its tail can.
    svc, cache = _daily_svc
    held = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
    _seed_envelope(cache, _KEY, held, publisher="acme")

    async def _fetch_chain(*_a, **_k):
        return _fetch([dict(b) for b in held[1:3]], "acme", _stated("raw", tier="realtime"))

    monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
    bars, _, env = await _fill_from(svc, "2026-06-23")

    assert [b["time"] for b in bars] == _DAYS
    assert (env["header"]["price_treatment"], env["header"]["revision"]) == ("split_adjusted", 0)


@pytest.mark.asyncio
async def test_a_hold_does_not_hide_a_correction_to_comparable_history(_daily_svc, monkeypatch):
    # Held off a delta stating end of day on the cached treatment, the next
    # such delta also moves a final close: its bars compare with the cached
    # ones, so the correction is refetched whole despite the hold.
    svc, cache = _daily_svc
    _seed_envelope(
        cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
        publisher="acme", stated=_stated("split_adjusted", tier="realtime"),
    )
    eod = _stated("split_adjusted", tier="eod")
    live = _stated("split_adjusted", tier="realtime")
    calls = []
    corrected = {"close": 103.0}

    async def _fetch_from(provider, publisher, symbol, interval, from_date, *a, **k):
        calls.append(from_date)
        if from_date is None:
            whole = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
            whole[3] = _bar(_DAYS[3], corrected["close"])
            return _fetch(whole, "acme", live)
        return _fetch([_bar(_DAYS[3], corrected["close"]), _bar(_DAYS[4], 104.5)], "acme", eod)

    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    await svc._delta_refresh(_KEY, "AAPL", "1day")
    assert _HOLD in cache.store and calls == ["2026-06-25", None]
    cache.store[_KEY]["complete"] = False

    corrected["close"] = 93.0
    await svc._delta_refresh(_KEY, "AAPL", "1day")

    assert calls[2:] == ["2026-06-25", None]
    assert cache.store[_KEY]["records"][3]["close"] == 93.0


@pytest.mark.asyncio
async def test_older_history_saying_less_leaves_the_newest_bars_statement(_daily_svc, monkeypatch):
    # A page of older history states its treatment and scope but no tier. The
    # series keeps its cached newest bars, so it keeps what they stated: the
    # page's silence on tier is not a statement of the publisher's default.
    from src.data_client.normalize import stated_lineage

    svc, cache = _daily_svc
    held = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
    _seed_envelope(
        cache, _KEY, held, publisher="acme",
        stated=_stated("split_adjusted", tier="delayed_15m", feed_scope="venue"),
    )
    older = [_bar(_DAYS[0] - 3 * 86_400_000, 97.0)] + [dict(b) for b in held[:2]]

    async def _fetch_chain(*_a, **_k):
        return _fetch(older, "acme", stated_lineage({"price_treatment": "split_adjusted", "feed_scope": "venue"}))

    monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
    bars, _, env = await _fill_from(svc, "2026-06-15")

    assert len(bars) == len(_DAYS) + 1
    header = env["header"]
    assert (header["tier"], header["feed_scope"]) == ("delayed_15m", "venue")


def test_an_envelope_of_the_build_before_statements_reads_as_a_miss():
    # A build that does not know ``stated`` rewrites a header from its
    # publisher's row, so the two builds never read each other's series:
    # each side refetches what the other wrote.
    from src.server.services.cache._ohlcv_envelope import ENVELOPE_VERSION, _build_envelope, _parse_envelope

    env = _build_envelope([_bar(_DAYS[0], 100.0)], "open", False, instrument_key="AAPL.XNAS", publisher="acme")
    assert ENVELOPE_VERSION > 8
    assert _parse_envelope({**env, "v": 8}) is None
    assert _parse_envelope(env) is not None


@pytest.mark.asyncio
async def test_a_fill_on_another_scope_than_the_pin_moves_the_revision(_daily_svc, monkeypatch):
    # The series' data key lapsed while its pin lived on. The publisher now
    # states the consolidated tape where its series stated one venue: the
    # bars do not compare, so a reader holding the old ones must reload.
    svc, cache = _daily_svc
    cache.store[_PIN] = {"publisher": "acme", "price_treatment": "raw", "feed_scope": "venue"}

    async def _fetch_from(*_a, **_k):
        return _fetch([_bar(t, 100.0) for t in _DAYS], "acme", _stated("raw", tier="realtime", feed_scope="composite"))

    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    _, _, env = await _cold_fill(svc, "AAPL")

    assert (env["header"]["feed_scope"], env["header"]["revision"]) == ("composite", 1)
    assert cache.store[_PIN] == {"publisher": "acme", "price_treatment": "raw", "feed_scope": "composite"}


@pytest.mark.asyncio
async def test_a_revision_is_never_reused_after_the_data_key_lapses(_daily_svc, monkeypatch):
    # A venue series moved the key to generation 1 and a chart loaded it. Its
    # data key lapsed; the consolidated refill that follows is another series,
    # so it may not come back as revision 1, nor as 0.
    svc, cache = _daily_svc
    answers = [
        _stated("split_adjusted", tier="realtime", feed_scope="composite"),
        _stated("split_adjusted", tier="realtime", feed_scope="venue"),
        _stated("split_adjusted", tier="realtime", feed_scope="composite"),
        _stated("split_adjusted", tier="realtime", feed_scope="composite"),
    ]

    async def _fetch_chain(*_a, **_k):
        return _fetch([_bar(t, 100.0) for t in _DAYS], "acme", answers.pop(0))

    monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
    monkeypatch.setattr(svc, "_fetch_from", _fetch_chain)
    await _cold_fill(svc, "AAPL")
    _, _, venue = await _cold_fill(svc, "AAPL")
    # Counting from a revision a reset counter would not reach on its own.
    assert venue["header"]["revision"] == 1
    del cache.store[_KEY]
    _, _, composite = await _cold_fill(svc, "AAPL")
    del cache.store[_KEY]
    _, _, again = await _cold_fill(svc, "AAPL")

    assert (venue["header"]["feed_scope"], composite["header"]["feed_scope"]) == ("venue", "composite")
    assert composite["header"]["revision"] == venue["header"]["revision"] + 1
    # The same series again keeps its revision across the lapse.
    assert again["header"]["revision"] == composite["header"]["revision"]


@pytest.mark.asyncio
async def test_a_whole_answer_omitting_a_venue_scope_is_another_series(_daily_svc, monkeypatch):
    svc, cache = _daily_svc
    _seed_envelope(
        cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
        publisher="acme", revision=2, stated=_stated("split_adjusted", tier="realtime", feed_scope="venue"),
    )

    async def _fetch_from(*_a, **_k):
        return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "acme",
                      _stated("split_adjusted", tier="realtime", feed_scope=None))

    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    cache.store[_PIN] = {"publisher": "acme"}
    _, _, env = await _cold_fill(svc, "AAPL")

    assert (env["header"]["feed_scope"], env["header"]["revision"]) == ("composite", 3)


@pytest.mark.asyncio
async def test_a_stand_in_omitting_scope_does_not_take_a_venue_pin(_daily_svc, monkeypatch):
    # The pinned head serves one venue's bars and timed out; a stand-in that
    # states no scope is the consolidated tape's, so it neither takes the pin
    # nor outlives the outage.
    from src.server.services.cache import daily_cache_service as dcs
    from src.server.services.cache._series_cache_core import _STAND_IN_TTL

    svc, cache = _daily_svc

    class _Chain:
        @staticmethod
        def source_names_for(symbol, capability, **_kw):
            return ["acme", "fmp"]

    async def _provider():
        return _Chain()

    async def _fetch_from(*_a, **_k):
        raise RuntimeError("acme timeout")

    async def _fetch_chain(*_a, **_k):
        return _fetch([_bar(t, 100.0) for t in _DAYS], "fmp", None)

    monkeypatch.setattr(dcs, "get_market_data_provider", _provider)
    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    monkeypatch.setattr(svc, "_fetch_chain", _fetch_chain)
    venue_pin = {"publisher": "acme", "price_treatment": "split_adjusted", "feed_scope": "venue"}
    cache.store[_PIN] = dict(venue_pin)
    await _cold_fill(svc, "AAPL")

    assert cache.store[_PIN] == venue_pin
    assert cache.ttls[_KEY] == _STAND_IN_TTL


@pytest.mark.asyncio
async def test_a_hold_is_the_generation_s_it_was_set_for(_daily_svc, monkeypatch):
    # A hold set on one series does not skip a delta once the key holds
    # another generation, nor one from another publisher.
    svc, cache = _daily_svc
    _seed_envelope(
        cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
        publisher="acme", revision=4, stated=_stated("split_adjusted", tier="realtime", feed_scope="composite"),
    )
    calls = []
    raw = _stated("raw", tier="realtime", feed_scope="composite")
    _window_stating(svc, monkeypatch, raw, calls)
    from src.data_client.normalize import SeriesBasis, ref_for_key
    from src.packs.finance.series_lineage import hold_record

    disputed = SeriesBasis.of("acme", ref_for_key("AAPL.XNAS"), raw)
    cache.store[_HOLD] = hold_record(3, disputed)
    await svc._delta_refresh(_KEY, "AAPL", "1day")
    assert calls == ["2026-06-25", None]

    cache.store[_KEY]["complete"] = False
    generation = cache.store[_KEY]["header"]["revision"]
    cache.store[_HOLD] = hold_record(generation, SeriesBasis.of("fmp", ref_for_key("AAPL.XNAS"), raw))
    await svc._delta_refresh(_KEY, "AAPL", "1day")
    assert calls[2:] == ["2026-06-25", None]


@pytest.mark.asyncio
async def test_a_bounded_end_of_day_page_keeps_the_live_tail(_daily_svc, monkeypatch):
    svc, cache = _daily_svc
    held = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)]
    _seed_envelope(
        cache, _KEY, held, publisher="acme",
        stated=_stated("split_adjusted", tier="realtime", feed_scope="composite"),
    )

    async def _fetch_from(*_a, **_k):
        return _fetch([dict(b) for b in held[:3]], "acme",
                      _stated("split_adjusted", tier="eod", feed_scope="composite"))

    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    cache.store[_PIN] = {"publisher": "acme"}
    bars, _, env = await _fill_from(svc, "2026-06-22", to_date="2026-06-24")

    assert [b["time"] for b in bars] == _DAYS
    assert (env["header"]["tier"], env["header"]["revision"]) == ("realtime", 0)


@pytest.mark.asyncio
async def test_a_write_decided_before_another_worker_rebuilt_the_series_lands_nothing(
    _daily_svc, monkeypatch,
):
    # This worker read the key at generation 0, and another worker rebuilt
    # the series right after. The fill and its pin are refused, and so is the
    # restamp of a fill that keeps the series.
    from src.server.services.cache import _series_cache_core as core
    from src.packs.finance.series_lineage import read_series

    svc, cache = _daily_svc
    _seed_envelope(cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], publisher="acme")
    rebuilt = {**cache.store[_KEY], "rebuilt": True}

    async def _read_then_lose(cache_, key):
        read = await read_series(cache_, key)
        cache.store["series-gen:" + _KEY] = read[1].generation + 1
        cache.store[_KEY] = rebuilt
        return read

    async def _fetch_from(*_a, **_k):
        return _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "fmp", None)

    monkeypatch.setattr(core, "read_series", _read_then_lose)
    monkeypatch.setattr(svc, "_fetch_from", _fetch_from)
    cache.store[_PIN] = {"publisher": "acme"}
    await _cold_fill(svc, "AAPL")

    assert cache.store[_KEY] is rebuilt
    assert cache.store[_PIN] == {"publisher": "acme"}

    # A shorter page that keeps the series only restamps it, fenced as well.
    restamps = []
    fenced = core.restamp_series

    async def _restamp(*a, **k):
        restamps.append(written := await fenced(*a, **k))
        return written

    async def _shorter(*_a, **_k):
        return _fetch([_bar(t, 103.0 + i) for i, t in enumerate(_DAYS[3:])], "fmp", None)

    monkeypatch.setattr(core, "restamp_series", _restamp)
    monkeypatch.setattr(svc, "_fetch_from", _shorter)
    _, _, served = await _fill_from(svc, "2026-06-25")
    # Each try is refused (False, not a cache error's None), and the fill
    # then serves the series the competing writer stored.
    assert restamps == [False] * core.WRITE_TRIES
    assert served == rebuilt
    assert cache.store[_KEY] is rebuilt

    # A fill that would start a new generation moves the counter but, the
    # counter having moved under it as well, writes nothing.
    async def _raw(*_a, **_k):
        return _fetch([_bar(t, 200.0 + i) for i, t in enumerate(_DAYS)], "acme", _stated("raw", tier="realtime"))

    monkeypatch.setattr(svc, "_fetch_from", _raw)
    await _cold_fill(svc, "AAPL")
    assert cache.store[_KEY] is rebuilt
