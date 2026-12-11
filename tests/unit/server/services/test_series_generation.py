"""A key's generation against workers racing on it and against time.

Every write of a series lands in one script with the generation it was
decided on: a rebuild moves the generation in that same script, a write
another worker beat is decided again on what that worker stored, and what a
writer serves is what the key stores. The generation and the record of the
last series outlive the data key by construction.
"""

# The shared fixture is imported and named again as a parameter.
# ruff: noqa: F811

import pytest

from tests.unit.server.services.test_series_cache_core import (
    _DAYS,
    _bar,
    _cold_fill,
    _fetch,
    _seed_envelope,
    _stated,
)
from tests.unit.server.services.test_series_cache_core import _daily_svc  # noqa: F401

_KEY = "ohlcv:AAPL.XNAS:ohlcv-1d"
_GEN = f"series-gen:{_KEY}"
_RECORD = f"series-basis:{_KEY}"
_WEEK = 7 * 24 * 3600


def _answers(svc, monkeypatch, *answers):
    """Each fetch takes the next answer: ``(close offset, publisher, statement)``."""
    queue = list(answers)

    async def _fetch_any(*_a, **_k):
        offset, publisher, stated = queue.pop(0)
        return _fetch([_bar(t, offset + i) for i, t in enumerate(_DAYS)], publisher, stated)

    monkeypatch.setattr(svc, "_fetch_from", _fetch_any)
    monkeypatch.setattr(svc, "_fetch_chain", _fetch_any)


class _Seen:
    """Every series the key stored and every one a writer served, by revision."""

    def __init__(self, cache):
        self.by_revision: dict = {}
        real_set = cache.set

        async def _set(key, value, ttl=None):
            if key == _KEY:
                self.saw(value)
            return await real_set(key, value, ttl)

        cache.set = _set

    def saw(self, envelope):
        header = envelope["header"]
        series = (header["price_treatment"], header["feed_scope"],
                  tuple(b["close"] for b in envelope["records"]))
        self.by_revision.setdefault(header["revision"], set()).add(series)

    def one_series_per_revision(self):
        return all(len(series) == 1 for series in self.by_revision.values())


@pytest.mark.asyncio
async def test_a_rebuild_moves_the_generation_in_the_write_that_stores_it(_daily_svc, monkeypatch):
    # A raw series rebuilds a split-adjusted one. Another worker, refilling
    # the split-adjusted series, reads the key while that rebuild is landing:
    # it must not pair the old series with the new generation.
    svc, cache = _daily_svc
    split = _stated("split_adjusted", tier="realtime", feed_scope="composite")
    raw = _stated("raw", tier="realtime", feed_scope="composite")
    _seed_envelope(cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
                   publisher="acme", stated=split)
    seen = _Seen(cache)
    _answers(svc, monkeypatch, (200.0, "acme", raw), (100.0, "acme", split), (100.0, "acme", split))
    served = []

    async def _other_worker():
        served.append((await _cold_fill(svc, "AAPL"))[2])

    calls = []
    fenced = cache.write_at_counters

    async def _recorded(items, *, counters, **kwargs):
        written = await fenced(items, counters=counters, **kwargs)
        calls.append((dict((key, value) for key, value, _ in items), counters, written))
        return written

    cache.write_at_counters = _recorded
    cache.before_write = _other_worker
    served.append((await _cold_fill(svc, "AAPL"))[2])
    for envelope in served:
        seen.saw(envelope)

    assert seen.one_series_per_revision(), seen.by_revision
    # The write that moved the generation stored the series and its record
    # for the generation it moved to, in that one call.
    moved = [(items, counters) for items, counters, written in calls if written and any(
        key == _GEN and move for key, _, move in counters
    )]
    assert moved
    for items, counters in moved:
        expected = next(e for key, e, _ in counters if key == _GEN)
        assert _KEY in items and _RECORD in items
        assert items[_KEY]["header"]["revision"] == expected + 1


@pytest.mark.asyncio
async def test_a_writer_another_worker_beat_serves_what_the_key_stores(_daily_svc, monkeypatch):
    # Two workers rebuild the same series from generation 0 on different
    # history. The one that lands second decides again on what the first
    # stored, and neither serves a revision with bars the key never held.
    svc, cache = _daily_svc
    composite = _stated("split_adjusted", tier="realtime", feed_scope="composite")
    venue = _stated("split_adjusted", tier="realtime", feed_scope="venue")
    _seed_envelope(cache, _KEY, [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
                   publisher="acme", stated=composite)
    seen = _Seen(cache)
    _answers(svc, monkeypatch, (107.0, "acme", venue), (120.0, "acme", venue))
    served = {}

    async def _winner():
        served["winner"] = (await _cold_fill(svc, "AAPL"))[2]
        served["winner_stored"] = cache.store[_KEY]

    cache.before_write = _winner
    served["loser"] = (await _cold_fill(svc, "AAPL"))[2]

    assert served["winner"] == served["winner_stored"]
    assert served["loser"] == cache.store[_KEY]
    seen.saw(served["loser"])
    seen.saw(served["winner"])
    assert seen.one_series_per_revision(), seen.by_revision
    assert served["loser"]["header"]["revision"] == served["winner"]["header"]["revision"] + 1


@pytest.mark.asyncio
async def test_the_generation_and_record_outlive_the_data_key(_daily_svc, monkeypatch):
    # A closed series' data key may live past a week (a long holiday): the
    # generation and the record are written to outlive it by a week.
    svc, cache = _daily_svc
    long_close = 8 * 24 * 3600
    monkeypatch.setattr(svc, "_effective_ttl", lambda *_a, **_k: long_close)
    _answers(svc, monkeypatch, (100.0, "acme", _stated("split_adjusted", tier="realtime", feed_scope="composite")),
             (200.0, "acme", _stated("raw", tier="realtime", feed_scope="composite")))
    await _cold_fill(svc, "AAPL")
    await _cold_fill(svc, "AAPL")

    assert cache.ttls[_KEY] == long_close
    assert cache.ttls[_RECORD] >= long_close + _WEEK
    assert cache.ttls[_GEN] >= long_close + _WEEK


@pytest.mark.asyncio
async def test_two_first_fills_of_an_empty_key_never_share_a_revision(_daily_svc, monkeypatch):
    # Both read an empty key at generation 0. The one landing second may not
    # replace the first one's series under the same revision: it decides
    # again on what the first stored.
    svc, cache = _daily_svc
    seen = _Seen(cache)
    _answers(svc, monkeypatch,
             (107.0, "acme", _stated("split_adjusted", tier="realtime", feed_scope="venue")),
             (100.0, "acme", _stated("split_adjusted", tier="realtime", feed_scope="composite")))
    served = []

    async def _other_worker():
        served.append((await _cold_fill(svc, "AAPL"))[2])

    calls = []
    fenced = cache.write_at_counters

    async def _recorded(items, *, counters, **kwargs):
        written = await fenced(items, counters=counters, **kwargs)
        calls.append((dict((key, value) for key, value, _ in items), counters, written))
        return written

    cache.write_at_counters = _recorded
    cache.before_write = _other_worker
    served.append((await _cold_fill(svc, "AAPL"))[2])
    for envelope in served:
        seen.saw(envelope)

    assert seen.one_series_per_revision(), seen.by_revision
    # The write that moved the generation stored the series and its record
    # for the generation it moved to, in that one call.
    moved = [(items, counters) for items, counters, written in calls if written and any(
        key == _GEN and move for key, _, move in counters
    )]
    assert moved
    for items, counters in moved:
        expected = next(e for key, e, _ in counters if key == _GEN)
        assert _KEY in items and _RECORD in items
        assert items[_KEY]["header"]["revision"] == expected + 1
    assert served[-1] == cache.store[_KEY]


@pytest.mark.asyncio
async def test_end_of_day_after_a_lapse_without_the_forming_bar_is_a_new_revision(_daily_svc, monkeypatch):
    # A chart holds the live series and its forming bar. The data key lapses,
    # and the same publisher refills at end of day, ending a day earlier: the
    # chart must reload, as it would had the series still been stored.
    svc, cache = _daily_svc
    live = _stated("split_adjusted", tier="realtime", feed_scope="composite")
    eod = _stated("split_adjusted", tier="eod", feed_scope="composite")
    answers = [_fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)], "acme", live),
               _fetch([_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:-1])], "acme", eod)]

    async def _fetch_any(*_a, **_k):
        return answers.pop(0)

    monkeypatch.setattr(svc, "_fetch_from", _fetch_any)
    monkeypatch.setattr(svc, "_fetch_chain", _fetch_any)
    _, _, held = await _cold_fill(svc, "AAPL")
    del cache.store[_KEY]
    _, _, refilled = await _cold_fill(svc, "AAPL")

    assert refilled["header"]["tier"] == "eod"
    assert refilled["header"]["revision"] == held["header"]["revision"] + 1


# ── Revision moves per session ──────────────────────────────────────────────
#
# A daily series whose source states end of day after the close and realtime
# while live, followed over six sessions. A reload is worth a revision move
# only when a bar a reader holds as final changes beyond the history check's
# tolerance; a reader asks from its last bar inclusive and merges by time.

_STORM_DAYS = [_DAYS[0] + i * 86_400_000 for i in range(12)]


def _storm_answer(first, last, tier, fix=None):
    bars = [_bar(_STORM_DAYS[i], 100.0 + i) for i in range(first, last + 1)]
    for b in bars:
        if fix and b["time"] == _STORM_DAYS[fix[0]]:
            b["close"] = b["open"] = round(b["close"] * fix[1], 4)
    return _fetch(bars, "fmp", _stated("split_adjusted", tier=tier, feed_scope="composite"))


@pytest.mark.asyncio
@pytest.mark.parametrize("sequence, moves", [
    # Close states end of day, the next morning states realtime before the
    # new day's bar exists, the open brings it: the same bars throughout.
    ("close_then_live_without_a_new_bar", 0),
    ("close_then_open_with_a_new_bar", 0),
    # Yesterday's end-of-day bar republished 1% off: each correction moves a
    # final bar, the first one the newest bar of an end-of-day series.
    ("end_of_day_corrected_1pct", 6),
    # Within the history check's tolerance: no move.
    ("end_of_day_corrected_0_2pct", 0),
    # Ticks lead with the new bar, REST lags one bar behind them.
    ("rest_lagging_live_ticks", 0),
])
async def test_revision_moves_per_session(_daily_svc, monkeypatch, sequence, moves):
    from market_protocol.enums import Tier

    from src.data_client.instrument_clock import clock_for
    from src.server.app import market_data_ws as ws

    svc, cache = _daily_svc
    monkeypatch.setattr(ws, "get_cache_client", lambda: cache)
    queued = {}

    async def _answer(*_a, **_k):
        return queued["answer"]

    monkeypatch.setattr(svc, "_fetch_from", _answer)
    monkeypatch.setattr(svc, "_fetch_chain", _answer)
    revisions = []

    def look():
        revisions.append(cache.store[_KEY]["header"]["revision"])

    async def fill(answer):
        queued["answer"] = answer
        await svc._fetch_and_store(
            _KEY, "AAPL", "1day", None, None, False, None,
            phase="open", clock=clock_for("AAPL", False), base_ttl=600,
        )
        look()

    async def delta(answer):
        queued["answer"] = answer
        cache.store[_KEY]["complete"] = False
        await svc._delta_refresh(_KEY, "AAPL", "1day")
        look()

    async def tick(day, close):
        await ws._flush_to_redis(_KEY, [_bar(_STORM_DAYS[day], close)], Tier.REALTIME)
        look()

    if sequence.startswith("close_then"):
        await fill(_storm_answer(0, 3, "realtime"))
        for d in range(3, 9):
            await delta(_storm_answer(d - 1, d, "eod"))
            if sequence == "close_then_live_without_a_new_bar":
                await delta(_storm_answer(d - 1, d, "realtime"))
            await delta(_storm_answer(d, d + 1, "realtime"))
    elif sequence.startswith("end_of_day_corrected"):
        factor = 1.01 if sequence.endswith("1pct") else 1.002
        await fill(_storm_answer(0, 3, "eod"))
        for d in range(4, 10):
            await delta(_storm_answer(d - 2, d, "eod", fix=(d - 1, factor)))
    else:
        await fill(_storm_answer(0, 3, "realtime"))
        for d in range(4, 10):
            await tick(d, 100.0 + d)
            await delta(_storm_answer(d - 2, d - 1, "realtime"))
            await tick(d, 100.1 + d)

    assert sum(b != a for a, b in zip(revisions, revisions[1:])) == moves, revisions


@pytest.mark.asyncio
@pytest.mark.parametrize("flushes", [1, 7])
@pytest.mark.parametrize("last", [2, 5])
async def test_ticks_leave_the_history_rest_gave_to_check_a_refill_against(_daily_svc, monkeypatch, flushes, last):
    """REST fills the series; ticks then update the forming bar and add the
    days after it, more of them than the anchor keeps. The data key lapses
    and a lagging REST refill corrects a final bar REST gave: the revision
    moves. Ending before the ticks, the refill meets no bar the readers
    hold, so nothing checks it; reaching into them, it meets only tick bars
    that agree, and the record still holds the corrected bar as REST gave
    it."""
    from market_protocol.enums import Tier

    from src.data_client.instrument_clock import clock_for
    from src.server.app import market_data_ws as ws

    svc, cache = _daily_svc
    monkeypatch.setattr(ws, "get_cache_client", lambda: cache)
    queued = {}

    async def _answer(*_a, **_k):
        return queued["answer"]

    monkeypatch.setattr(svc, "_fetch_from", _answer)
    monkeypatch.setattr(svc, "_fetch_chain", _answer)

    async def fill(answer):
        queued["answer"] = answer
        await svc._fetch_and_store(
            _KEY, "AAPL", "1day", None, None, False, None,
            phase="open", clock=clock_for("AAPL", False), base_ttl=600,
        )
        return cache.store[_KEY]["header"]["revision"]

    before = await fill(_storm_answer(0, 3, "realtime"))
    for day in range(3, 3 + flushes):
        await ws._flush_to_redis(_KEY, [_bar(_STORM_DAYS[day], 100.2 + day)], Tier.REALTIME)
    cache.store.pop(_KEY)

    after = await fill(_storm_answer(0, last, "realtime", fix=(2, 1.05)))

    assert after == before + 1


async def _fill_over(svc, cache, monkeypatch, stored, answer):
    """A fill of *answer* over a key that holds *stored* and nothing else."""
    from src.data_client.instrument_clock import clock_for

    async def _answer(*_a, **_k):
        return answer

    monkeypatch.setattr(svc, "_fetch_from", _answer)
    monkeypatch.setattr(svc, "_fetch_chain", _answer)
    if stored is not None:
        cache.store[_KEY] = stored
    await svc._fetch_and_store(
        _KEY, "AAPL", "1day", None, None, False, None,
        phase="open", clock=clock_for("AAPL", False), base_ttl=600,
    )
    return cache.store[_KEY]["header"]["revision"]


def _earlier_build(revision):
    """The series a build before this one stored under the key, at *revision*:
    an envelope of the previous version, which this build reads as a miss."""
    from src.server.services.cache._ohlcv_envelope import _build_envelope

    envelope = _build_envelope(
        [_bar(_STORM_DAYS[i], 100.0) for i in range(4)], "open", False, stored_ttl=600,
        instrument_key="AAPL.XNAS", schema="ohlcv-1d", publisher="fmp",
    )
    envelope["v"] = 8
    envelope["header"]["revision"] = revision
    envelope["header"].pop("stated", None)
    return envelope


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [0, 3])
async def test_the_first_write_over_an_earlier_builds_series_starts_above_its_revision(
    _daily_svc, monkeypatch, held,
):
    """A key holds the series an earlier build stored, at revision *held*,
    and no counters. This build reads it as a miss, so a fill from the same
    publisher with other history replaces it: under a revision its readers
    never held, so each reloads once."""
    svc, cache = _daily_svc
    corrected = _fetch([_bar(_STORM_DAYS[i], 50.0) for i in range(4)], "fmp", None)

    assert await _fill_over(svc, cache, monkeypatch, _earlier_build(held), corrected) == held + 1


@pytest.mark.asyncio
async def test_a_series_stored_before_stated_publishers_is_a_miss_written_above_its_revision(
    _daily_svc, monkeypatch,
):
    """A build that does not know ``stated_publisher`` would take live ticks
    onto another publisher's series and rewrite its header without it, so
    the two builds read each other's series as a miss; the first write over
    the older one starts above the revision its readers hold."""
    from src.server.services.cache._ohlcv_envelope import ENVELOPE_VERSION, _parse_envelope

    svc, cache = _daily_svc
    stored = _earlier_build(3)
    stored["v"] = 9
    assert _parse_envelope(stored) is None and ENVELOPE_VERSION > 9
    same = _fetch([_bar(_STORM_DAYS[i], 100.0) for i in range(4)], "fmp", None)

    assert await _fill_over(svc, cache, monkeypatch, stored, same) == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("revision", ["x", True, -1, 1.5, 10**20, None])
async def test_an_unreadable_revision_in_an_earlier_builds_series_never_breaks_the_write(
    _daily_svc, monkeypatch, revision,
):
    svc, cache = _daily_svc
    answer = _fetch([_bar(_STORM_DAYS[i], 50.0) for i in range(4)], "fmp", None)

    assert await _fill_over(svc, cache, monkeypatch, _earlier_build(revision), answer) == 0


@pytest.mark.asyncio
async def test_a_key_holding_nothing_starts_at_revision_zero(_daily_svc, monkeypatch):
    svc, cache = _daily_svc
    answer = _fetch([_bar(_STORM_DAYS[i], 50.0) for i in range(4)], "fmp", None)

    assert await _fill_over(svc, cache, monkeypatch, None, answer) == 0


@pytest.mark.asyncio
async def test_a_rebuild_for_a_corrected_end_of_day_bar_stores_the_fetch_alone(_daily_svc, monkeypatch):
    """Every bar of an end-of-day series is final, its newest too. A fill
    from the day before it, agreeing there and correcting the newest bar,
    is another history: the series it stores is the fetch, not the fetch
    spliced onto the bars before it, which no fetched bar checks."""
    from src.data_client.instrument_clock import clock_for

    svc, cache = _daily_svc
    queued = {}

    async def _answer(*_a, **_k):
        return queued["answer"]

    monkeypatch.setattr(svc, "_fetch_from", _answer)
    monkeypatch.setattr(svc, "_fetch_chain", _answer)

    async def fill(answer, from_date=None):
        queued["answer"] = answer
        await svc._fetch_and_store(
            _KEY, "AAPL", "1day", from_date, None, False, None,
            phase="open", clock=clock_for("AAPL", False), base_ttl=600,
        )
        return cache.store[_KEY]

    await fill(_storm_answer(0, 4, "eod"))
    day = clock_for("AAPL", False).trading_date_of(_STORM_DAYS[3])
    stored = await fill(_storm_answer(3, 4, "eod", fix=(4, 1.05)), from_date=day)

    assert stored["header"]["revision"] == 1
    assert [b["time"] for b in stored["records"]] == _STORM_DAYS[3:5]
