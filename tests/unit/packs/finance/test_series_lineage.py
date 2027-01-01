"""The decision table of :func:`decide`, row by row.

Every writer of the bar series cache asks it what its bars do to the stored
series; these are the rows of its docstring, in its order.
"""

import pytest

from src.data_client.normalize import SeriesBasis, ref_for_key, stated_lineage
from src.server.services.cache._ohlcv_envelope import _build_envelope, _parse_envelope
from src.packs.finance.series_lineage import (
    Act,
    Kind,
    Lineage,
    Why,
    basis_record,
    decide,
    hold_record,
    read_series,
)
from tests.unit.server.services.test_series_cache_core import _DAYS, _FakeCache, _bar

_REF = ref_for_key("AAPL.XNAS")


def _on(source="acme", treatment="split_adjusted", tier="realtime", scope=None):
    return SeriesBasis.of(source, _REF, stated_lineage(
        {"price_treatment": treatment, "tier": tier, "feed_scope": scope},
    ))


def _stored(basis, bars=None):
    return _parse_envelope(_build_envelope(
        bars if bars is not None else [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS)],
        "open", False, instrument_key="AAPL.XNAS", schema="ohlcv-1d", basis=basis,
    ))


def _same(days=_DAYS):
    return [_bar(t, 100.0 + _DAYS.index(t)) for t in days]


_NONE = Lineage(0, None)


@pytest.mark.parametrize("kind", list(Kind))
def test_with_no_series_and_no_record_the_bars_start_one(kind):
    bars = _same()
    assert decide(kind, None, _NONE, bars, _on(), bars).act is Act.REPLACE


@pytest.mark.parametrize("kind", [Kind.FILL, Kind.REFILL, Kind.DELTA])
def test_with_no_series_the_record_decides_the_generation(kind):
    bars = _same()
    venue = _on(scope="venue")
    assert decide(kind, None, Lineage(2, venue), bars, _on(scope="venue"), bars).act is Act.REPLACE
    # A scope left unsaid is the consolidated tape's, not the venue's.
    assert decide(kind, None, Lineage(2, venue), bars, _on(), bars)[:2] == (
        Act.REBUILD, Why.NOT_COMPARABLE,
    )
    assert decide(kind, None, Lineage(2, None, unknown=True), bars, _on(), bars)[:2] == (
        Act.REBUILD, Why.UNKNOWN_LAST,
    )


@pytest.mark.parametrize("kind", [Kind.FILL, Kind.REFILL])
def test_with_no_series_end_of_day_dropping_the_newest_bar_readers_hold_rebuilds(kind):
    # The live series held a forming bar on the newest day; its data key
    # lapsed. An end-of-day refill ending before that bar drops it, as it
    # would while the series was stored.
    live = Lineage(2, _on(), newest=_DAYS[-1])
    eod = _on(tier="eod")
    short = _same(_DAYS[:-1])
    assert decide(kind, None, live, short, eod, short)[:2] == (Act.REBUILD, Why.FORMING_DROPPED)
    # Holding that bar, or after a live refill, it is the same series.
    whole = _same()
    assert decide(kind, None, live, whole, eod, whole).act is Act.REPLACE
    assert decide(kind, None, live, short, _on(), short).act is Act.REPLACE


def test_end_of_day_dropping_a_bar_readers_hold_but_the_key_no_longer_does_rebuilds():
    # A lagging live refill dropped the forming bar the generation's readers
    # hold; end of day ending before it still leaves it on their charts.
    stored = _stored(_on(), _same(_DAYS[:-1]))
    held = Lineage(2, _on(), newest=_DAYS[-1])
    short = _same(_DAYS[:-1])
    assert decide(Kind.REFILL, stored, held, short, _on(tier="eod"), short)[:2] == (
        Act.REBUILD, Why.FORMING_DROPPED,
    )
    assert decide(Kind.REFILL, stored, Lineage(2, _on()), short, _on(tier="eod"), short).act is Act.REPLACE


@pytest.mark.parametrize("kind", [Kind.FILL, Kind.REFILL])
def test_end_of_day_over_end_of_day_dropping_the_newest_bar_rebuilds(kind):
    # Every bar of an end-of-day series is final, and no live tick brings one
    # back: one ending a day early leaves the newest on readers' charts.
    eod = _on(tier="eod")
    short = _same(_DAYS[:-1])
    assert decide(kind, _stored(eod), _NONE, short, eod, short)[:2] == (Act.REBUILD, Why.FORMING_DROPPED)
    assert decide(kind, None, Lineage(2, eod, newest=_DAYS[-1]), short, eod, short)[:2] == (
        Act.REBUILD, Why.FORMING_DROPPED,
    )


@pytest.mark.parametrize("kind", [Kind.FILL, Kind.REFILL])
def test_live_over_end_of_day_moves_the_revision_only_when_it_moves_its_newest_bar(kind):
    # The end-of-day series' newest bar is final. A live series ending on it
    # that agrees with it is the same series; one moving it past the history
    # check's tolerance is another history, before and after a lapse.
    eod = _on(tier="eod")
    whole = _same()
    moved = _same(_DAYS[:-1]) + [_bar(_DAYS[-1], 110.0)]
    assert decide(kind, _stored(eod, _same()), _NONE, whole, _on(), whole).act is Act.REPLACE
    assert decide(kind, _stored(eod, _same()), _NONE, moved, _on(), moved)[:2] == (
        Act.REBUILD, Why.HISTORY_MOVED,
    )
    anchor = [{"time": _DAYS[-1], "open": 104.0, "close": 104.0}]
    lapsed = Lineage(2, eod, anchor=anchor, newest=_DAYS[-1])
    assert decide(kind, None, lapsed, whole, _on(), whole).act is Act.REPLACE
    assert decide(kind, None, lapsed, moved, _on(), moved)[:2] == (Act.REBUILD, Why.HISTORY_MOVED)


def test_a_refill_short_of_the_newest_final_bar_still_meets_the_anchor():
    # The data key lapsed; the refill ends a bar before the newest final bar
    # REST gave, and checks the history against the one before it.
    anchor = [{"time": t, "open": 100.0 + i, "close": 100.0 + i} for i, t in enumerate(_DAYS[:-1])]
    held = Lineage(2, _on(), anchor=anchor, newest=_DAYS[-1])
    moved = [_bar(t, 50.0) for t in _DAYS[:-2]]
    assert decide(Kind.REFILL, None, held, moved, _on(), moved)[:2] == (Act.REBUILD, Why.HISTORY_MOVED)


@pytest.mark.parametrize("kind", [Kind.FILL, Kind.REFILL, Kind.DELTA])
def test_a_refill_ending_before_every_bar_of_the_anchor_is_a_new_generation(kind):
    # The data key lapsed; the refill lags past every final bar the record
    # keeps, so nothing tells its history from the one readers hold. One
    # reaching the anchor is checked against it as before.
    anchor = [{"time": t, "open": 100.0 + i, "close": 100.0 + i} for i, t in enumerate(_DAYS[2:4], 2)]
    held = Lineage(2, _on(), anchor=anchor, newest=_DAYS[-1])
    short = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:2])]
    reaching = [_bar(t, 100.0 + i) for i, t in enumerate(_DAYS[:3])]
    assert decide(kind, None, held, short, _on(), short)[:2] == (Act.REBUILD, Why.UNCHECKED)
    assert decide(kind, None, held, reaching, _on(), reaching).act is Act.REPLACE


def test_ticks_onto_an_end_of_day_or_incomparable_series_are_refused():
    ticks = [_bar(_DAYS[4], 104.5)]
    for held in (_on(tier="eod"), _on(scope="venue"), _on(treatment="raw")):
        decision = decide(Kind.TICKS, _stored(held), _NONE, ticks, _on(), _same() + ticks)
        assert decision[:2] == (Act.REFUSE, Why.TICKS_REFUSED)
        # The row holds across a lapse of the data key: the record decides.
        assert decide(Kind.TICKS, None, Lineage(2, held), ticks, _on(), ticks)[:2] == (
            Act.REFUSE, Why.TICKS_REFUSED,
        )
    assert decide(Kind.TICKS, _stored(_on()), _NONE, ticks, _on(), _same()).act is Act.SPLICE
    assert decide(Kind.TICKS, None, Lineage(2, _on()), ticks, _on(), ticks).act is Act.REPLACE


def test_a_delta_splices_only_what_continues_the_series():
    held = _on()
    stored = _stored(held)
    agreeing = [_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.5)]
    moved = [_bar(_DAYS[3], 90.0), _bar(_DAYS[4], 91.0)]

    assert decide(Kind.DELTA, stored, _NONE, [], held, stored["bars"]).act is Act.SPLICE
    assert decide(Kind.DELTA, stored, _NONE, moved, held, moved)[:2] == (Act.REFETCH, Why.HISTORY_MOVED)
    for other in (_on(treatment="raw"), _on(scope="venue"), _on(tier="eod")):
        assert decide(Kind.DELTA, stored, _NONE, agreeing, other, agreeing)[:2] == (
            Act.REFETCH, Why.BASIS_MOVED,
        )
    assert decide(Kind.DELTA, stored, _NONE, agreeing, held, agreeing).act is Act.SPLICE


def test_a_window_ending_before_the_tail_keeps_the_series_on_its_basis():
    held = _on()
    page = _same(_DAYS[:3])
    eod = _on(tier="eod")
    # A bounded end-of-day page cuts no forming tail ...
    assert decide(Kind.FILL, _stored(held), _NONE, page, eod, page, to_tail=False)[:2] == (
        Act.KEEP, Why.OTHER_BASIS,
    )
    # ... nor does a page of another treatment from the series' own publisher.
    raw = _on(treatment="raw")
    assert decide(
        Kind.FILL, _stored(held), _NONE, page, raw, page, from_date="2026-06-22",
    )[:2] == (Act.KEEP, Why.OTHER_BASIS)
    # An end-of-day answer that stops short of the forming tail it was asked
    # for is a takeover.
    decision = decide(Kind.FILL, _stored(held), _NONE, _same(_DAYS[:4]), eod, _same(_DAYS[:4]),
                      from_date="2026-06-22")
    assert decision[:2] == (Act.REBUILD, Why.FORMING_DROPPED)


def test_a_shorter_fill_keeps_the_longer_series_unless_its_basis_moved():
    held = _on()
    older = _bar(_DAYS[0] - 86_400_000, 99.0)
    stored = _stored(held, [older] + _same())
    tail = _same(_DAYS[2:])
    assert decide(Kind.FILL, stored, _NONE, tail, held, tail, from_date="2026-06-24")[:2] == (
        Act.KEEP, Why.SHORTER,
    )
    # The chain's head answering for a stand-in's series replaces it.
    assert decide(
        Kind.FILL, stored, _NONE, tail, _on(source="fmp"), tail, from_date="2026-06-24", head="fmp",
    ).act is not Act.KEEP


@pytest.mark.parametrize("kind", [Kind.FILL, Kind.REFILL])
def test_a_refill_moves_the_generation_only_for_another_series(kind):
    held = _on()
    stored = _stored(held)
    same, moved = _same(), [_bar(t, 50.0) for t in _DAYS]
    assert decide(kind, stored, _NONE, same, held, same).act is Act.REPLACE
    assert decide(kind, stored, _NONE, moved, held, moved)[:2] == (Act.REBUILD, Why.HISTORY_MOVED)
    assert decide(kind, stored, _NONE, same, held, same, history_moved=True)[:2] == (
        Act.REBUILD, Why.HISTORY_MOVED,
    )
    # A whole answer omitting the scope of a venue series is the consolidated
    # tape's: another series.
    assert decide(kind, _stored(_on(scope="venue")), _NONE, same, held, same)[:2] == (
        Act.REBUILD, Why.NOT_COMPARABLE,
    )


def test_an_end_of_day_refill_starting_after_the_forming_bar_moves_the_generation():
    # The cached live series ends at its forming bar; the end-of-day refill
    # starts after it, so a reader merging it would keep that bar forever.
    held = _on()
    stored = _stored(held, _same(_DAYS[:3]))
    after = [_bar(_DAYS[3], 103.0), _bar(_DAYS[4], 104.0)]
    assert decide(Kind.REFILL, stored, _NONE, after, _on(tier="eod"), after)[:2] == (
        Act.REBUILD, Why.FORMING_DROPPED,
    )
    # Keeping every cached bar it spans and the forming one, it is the same series.
    kept = _same()
    assert decide(Kind.REFILL, stored, _NONE, kept, _on(tier="eod"), kept).act is Act.REPLACE


def test_a_written_decision_states_what_its_newest_part_states():
    held = _on(scope="venue")
    stored = _stored(held)
    delta = [_bar(_DAYS[4], 104.5)]
    series = stored["bars"][:-1] + delta
    fill = _on(scope="venue", tier="delayed_15m")
    assert decide(Kind.DELTA, stored, _NONE, delta, fill, series).stated == fill.stated


@pytest.mark.asyncio
async def test_a_lineage_record_this_build_cannot_read_is_unknown():
    cache = _FakeCache()
    key = "ohlcv:AAPL.XNAS:ohlcv-1d"
    assert (await read_series(cache, key))[1] == Lineage(0, None)
    cache.store[f"series-gen:{key}"] = 3
    cache.store[f"series-basis:{key}"] = basis_record(_on(scope="venue"))
    lineage = (await read_series(cache, key))[1]
    assert lineage.generation == 3 and basis_record(lineage.last) == basis_record(_on(scope="venue"))
    cache.store[f"series-basis:{key}"] = {**basis_record(_on()), "feed_scope": "dark_pool"}
    assert (await read_series(cache, key))[1] == Lineage(3, None, unknown=True)


def test_a_hold_names_the_generation_and_the_disputed_basis():
    raw = _on(treatment="raw")
    assert hold_record(2, raw) != hold_record(3, raw)
    assert hold_record(2, raw) != hold_record(2, _on(source="fmp", treatment="raw"))
