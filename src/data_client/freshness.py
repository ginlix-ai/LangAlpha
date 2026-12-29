"""Measured freshness for served bars and quotes.

The declared tier says what a provider sells; this says what actually arrived.
Both ship on the REST boundary because they disagree often enough to matter: a
"realtime" chain can run twelve minutes behind, and a closed Shanghai session
whose last bar is 14:56 is missing its closing auction.

Pure and clock-driven — no cache or provider access — so the measurement is
taken at response time. Computing it inside the quote cache would freeze a
row's label at write time and report it as fresh for the life of the entry.
"""

from __future__ import annotations

import math
from datetime import date, datetime, time, timedelta, timezone
from enum import StrEnum
from typing import Any, Callable, Iterable, Mapping, Optional

from market_protocol import Tier
from market_protocol.enums import MarketPhase
from market_protocol.freshness import DELAYED_LAG_CEILING_S, MIN_CREDIBLE_LAG_S, QUOTE_LIVE_S
from pydantic import BaseModel, Field

from src.data_client.instrument_clock import InstrumentClock, clock_for
from src.data_client.normalize import bars_regular_only
from src.packs.finance.market_hours import interval_seconds


class FreshnessLabel(StrEnum):
    LIVE = "live"
    DELAYED = "delayed"
    STALE = "stale"
    INCOMPLETE = "incomplete"
    UNKNOWN = "unknown"


class Freshness(BaseModel):
    """How current a served series or quote actually is, measured at response time.

    A provider's declared tier says what it sells; this says what arrived. Both
    ship, because they disagree often enough to matter (a "realtime" chain that
    is 12 minutes behind, a closed CN session missing its 15:00 auction bar).
    """

    expected_latest: Optional[int] = Field(None, description="Newest bar/print that should exist now (Unix ms)")
    actual_latest: Optional[int] = Field(None, description="Newest bar/print actually served (Unix ms)")
    lag_s: Optional[int] = Field(None, description="Seconds behind the expectation. An intraday series counts only finished bars it does not hold, in trading time: the bar still forming, a lunch break and a night are not lag. On a closed venue, the shortfall against the session's final bar, except while a delayed feed is still inside its delay after the close")
    label: FreshnessLabel = Field(FreshnessLabel.UNKNOWN, description="live / delayed / stale / incomplete / unknown")
    measured: bool = Field(False, description="False when the label came from the declared tier: nothing carried a timestamp, or the measurement could not show the declared delay")
    source: Optional[str] = Field(None, description="Provider that filled the measured series or quote")
    interval: Optional[str] = Field(None, description="Bar interval the measurement is against; null for quotes")
    closed: Optional[bool] = Field(None, description="Venue fully closed at measurement time, so a live row holds the session's final print rather than a moving price; null when no venue resolved")


def is_live(freshness: Freshness | dict[str, Any] | None) -> bool:
    """A price moving now: measured (or declared) live on a venue that is open.

    A closed venue's last print also measures ``live``, since nothing has traded
    after it, but it is the session's close. Takes the model or its JSON dump,
    which is what a stamped quote row carries.
    """
    if isinstance(freshness, dict):
        return freshness.get("label") == FreshnessLabel.LIVE and not freshness.get("closed")
    return (
        freshness is not None
        and freshness.label == FreshnessLabel.LIVE
        and not freshness.closed
    )


def _delayed_ceiling(period_s: int) -> int:
    """Lag up to which a feed still reads ``delayed`` rather than ``stale``.

    A feed sold as 15 minutes behind delivers a bar 15 minutes plus that bar's
    own period plus publication after the fact. Judged against a flat 15 minutes
    it would read stale every minute of the session while doing exactly what it
    says; two periods of headroom keep the label honest in both directions.
    """
    return DELAYED_LAG_CEILING_S + 2 * max(1, period_s)


def _delayed_lag(
    expected_at: Callable[[datetime], int], moment: datetime, actual: int, live_s: int,
) -> int:
    """Lag held to what a feed sold 15 minutes behind should show, on the session clock.

    Subtracting the delay from the realtime expectation counts a lunch break or
    a night as lag, which read a delayed feed stale for its first quarter hour
    after every open. Asking the clock what it expected the delay plus one
    period ago skips those gaps the way the realtime expectation does; in a
    continuous session the two lags are equal. Only a feed declared delayed is
    held to it: a realtime one with nothing since the gap is stuck, not behind.
    """
    slack = _delayed_ceiling(live_s) - live_s
    behind = expected_at(moment - timedelta(seconds=slack))
    return slack + max(0, (behind - actual) // 1000)


_TIER_LABELS = {
    Tier.REALTIME: FreshnessLabel.LIVE,
    Tier.DELAYED_15M: FreshnessLabel.DELAYED,
    Tier.EOD: FreshnessLabel.STALE,
}

# Bound on the walks over trading days and sessions; anything further behind is stale either way.
_MAX_DAYS_BEHIND = 12


def _now(now: datetime | None) -> datetime:
    return now or datetime.now(timezone.utc)


def _settled(clock: InstrumentClock, moment: datetime, closed: bool) -> bool:
    """Whether a print or series is held to the last session's close, not to now.

    True when the venue is closed, and through the US overnight session: it is
    thin, so no print is due, and a listing quiet since the close is current
    while one that printed overnight is live. The venue is trading then, so
    the reported ``closed`` stays false.
    """
    return closed or clock.phase(moment) is MarketPhase.OVERNIGHT


def _declared_delay_stands(
    tier: Tier | None, clock: InstrumentClock, moment: datetime, label: FreshnessLabel,
) -> bool:
    """Whether a delayed feed's ``live`` reading overnight is silent, not proven.

    Overnight a series is held to the last close and no print is due, so a
    feed 15 minutes behind and a realtime one measure the same: the
    measurement is real but silent, and the declaration stands. A closed
    venue is different: once the delay has passed, its final print is live.
    """
    return (
        tier == Tier.DELAYED_15M
        and label == FreshnessLabel.LIVE
        and clock.phase(moment) is MarketPhase.OVERNIGHT
    )


def _venue_closed(
    symbol: str | None, is_index: bool, moment: datetime, regular_only: bool = False,
) -> Optional[bool]:
    """Whether *symbol*'s venue is fully closed at *moment*; None with no symbol."""
    if not symbol:
        return None
    try:
        return clock_for(symbol, is_index, regular_only=regular_only).is_closed(moment)
    except Exception:
        return None


# How far a print's stamp may run ahead of our clock (skew between hosts)
# before it is not believed: the protocol's own credibility floor.
_FUTURE_SKEW_MS = -MIN_CREDIBLE_LAG_S * 1000


def _unmeasured(
    actual: int, source: str | None, closed: Optional[bool], interval: str | None = None,
) -> Freshness:
    """A timestamp with nothing honest to hold it against: nothing was measured.

    Two cases land here: a clock whose calendar names no session to expect a
    print from anchors at 0, and a print or bar stamped in the future. Either
    way the lag comes out at or below zero, which would read it as ``live``.
    """
    return Freshness(
        actual_latest=actual,
        label=FreshnessLabel.UNKNOWN,
        measured=False,
        source=source,
        interval=interval,
        closed=closed,
    )


def _bar_ms(bar: Any) -> Optional[int]:
    """The time *bar* (a dict or a model) opened at, or None without one."""
    t = bar.get("time") if isinstance(bar, dict) else getattr(bar, "time", None)
    return int(t) if isinstance(t, (int, float)) and t > 0 else None


def _last_bar_ms(bars: Iterable[Any]) -> Optional[int]:
    """Newest bar timestamp in *bars*, or None when empty."""
    return max((t for t in map(_bar_ms, bars or ()) if t is not None), default=None)


# How long after a bar's period ends a feed may take to publish it before the
# series counts as missing it: the minute of transport QUOTE_LIVE_S allows a print.
_BAR_PUBLISH_S = 60


def _off_the_clock(clock: InstrumentClock, at_ms: int, period_ms: int) -> int:
    """How far *at_ms* is past a whole multiple of the period on the venue's wall clock."""
    offset = datetime.fromtimestamp(at_ms / 1000, tz=clock.tz).utcoffset() or timedelta()
    return (at_ms + int(offset.total_seconds() * 1000)) % period_ms


# Days of held bars to look back through for one that shows the grid.
_GRID_DAYS = 3


def _cut_on_the_clock(clock: InstrumentClock, bars: Iterable[Any], actual: int, period_ms: int) -> bool:
    """Whether *bars* open on the clock's hour, not counted from the session's open.

    A 09:30 session cut on the hour has a 10:00 bar, so its first one lasts
    half an hour; cut from its open, the first bar runs to 10:30. A day whose
    only bar is the opening one cannot say, so the newest day that can is read.
    """
    opens = sorted((t for t in map(_bar_ms, bars) if t is not None and t <= actual), reverse=True)
    for _ in range(_GRID_DAYS):
        if not opens:
            break
        newest = opens[0]
        midnight = datetime.fromtimestamp(newest / 1000, tz=clock.tz).replace(hour=0, minute=0, second=0, microsecond=0)
        start = int(midnight.timestamp() * 1000)
        for opened, closed in clock.bar_windows_ms(start, newest + 1):
            after_first = [t for t in opens if opened < t < closed]
            if after_first and _off_the_clock(clock, opened, period_ms):
                return any(not _off_the_clock(clock, t, period_ms) for t in after_first)
        opens = [t for t in opens if t < start]
    return False


def _missing_bars(
    clock: InstrumentClock, actual: int, period_s: int, moment: datetime, on_the_clock: bool,
) -> tuple[int, int]:
    """(open of the newest finished bar, seconds of finished bars after *actual*).

    Counted forward from the end of the bar that opened at *actual*, so within
    a session it holds whichever grid a provider cuts its bars on. The bar
    still forming is not missing, and only the clock's trading windows count: a
    bar ends early at a lunch break or a close, and the next one opens with the
    next window, short where the bars are cut *on_the_clock* and the window
    opens off it. With nothing missing the newest bar is *actual*. A series
    more than ``_MAX_DAYS_BEHIND`` old is counted over those days alone.
    """
    period = period_s * 1000

    def lasts(opened: int) -> int:
        return period - _off_the_clock(clock, opened, period) if on_the_clock else period

    end_ms = int(moment.timestamp() * 1000)
    beyond = end_ms - _MAX_DAYS_BEHIND * 86_400_000 - actual
    actual += max(0, beyond // period * period)
    newest, missing = actual, 0
    held_until: int | None = None
    for opened, closed in clock.bar_windows_ms(actual, end_ms):
        start = opened
        if held_until is None:
            held_until = actual + lasts(actual)
            start = max(opened, held_until)
        first = lasts(start)
        if start >= closed:
            continue
        # The last window runs to *moment*; the others ended, and closed their last bar early.
        finished = closed - start
        if closed == end_ms:
            finished = 0 if finished < first else finished - (finished - first) % period
        if finished:
            newest = start if finished <= first else start + first + (finished - first - 1) // period * period
            missing += finished
    return newest, missing // 1000


def measure_bars(
    symbol: str,
    interval: str,
    bars: Iterable[Any],
    *,
    is_index: bool = False,
    now: datetime | None = None,
    source: str | None = None,
    tier: Tier | None = None,
) -> Freshness:
    """Freshness of an intraday series against its venue clock.

    Open venue: a series is late by the finished bars it does not hold, in
    trading time (``_missing_bars``): none is ``live``, about 15 minutes' worth
    ``delayed``, more ``stale``. A one-hour chart is current with its 11:00 bar
    until 14:00 where 12:00 to 13:00 is a lunch break, since the 13:00 bar is
    still forming. Closed venue: the question is completeness, not lag, so the
    last bar is compared to the session's final anchor with one interval of
    tolerance; so is a US series overnight, though its venue reads open. That
    tolerance is what absorbs the Shanghai closing auction, which providers
    label 14:59 or 15:00 by their own convention; ``lag_s`` then carries the
    shortfall past it, unless a delayed feed is still inside its delay.
    A feed declared delayed that holds every bar its delay allows reads
    ``delayed``, never stale or incomplete. Where its bars are as wide as the
    delay the count cannot show it (a one-hour bar published 15 minutes late
    is an hour of missing bars), nor can it before the first bar of a session is
    due, so ``measured`` is false and the declared delay stands.
    A *source* whose bars stop at the regular session is read on the
    regular-only clock: a complete series ending at the close is not stale
    through the after-hours and pre-market it never covers.
    Overnight a delayed feed that measures ``live`` reads ``delayed`` with
    ``measured`` false: no bar is due, so the measurement cannot show the delay.
    """
    clock = clock_for(symbol, is_index, regular_only=bars_regular_only(source))
    period = max(1, interval_seconds(interval))
    actual = _last_bar_ms(bars)
    if actual is None:
        return Freshness(label=FreshnessLabel.UNKNOWN, measured=False, source=source, interval=interval)

    moment = _now(now)
    expected = clock.expected_latest_bar_ms(interval, moment)
    closed = clock.is_closed(moment)
    # A bar is stamped at its open, so none can start after now.
    if expected <= 0 or actual > int(moment.timestamp() * 1000) + _FUTURE_SKEW_MS:
        return _unmeasured(actual, source, closed, interval)

    on_the_clock = _cut_on_the_clock(clock, bars, actual, period * 1000)

    def holds_all_due(behind_s: int) -> bool:
        """Whether every bar a feed *behind_s* late has published by now is here."""
        at = moment - timedelta(seconds=behind_s + _BAR_PUBLISH_S)
        return _missing_bars(clock, actual, period, at, on_the_clock)[1] == 0

    declared_delayed = tier == Tier.DELAYED_15M
    measured = True
    if _settled(clock, moment, closed):
        lag = max(0, (expected - actual) // 1000 - period)
        if lag and declared_delayed and holds_all_due(DELAYED_LAG_CEILING_S):
            # Inside the delay after the close a delayed feed has not shown
            # the final bars yet.
            label = FreshnessLabel.DELAYED
        else:
            label = FreshnessLabel.LIVE if lag == 0 else FreshnessLabel.INCOMPLETE
            if _declared_delay_stands(tier, clock, moment, label):
                label = FreshnessLabel.DELAYED
                measured = False
    else:
        expected, lag = _missing_bars(clock, actual, period, moment, on_the_clock)
        # A feed 15 minutes behind could hold this bar too, so holding all that
        # are due does not prove it current: the first minutes after an open.
        delayed_would_hold = actual <= int(moment.timestamp() * 1000) - DELAYED_LAG_CEILING_S * 1000
        silent = period >= DELAYED_LAG_CEILING_S or (delayed_would_hold and holds_all_due(0))
        if declared_delayed and silent and holds_all_due(DELAYED_LAG_CEILING_S):
            label = FreshnessLabel.DELAYED
            measured = False
        elif holds_all_due(0):
            label = FreshnessLabel.LIVE
        # The ceiling allows for the bar still forming, which this lag leaves out.
        elif lag + period <= _delayed_ceiling(period):
            label = FreshnessLabel.DELAYED
        else:
            label = FreshnessLabel.STALE

    return Freshness(
        expected_latest=expected,
        actual_latest=actual,
        lag_s=int(lag),
        label=label,
        measured=measured,
        source=source,
        interval=interval,
        closed=closed,
    )


def may_be_quiet(freshness: Freshness, tier: Tier | None) -> bool:
    """Whether the bars a realtime series lacks may never have existed.

    A feed publishes no bar for a minute without a qualifying trade, so the
    clock alone cannot tell a thin stock from a late feed. A delayed feed's
    declared delay stands either way.
    """
    return tier == Tier.REALTIME and freshness.label in (
        FreshnessLabel.DELAYED, FreshnessLabel.STALE, FreshnessLabel.INCOMPLETE,
    )


def allow_for_quiet(
    freshness: Freshness, bars: Iterable[Any], quote: Mapping[str, Any] | None,
) -> Freshness:
    """*freshness* with the lateness withdrawn when *bars* seem to end at the newest minute traded.

    ``last_minute_close`` is the close of the newest minute bar the *quote*'s
    feed knows, and a bar of any width closes where its last minute did. Equal
    closes make the gap ambiguous, not absent, since a later minute can trade
    at the same price, so the series reads ``unknown`` and never ``live``. The
    last trade's time cannot settle it: an odd lot moves it and makes no bar.
    """
    newest = max(bars or (), key=lambda bar: bar.get("time") or 0, default=None)
    closes = (newest or {}).get("close"), (quote or {}).get("last_minute_close")
    if not all(isinstance(c, (int, float)) and c > 0 for c in closes) or not math.isclose(*closes, rel_tol=1e-9):
        return freshness
    return _unmeasured(freshness.actual_latest, freshness.source, freshness.closed, freshness.interval)


def _quote_expected_ms(clock: InstrumentClock, at: datetime) -> int:
    """When the newest print should be stamped at *at*; 0 with no session to anchor to.

    The clock's bar anchor is floor(now) while prints form, the break start
    through a lunch break, and the last close when closed. Only the first means
    "expect a print right now"; a Shanghai quote stamped 11:30 is current at
    11:45 because nothing has traded since, not ten minutes late.
    """
    anchor = clock.expected_latest_bar_ms("1min", at)
    at_ms = int(at.timestamp() * 1000)
    if anchor > 0 and not clock.is_closed(at) and anchor >= at_ms - 60_000:
        return at_ms
    return anchor


def measure_quote(
    symbol: str,
    as_of: int | None,
    tier: Tier | None,
    *,
    is_index: bool = False,
    regular_only: bool = False,
    now: datetime | None = None,
    source: str | None = None,
) -> Freshness:
    """Freshness of a snapshot row.

    With no ``as_of`` there is nothing to measure, so the label degrades to the
    provider's declared tier and ``measured`` stays false — the header must never
    render "Realtime" off a measurement that never happened. A row that only
    quotes the regular session (``regular_only``) is measured as an index is:
    extended hours read as closed, so its last regular print is not stale then.
    Overnight a US row is measured as a closed venue's, against the last
    regular close, though ``closed`` reads false: nothing is due, and a print
    since the close is live, except on a delayed feed, whose declared delay
    stands (``delayed``, ``measured`` false).
    """
    moment = _now(now)
    if not as_of or as_of <= 0:
        return Freshness(
            label=_TIER_LABELS.get(tier, FreshnessLabel.UNKNOWN),
            measured=False,
            source=source,
            closed=_venue_closed(symbol, is_index, moment, regular_only),
        )

    clock = clock_for(symbol, is_index, regular_only=regular_only)
    closed = clock.is_closed(moment)
    now_ms = int(moment.timestamp() * 1000)
    if int(as_of) > now_ms + _FUTURE_SKEW_MS:
        return _unmeasured(int(as_of), source, closed)
    expected = _quote_expected_ms(clock, moment)
    if expected <= 0:
        return _unmeasured(int(as_of), source, closed)

    lag = (expected - int(as_of)) // 1000
    delayed_lag = (
        _delayed_lag(lambda at: _quote_expected_ms(clock, at), moment, int(as_of), QUOTE_LIVE_S)
        if tier == Tier.DELAYED_15M else None
    )
    catching_up = delayed_lag is not None and delayed_lag <= _delayed_ceiling(QUOTE_LIVE_S)
    measured = True
    if _settled(clock, moment, closed):
        # A print past the anchor is still the session's last one: Hong Kong's
        # closing auction settles after 16:00, a US after-hours trade after the
        # regular close. Short of it, a delayed feed inside its delay is still
        # catching up; anything else is stale.
        if lag <= QUOTE_LIVE_S:
            label = FreshnessLabel.LIVE
            if _declared_delay_stands(tier, clock, moment, label):
                label = FreshnessLabel.DELAYED
                measured = False
        elif catching_up:
            label = FreshnessLabel.DELAYED
        else:
            label = FreshnessLabel.STALE
    elif lag <= QUOTE_LIVE_S:
        label = FreshnessLabel.LIVE
    elif lag <= _delayed_ceiling(QUOTE_LIVE_S) or catching_up:
        # Either lag may be the honest one: the wall-clock lag through a lunch
        # break (its anchor holds at the break), the delayed lag across a gap
        # behind the moment.
        label = FreshnessLabel.DELAYED
        if catching_up:
            lag = min(lag, delayed_lag)
    else:
        label = FreshnessLabel.STALE

    return Freshness(
        expected_latest=expected,
        actual_latest=int(as_of),
        lag_s=int(max(0, lag)),
        label=label,
        measured=measured,
        source=source,
        closed=closed,
    )


def measure_daily(
    symbol: str,
    bars: Iterable[Any],
    *,
    is_index: bool = False,
    now: datetime | None = None,
    source: str | None = None,
) -> Freshness:
    """Freshness of a daily series, counted in trading days rather than seconds.

    A daily bar is either the one that should exist (``live``), the previous
    session's (``delayed`` — the publisher has not posted today's yet), or older
    (``stale``). Calendar days would misread every weekend as a four-day lag.
    """
    clock = clock_for(symbol, is_index)
    actual = _last_bar_ms(bars)
    if actual is None:
        return Freshness(label=FreshnessLabel.UNKNOWN, measured=False, source=source, interval="1day")

    moment = _now(now)
    expected_date = date.fromisoformat(clock.expected_latest_daily_date(moment))
    # By trade date: a US daily bar may be stamped 21:00 the evening before
    # the session it holds, or 00:00 of it; both file under the session.
    actual_date = date.fromisoformat(clock.trading_date_of(actual))
    if actual_date > date.fromisoformat(clock.current_trading_date(moment)):
        # A session the venue has not reached yet: a mis-stamped bar, not a current one.
        return _unmeasured(actual, source, clock.is_closed(moment), "1day")

    behind = 0
    cursor = expected_date
    while cursor > actual_date and behind <= _MAX_DAYS_BEHIND:
        if clock.is_trading_day(cursor):
            behind += 1
        cursor -= timedelta(days=1)

    label = (
        FreshnessLabel.LIVE if behind == 0
        else FreshnessLabel.DELAYED if behind == 1
        else FreshnessLabel.STALE
    )
    expected_ms = int(datetime.combine(expected_date, time(0, 0), tzinfo=clock.tz).timestamp() * 1000)
    return Freshness(
        expected_latest=expected_ms,
        actual_latest=actual,
        lag_s=int(max(0, (expected_ms - actual) // 1000)),
        label=label,
        measured=True,
        source=source,
        interval="1day",
        closed=clock.is_closed(moment),
    )
