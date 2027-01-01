"""Market calendars: session/phase/freshness answers per exchange.

``MarketCalendar`` is the interface staleness and phase logic program against.
Implementations:

- ``XcalsCalendar`` wraps ``exchange_calendars`` (XNYS, XHKG incl. lunch
  break, ...). Instances are module-cached and session bounds memoized, since
  a staleness check can run on every request. Past the package's last
  session it reads closures the exchange has since announced, then projects
  weekday sessions (see ``calendar_range``). The US venues add extended hours
  and the overnight session around the regular one.
- A futures product's hours (``futures.FUTURES_HOURS``) are read on another
  calendar's session days, so they build nothing of their own.
- ``Always24x7`` for crypto, ``Weekdays24x5`` for FX.

Call ``prebuild_calendars()`` at startup so the ~15 exchange calendars build
once, not on a request thread.
"""

from __future__ import annotations

import logging
import threading
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
from typing import NamedTuple, Protocol
from zoneinfo import ZoneInfo

from .enums import MarketPhase
from .futures import FULL_CLOSE, FUTURES_HOURS, FUTURES_TZ
from .symbology import ALWAYS_24_7, FUTURES_MIC, WEEKDAYS_24_5, _MICS

logger = logging.getLogger(__name__)

_UTC = timezone.utc


def _aware(at: datetime) -> datetime:
    """*at*, pinned to UTC when it carries no offset.

    ``timestamp()`` and ``astimezone()`` read a naive datetime as host-local
    time, so every entry point that takes one goes through here first.
    """
    if at.tzinfo is None or at.tzinfo.utcoffset(at) is None:
        return at.replace(tzinfo=_UTC)
    return at


class MarketCalendar(Protocol):
    """Session-aware time answers for one exchange/regime.

    A naive datetime is read as UTC, never as the host's local time, so an
    answer does not depend on the machine it runs on.
    """

    calendar_id: str
    tz: ZoneInfo

    def phase_at(self, at: datetime) -> MarketPhase: ...

    def next_phase_change_ms(self, at: datetime) -> int | None:
        """Unix ms of the next ``phase_at`` transition, or None if the phase never changes."""
        ...

    def is_trading_day(self, d: date) -> bool: ...

    def latest_trading_date(self, at: datetime) -> date:
        """Trading date the market is currently 'in' (previous session before open).

        A session that opens the evening before its date (the US overnight
        session, CME Globex) is the one the market is in from that open.
        """
        ...

    def expected_latest_daily_date(self, at: datetime) -> date:
        """Most recent session whose regular open is at or before *at*.

        The newest daily bar a complete series can hold at *at*, on this
        venue's own sessions: a US holiday does not make a Hong Kong series stale.
        """
        ...

    def seconds_until_next_open(self, at: datetime) -> int: ...

    def next_session_open_ms(self, at: datetime) -> int | None:
        """Regular open of the session after the current one.

        Unlike ``seconds_until_next_open`` this never answers "now": while any
        phase of a session is active (overnight, extended hours and lunch
        included) it names the next trading day's open, which is what a
        once-per-day lock needs. Outside a session it is the next regular open.
        """
        ...

    def previous_session(self, d: date) -> date:
        """Latest trading day strictly before *d*. Raises ValueError when the calendar holds none."""
        ...

    def session_open_ms(self, d: date) -> int | None: ...

    def session_close_ms(self, d: date) -> int | None: ...

    def overnight_bounds_ms(self, d: date) -> tuple[int, int] | None:
        """(overnight open, pre-market open) of session *d*, or None where there is none."""
        ...

    def trade_date_of(self, ms: int) -> date:
        """The trade date a moment or bar stamp *ms* belongs to.

        The venue-local date, or the next session's date once that session's
        overnight hours have opened on this evening.
        """
        ...

    def trade_date_start_ms(self, d: date) -> int:
        """When trade date *d* starts: its overnight open on the evening before
        where it has one, else local midnight of *d*."""
        ...


# ---------------------------------------------------------------------------
# exchange_calendars-backed implementation
# ---------------------------------------------------------------------------

# Before this floor a venue has no sessions at all (``calendar_range``), so a
# long daily history must fit after it. 2000 costs well under a second of
# startup over 2016 across every calendar; XSHG, XBOM and XTKS refuse 1990.
_XCALS_START = "2000-01-01"

# Longer than any gap between published sessions (Shanghai's longest since
# the history floor is 17 days, at the 2000 Spring Festival); day walks stop
# here, so a walk from inside a gap always reaches a session on either side.
_WALK_DAYS = 21

# What "seconds until the next open" answers when the walk finds no open:
# half a day keeps a cache TTL or a once-a-day lock bounded without claiming
# the venue opens now.
NEXT_OPEN_FALLBACK_S = 43200

# Extended-hours windows, exchange-local: (pre-market open, after-hours close,
# regular close on a full day). Only the US venues have extended hours here;
# other venues are CLOSED outside the regular session. After-hours runs
# as long past the close as it does on a full day, so an early close pulls it
# in too (NYSE: 13:00 close, 17:00 end).
_EXTENDED_HOURS: dict[str, tuple[time, time, time]] = {
    "XNYS": (time(4, 0), time(20, 0), time(16, 0)),
}

# Overnight sessions, exchange-local: (open on the evening before the trade
# date, first trade date that has one). The session runs to the pre-market
# open and belongs to the trade date it ends on, so Monday's opens on Sunday
# evening and a Friday evening has none. US equities have traded this way
# since the session of 2026-12-07, which opened at 21:00 on Sunday 2026-12-06;
# the hour after the after-hours close (20:00 to 21:00) stays CLOSED.
_OVERNIGHT_HOURS: dict[str, tuple[time, date]] = {
    "XNYS": (time(21, 0), date(2026, 12, 7)),
}


# A session can close on the day after its own (a 24x7 day ends at the next
# midnight), so the last day any calendar can place one on is the eve of date.max.
_LAST_PLACEABLE_DAY = date.max - timedelta(days=1)


def _placeable(d: date) -> date:
    if d > _LAST_PLACEABLE_DAY:
        raise ValueError(f"{d.isoformat()} is past the last day a calendar can place a session on")
    return d


def _days(first: date, last: date):
    """Every day in ``[first, last]``; by ordinal, so centuries are one cheap pass."""
    return map(date.fromordinal, range(first.toordinal(), last.toordinal() + 1))


# Only the venues the MIC table names. exchange_calendars also answers to
# aliases and sibling MICs (NYSE, XNAS), which would skip the hours keyed here.
_XCALS_IDS = frozenset(info.calendar_id for info in _MICS.values())

_xcals_built: dict[str, object] = {}
# From Python 3.12 a cached_property no longer locks, and exchange_calendars
# builds through them: two threads building one calendar at once can corrupt it.
_xcals_lock = threading.Lock()


def _xcals(calendar_id: str):
    futures = FUTURES_HOURS.get(calendar_id)
    if futures is not None:
        calendar_id = futures.days
    cal = _xcals_built.get(calendar_id)
    if cal is not None:
        return cal
    if calendar_id not in _XCALS_IDS:
        raise ValueError(f"Unknown calendar id: {calendar_id!r}")
    with _xcals_lock:
        cal = _xcals_built.get(calendar_id)
        if cal is None:
            cal = _xcals_built[calendar_id] = _build_xcals(calendar_id)
    return cal


def _build_xcals(calendar_id: str):
    import exchange_calendars as xcals

    if calendar_id != FUTURES_MIC:
        return xcals.get_calendar(calendar_id, start=_XCALS_START)
    from exchange_calendars.exchange_calendar_cmes import CMESExchangeCalendar

    class GlobexCalendar(CMESExchangeCalendar):
        """CME Globex: the CMES holidays and early closes, plus the daily halt
        from 16:00 to 17:00 Chicago that CMES leaves out. The standard Globex
        week (ES, GC, CL, ZN); grains keep shorter hours."""

        name = FUTURES_MIC
        close_times = ((None, time(16)),)

    return GlobexCalendar(start=_XCALS_START)


def _zone(cal) -> ZoneInfo:
    tz = cal.tz
    return tz if isinstance(tz, ZoneInfo) else ZoneInfo(str(tz))


def _latest(table) -> time | None:
    """The entry in effect last in an ``exchange_calendars`` ((since, time), ...) table."""
    return table[-1][1] if table else None


@lru_cache(maxsize=32)
def _regular_hours(calendar_id: str):
    """The venue's current open, close and break times, as its calendar declares them."""
    cal = _xcals(calendar_id)
    return (
        _latest(cal.open_times),
        _latest(cal.close_times),
        _latest(cal.break_start_times),
        _latest(cal.break_end_times),
        cal.open_offset,
        cal.close_offset,
        cal.weekmask,
    )


# Full-day closures an exchange has announced past the last session the
# installed exchange_calendars lists, keyed by calendar id, with the last day
# each list covers. They are read only past the package's own last session, so
# a release that lists the year takes over unaided; a test then asks for the
# entry to be deleted.
_ANNOUNCED_CLOSURES: dict[str, tuple[date, frozenset[date]]] = {
    # The Shanghai, Shenzhen and Beijing exchanges close on the State Council's
    # public holidays, and never trade on a weekend, make-up working days
    # included. 2027: Shanghai Stock Exchange notice 上证函〔2026〕4229号,
    # 2026-12-23, on State Council notice 国办发明电〔2026〕10号, 2026-11-05.
    "XSHG": (
        date(2027, 12, 31),
        frozenset(
            date(2027, month, day)
            for month, day in (
                (1, 1),  # New Year's Day
                (2, 5), (2, 8), (2, 9), (2, 10), (2, 11), (2, 12),  # Spring Festival
                (4, 5),  # Qingming
                (5, 3), (5, 4), (5, 5),  # Labour Day
                (6, 9),  # Dragon Boat
                (9, 15),  # Mid-Autumn
                (10, 1), (10, 4), (10, 5), (10, 6), (10, 7),  # National Day
            )
        ),
    ),
    # NSE and BSE close on the same days. 2027: NSE circular 173/2026 and BSE
    # notice 20261222-8, both 2026-12-22. Diwali's evening Muhurat session is
    # not a session here, as in the years exchange_calendars lists.
    "XBOM": (
        date(2027, 12, 31),
        frozenset(
            date(2027, month, day)
            for month, day in (
                (1, 26),  # Republic Day
                (3, 10),  # Id-ul-Fitr
                (3, 22),  # Holi
                (3, 26),  # Good Friday
                (4, 14),  # Ambedkar Jayanti
                (4, 15),  # Ram Navami
                (4, 19),  # Mahavir Jayanti
                (5, 17),  # Bakri Id
                (6, 16),  # Muharram
                (10, 29),  # Diwali Laxmi Pujan
            )
        ),
    ),
    # SGX closes on Singapore's public holidays. 2027: Ministry of Manpower
    # press release, 2026-06-18. Labour Day and Christmas fall on a Saturday,
    # which moves no closure to a weekday. The half days before New Year,
    # Chinese New Year and Christmas keep full hours, as in the years
    # exchange_calendars lists.
    "XSES": (
        date(2027, 12, 31),
        frozenset(
            date(2027, month, day)
            for month, day in (
                (1, 1),  # New Year's Day
                (2, 8),  # Chinese New Year, for Sunday 02-07
                (3, 10),  # Hari Raya Puasa
                (3, 26),  # Good Friday
                (5, 17),  # Hari Raya Haji
                (5, 20),  # Vesak Day
                (8, 9),  # National Day
                (10, 28),  # Deepavali
            )
        ),
    ),
}


@lru_cache(maxsize=32)
def _projected_rule(calendar_id: str) -> tuple[str, frozenset[date]]:
    """The weekdays a session past the package's list falls on, Monday first
    ("1111100"; none without hours), and the announced closures among them."""
    open_t, close_t, *_, weekmask = _regular_hours(calendar_id)
    if open_t is None or close_t is None:
        weekmask = "0000000"
    announced = _ANNOUNCED_CLOSURES.get(calendar_id)
    return weekmask, announced[1] if announced else frozenset()


def _is_projected_session(calendar_id: str, d: date) -> bool:
    weekmask, closed = _projected_rule(calendar_id)
    return weekmask[d.weekday()] == "1" and d not in closed


def _projected_bounds(
    calendar_id: str, d: date
) -> tuple[int, int, int | None, int | None] | None:
    """A session past the package's last: every weekday no announced closure
    takes, at the latest regular hours.

    A calendar package lists holidays only as far as the exchange had announced
    them at its release, and a venue does not stop trading where the list stops.
    Reading those days as closed would hold a live market shut until the package
    is upgraded; past the announced closures too, a projected weekday is wrong
    only on the holidays nobody has published yet.
    """
    if not _is_projected_session(calendar_id, d):
        return None
    open_t, close_t, break_start, break_end, open_offset, close_offset, _ = (
        _regular_hours(calendar_id)
    )
    tz = _zone(_xcals(calendar_id))

    def ms(day: date, t: time) -> int:
        return int(datetime.combine(day, t, tzinfo=tz).timestamp() * 1000)

    has_break = break_start is not None and break_end is not None
    return (
        ms(d + timedelta(days=open_offset), open_t),
        ms(d + timedelta(days=close_offset), close_t),
        ms(d, break_start) if has_break else None,
        ms(d, break_end) if has_break else None,
    )


# Calendars already reported as running past their published sessions: one
# line per calendar per process, not one per projected day.
_PROJECTION_WARNED: set[str] = set()


def _warn_projection(calendar_id: str, last_session: date, d: date) -> None:
    if calendar_id in _PROJECTION_WARNED:
        return
    _PROJECTION_WARNED.add(calendar_id)
    logger.warning(
        "calendar.projected | calendar_id=%s last_session=%s date=%s "
        "| weekdays past the last published session are projected with no holidays",
        calendar_id,
        last_session.isoformat(),
        d.isoformat(),
    )


def _futures_bounds(
    calendar_id: str, iso_date: str
) -> tuple[int, int, int | None, int | None] | None:
    """A futures product's session: its own hours on its calendar's days, cut
    short where that day closes early."""
    hours = FUTURES_HOURS[calendar_id]
    session = _session_bounds(hours.days, iso_date)
    if session is None:
        return None
    day = date.fromisoformat(iso_date)
    eve = day - timedelta(days=1)
    holiday = eve.weekday() < 5 and _session_bounds(hours.days, eve.isoformat()) is None
    hours = hours.on(day, holiday)
    midnight = datetime.combine(day, time(0, 0))

    def ms(minutes: int) -> int:
        wall = midnight + timedelta(minutes=minutes)
        return int(wall.replace(tzinfo=ZoneInfo(FUTURES_TZ)).timestamp() * 1000)

    close = ms(hours.close)
    if session[1] < ms(FULL_CLOSE[hours.days]):
        close = min(close, session[1])
    if hours.break_start is None or hours.break_end is None:
        return ms(hours.open), close, None, None
    return ms(hours.open), close, ms(hours.break_start), ms(hours.break_end)


@lru_cache(maxsize=16384)
def _session_bounds(
    calendar_id: str, iso_date: str
) -> tuple[int, int, int | None, int | None] | None:
    """(open_ms, close_ms, break_start_ms, break_end_ms) or None if no session."""
    import pandas as pd
    from exchange_calendars.errors import NotSessionError

    if calendar_id in FUTURES_HOURS:
        return _futures_bounds(calendar_id, iso_date)
    cal = _xcals(calendar_id)
    d = date.fromisoformat(iso_date)
    if d < cal.first_session.date():
        return None
    if d > cal.last_session.date():
        hi = calendar_range(calendar_id)[1]
        if d > hi:
            _warn_projection(calendar_id, hi, d)
        return _projected_bounds(calendar_id, d)
    if not cal.is_session(iso_date):
        return None

    def _ms(ts) -> int | None:
        if ts is None or pd.isna(ts):
            return None
        return int(ts.timestamp() * 1000)

    open_ms = _ms(cal.session_open(iso_date))
    close_ms = _ms(cal.session_close(iso_date))
    if open_ms is None or close_ms is None:
        return None
    # A venue without a break answers NaT, not an error; NotSessionError is the
    # one error these lookups declare, and is_session above already ruled it out.
    try:
        break_start = _ms(cal.session_break_start(iso_date))
        break_end = _ms(cal.session_break_end(iso_date))
    except NotSessionError:
        break_start = break_end = None
    return (open_ms, close_ms, break_start, break_end)


class _Day(NamedTuple):
    """One session's instants, Unix ms; built once per (calendar, date)."""

    bounds: tuple[int, int, int | None, int | None] | None
    extended: tuple[int, int] | None  # (pre-market open, after-hours close)
    overnight: tuple[int, int] | None  # (overnight open, pre-market open)
    first_phase: int | None  # the earliest phase's start, else the open
    last_phase: int | None  # the latest phase's end, else the close


_NO_DAY = _Day(None, None, None, None, None)


@lru_cache(maxsize=16384)
def _day(calendar_id: str, d: date) -> _Day:
    """Memoized like ``_session_bounds``: phase lookups run on every request,
    and each instant here is a zone conversion."""
    bounds = _session_bounds(calendar_id, d.isoformat())
    if bounds is None:
        return _NO_DAY
    hours = _EXTENDED_HOURS.get(calendar_id)
    if hours is None:
        return _Day(bounds, None, None, bounds[0], bounds[1])
    tz = _zone(_xcals(calendar_id))

    def ms(day: date, t: time) -> int:
        return int(datetime.combine(day, t, tzinfo=tz).timestamp() * 1000)

    pre_open, post_close, full_close = hours
    # After-hours runs as long past an early close as past a full day's.
    post_ms = min(ms(d, post_close), bounds[1] + ms(d, post_close) - ms(d, full_close))
    extended = (ms(d, pre_open), post_ms)
    overnight = None
    night = _OVERNIGHT_HOURS.get(calendar_id)
    if night is not None and d >= night[1]:
        overnight = (ms(d - timedelta(days=1), night[0]), extended[0])
    first = overnight[0] if overnight is not None else extended[0]
    return _Day(bounds, extended, overnight, first, post_ms)


def session_bounds(
    calendar_id: str, iso_date: str
) -> tuple[int, int, int | None, int | None] | None:
    """(open_ms, close_ms, break_start_ms, break_end_ms) for a session, or None.

    Past ``calendar_range`` the session is projected, not published.
    """
    d = _placeable(date.fromisoformat(iso_date))
    handrolled = _HAND_ROLLED.get(calendar_id)
    if handrolled is None:
        return _session_bounds(calendar_id, iso_date)
    open_ms, close_ms = handrolled.session_open_ms(d), handrolled.session_close_ms(d)
    return None if open_ms is None or close_ms is None else (open_ms, close_ms, None, None)


@lru_cache(maxsize=32)
def calendar_range(calendar_id: str) -> tuple[date, date]:
    """First and last session the published calendar covers.

    Published means listed by exchange_calendars, or announced since
    (``_ANNOUNCED_CLOSURES``). Past the last one every answer here is
    projected: each weekday is a session at the venue's latest regular hours,
    with no holidays. A day in this range is a verified session or a verified
    holiday; a day past it is a best guess, which is what a caller that reports
    "holidays unverified" checks against. Before the first one there is no
    session at all. A hand-rolled regime is a rule with no list to run out, so
    it covers every day a calendar can place.
    """
    if calendar_id in _HAND_ROLLED:
        return date.min, _LAST_PLACEABLE_DAY
    cal = _xcals(calendar_id)
    last = cal.last_session.date()
    announced = _ANNOUNCED_CLOSURES.get(calendar_id)
    if announced is not None and announced[0] > last:
        last = max(
            (d for d in _days(last + timedelta(days=1), announced[0])
             if _is_projected_session(calendar_id, d)),
            default=last,
        )
    return cal.first_session.date(), last


def sessions_between(calendar_id: str, first: date, last: date) -> tuple[date, ...]:
    """Every session in ``[first, last]``, projected past ``calendar_range`` like every other answer.

    A window anchored on a projected ``latest_trading_date`` must still end on
    that day; clamping here would hand such a caller an empty or short window
    while ``is_trading_day`` calls the same days sessions. The projected tail
    is weekday arithmetic rather than a walk through the session cache, so a
    far end costs one pass and evicts no hot session.
    """
    _placeable(first)
    _placeable(last)
    handrolled = _HAND_ROLLED.get(calendar_id)
    if handrolled is not None:
        return tuple(d for d in _days(first, last) if handrolled.is_trading_day(d))
    lo, hi = calendar_range(calendar_id)
    first = max(first, lo)
    if last < first:
        return ()
    cal = _xcals(calendar_id)
    listed = cal.last_session.date()
    published: tuple[date, ...] = ()
    if first <= listed:
        published = tuple(
            ts.date()
            for ts in cal.sessions_in_range(first.isoformat(), min(last, listed).isoformat())
        )
    tail = max(first, listed + timedelta(days=1))
    if tail > last:
        return published
    if last > hi:
        _warn_projection(calendar_id, hi, max(tail, hi + timedelta(days=1)))
    weekmask, closed = _projected_rule(calendar_id)
    return published + tuple(
        d for d in _days(tail, last) if weekmask[d.weekday()] == "1" and d not in closed
    )


class XcalsCalendar:
    """MarketCalendar backed by an ``exchange_calendars`` calendar."""

    def __init__(self, calendar_id: str) -> None:
        self.calendar_id = calendar_id
        futures = FUTURES_HOURS.get(calendar_id)
        # Built either way: a runtime without exchange_calendars fails here,
        # where every caller falls back.
        built = _xcals(calendar_id)
        self.tz = ZoneInfo(FUTURES_TZ) if futures else _zone(built)
        # A session that starts the evening before its date (CME Globex by its
        # open_offset, the US overnight session) is already running on the
        # eve, so the next day's session counts too.
        self._starts_on_eve = (
            futures.open < 0 if futures
            else built.open_offset < 0 or calendar_id in _OVERNIGHT_HOURS
        )

    def _bounds(self, d: date) -> tuple[int, int, int | None, int | None] | None:
        return _day(self.calendar_id, d).bounds

    def extended_bounds_ms(self, d: date) -> tuple[int, int] | None:
        """(pre-market open, after-hours close) of session *d*, or None.

        None when *d* is not a session or the venue has no extended hours.
        """
        return _day(self.calendar_id, d).extended

    def overnight_bounds_ms(self, d: date) -> tuple[int, int] | None:
        """(overnight open, pre-market open) of session *d*, or None.

        The open is on the evening before *d*, whatever that day is: a Sunday
        for a Monday session, a holiday for the session after it. None when
        *d* is not a session, the venue has no overnight session, or *d* is
        before the venue's first one.
        """
        return _day(self.calendar_id, d).overnight

    def _first_phase_ms(self, d: date) -> int | None:
        """Start of session *d*'s earliest phase (overnight, pre-market, else the open)."""
        return _day(self.calendar_id, d).first_phase

    def trade_date_of(self, ms: int) -> date:
        """The local date, or the next one from that session's overnight open.

        A session that opens on the eve by its own hours (CME Globex, by
        ``open_offset``) is not an overnight session here and keeps the local
        date, the convention its providers' bars and windows follow, so a
        Globex evening bar is filed under the day it printed on.
        """
        local = datetime.fromtimestamp(ms / 1000, tz=self.tz).date()
        nxt = local + timedelta(days=1)
        overnight = _day(self.calendar_id, nxt).overnight
        if overnight is not None and overnight[0] <= ms:
            return nxt
        return local

    def trade_date_start_ms(self, d: date) -> int:
        overnight = _day(self.calendar_id, d).overnight
        if overnight is not None:
            return overnight[0]
        return int(datetime.combine(d, time(0, 0), tzinfo=self.tz).timestamp() * 1000)

    def is_trading_day(self, d: date) -> bool:
        return self._bounds(d) is not None

    def _days_from(self, d: date, step: int = 1):
        for i in range(_WALK_DAYS):
            yield d + timedelta(days=i * step)

    def _session_day(self, at: datetime, ms: int) -> tuple[date, _Day]:
        """The local date of *at*, or the next day once its session has started
        on this evening, with that day's instants."""
        today = at.astimezone(self.tz).date()
        day = _day(self.calendar_id, today)
        # No session starts before the one before it ends, so while today's
        # runs the next one has not started.
        if self._starts_on_eve and (day.last_phase is None or ms >= day.last_phase):
            nxt = today + timedelta(days=1)
            following = _day(self.calendar_id, nxt)
            if following.first_phase is not None and following.first_phase <= ms:
                return nxt, following
        return today, day

    def _session_date(self, at: datetime, ms: int) -> date:
        return self._session_day(at, ms)[0]

    def phase_at(self, at: datetime) -> MarketPhase:
        at = _aware(at)
        ms = int(at.timestamp() * 1000)
        day = self._session_day(at, ms)[1]
        if day.bounds is None:
            return MarketPhase.CLOSED
        open_ms, close_ms, break_start, break_end = day.bounds
        if break_start is not None and break_end is not None and break_start <= ms < break_end:
            return MarketPhase.LUNCH
        if open_ms <= ms < close_ms:
            return MarketPhase.REGULAR
        if day.extended is not None:
            pre_ms, post_ms = day.extended
            if pre_ms <= ms < open_ms:
                return MarketPhase.PRE
            if close_ms <= ms < post_ms:
                return MarketPhase.POST
        overnight = day.overnight
        if overnight is not None and overnight[0] <= ms < overnight[1]:
            return MarketPhase.OVERNIGHT
        return MarketPhase.CLOSED

    def _phase_edges_ms(self, d: date) -> list[int]:
        """Every phase-transition instant of session *d*, ascending ([] if no session)."""
        bounds = self._bounds(d)
        if bounds is None:
            return []
        open_ms, close_ms, break_start, break_end = bounds
        edges = [open_ms, close_ms]
        if break_start is not None and break_end is not None:
            edges += [break_start, break_end]
        extended = self.extended_bounds_ms(d)
        if extended is not None:
            edges += list(extended)
        overnight = self.overnight_bounds_ms(d)
        if overnight is not None:
            edges.append(overnight[0])  # it ends at the pre-market open, an edge already
        return sorted(edges)

    def next_phase_change_ms(self, at: datetime) -> int | None:
        at = _aware(at)
        ms = int(at.timestamp() * 1000)
        for d in self._days_from(at.astimezone(self.tz).date()):
            for edge in self._phase_edges_ms(d):
                if edge > ms:
                    return edge
        return None

    def previous_session(self, d: date) -> date:
        for candidate in self._days_from(d - timedelta(days=1), -1):
            if self.is_trading_day(candidate):
                return candidate
        # A published calendar never goes this long without a session; only a
        # day at or before the history floor gets here, and has none to name.
        raise ValueError(f"No {self.calendar_id} session before {d} in calendar range")

    def latest_trading_date(self, at: datetime) -> date:
        at = _aware(at)
        ms = int(at.timestamp() * 1000)
        today, day = self._session_day(at, ms)
        if day.first_phase is not None and ms >= day.first_phase:
            return today
        return self.previous_session(today)

    def expected_latest_daily_date(self, at: datetime) -> date:
        at = _aware(at)
        ms = int(at.timestamp() * 1000)
        today = at.astimezone(self.tz).date()
        open_ms = self.session_open_ms(today)
        if open_ms is not None and open_ms <= ms:
            return today
        return self.previous_session(today)

    def seconds_until_next_open(self, at: datetime) -> int:
        at = _aware(at)
        if self.phase_at(at) != MarketPhase.CLOSED:
            return 0
        ms = int(at.timestamp() * 1000)
        for d in self._days_from(at.astimezone(self.tz).date()):
            day_start = self._first_phase_ms(d)
            if day_start is not None and day_start > ms:
                return (day_start - ms) // 1000
        return NEXT_OPEN_FALLBACK_S

    def next_session_open_ms(self, at: datetime) -> int | None:
        at = _aware(at)
        ms = int(at.timestamp() * 1000)
        # The session's own date, not the local one: an overnight session is
        # running on the evening before its date.
        today = self._session_date(at, ms)
        if self.phase_at(at) != MarketPhase.CLOSED:
            today += timedelta(days=1)
        for d in self._days_from(today):
            open_ms = self.session_open_ms(d)
            if open_ms is not None and open_ms > ms:
                return open_ms
        return None

    def session_open_ms(self, d: date) -> int | None:
        bounds = self._bounds(d)
        return bounds[0] if bounds else None

    def session_close_ms(self, d: date) -> int | None:
        bounds = self._bounds(d)
        return bounds[1] if bounds else None


# ---------------------------------------------------------------------------
# Hand-rolled regimes
# ---------------------------------------------------------------------------

def _utc_trade_date(ms: int) -> date:
    return datetime.fromtimestamp(ms / 1000, tz=_UTC).date()


def _utc_midnight_ms(d: date) -> int:
    return int(datetime.combine(d, time(0, 0), tzinfo=_UTC).timestamp() * 1000)


class Always24x7:
    """Crypto: always regular session; the trading date is the UTC date."""

    calendar_id = ALWAYS_24_7
    tz = ZoneInfo("UTC")

    def phase_at(self, at: datetime) -> MarketPhase:
        return MarketPhase.REGULAR

    def next_phase_change_ms(self, at: datetime) -> int | None:
        return None  # always open, so the phase never changes

    def is_trading_day(self, d: date) -> bool:
        return True

    def latest_trading_date(self, at: datetime) -> date:
        return _aware(at).astimezone(_UTC).date()

    def expected_latest_daily_date(self, at: datetime) -> date:
        return _aware(at).astimezone(_UTC).date()

    def seconds_until_next_open(self, at: datetime) -> int:
        return 0

    def next_session_open_ms(self, at: datetime) -> int | None:
        return self.session_open_ms(_aware(at).astimezone(_UTC).date() + timedelta(days=1))

    def previous_session(self, d: date) -> date:
        return d - timedelta(days=1)

    def session_open_ms(self, d: date) -> int | None:
        return int(datetime.combine(d, time(0, 0), tzinfo=_UTC).timestamp() * 1000)

    def session_close_ms(self, d: date) -> int | None:
        return int(datetime.combine(d + timedelta(days=1), time(0, 0), tzinfo=_UTC).timestamp() * 1000)

    def overnight_bounds_ms(self, d: date) -> tuple[int, int] | None:
        return None

    def trade_date_of(self, ms: int) -> date:
        return _utc_trade_date(ms)

    def trade_date_start_ms(self, d: date) -> int:
        return _utc_midnight_ms(d)


class Weekdays24x5:
    """FX: continuous from Monday 00:00 to Saturday 00:00 UTC.

    UTC days approximate the market, which trades from about 17:00 New York on
    Sunday to 17:00 New York on Friday: ``phase_at`` reads CLOSED on Sunday
    evening UTC and REGULAR late on Friday UTC. They are kept because a session
    here is one trade date of the vendors' daily FX bars, stamped 00:00 UTC.
    """

    calendar_id = WEEKDAYS_24_5
    tz = ZoneInfo("UTC")

    def phase_at(self, at: datetime) -> MarketPhase:
        d = _aware(at).astimezone(_UTC)
        return MarketPhase.REGULAR if d.weekday() < 5 else MarketPhase.CLOSED

    def next_phase_change_ms(self, at: datetime) -> int | None:
        d = _aware(at).astimezone(_UTC)
        # Weekday → the Saturday 00:00 close; weekend → the Monday 00:00 open.
        days_ahead = (5 if d.weekday() < 5 else 7) - d.weekday()
        edge = datetime.combine(d.date() + timedelta(days=days_ahead), time(0, 0), tzinfo=_UTC)
        return int(edge.timestamp() * 1000)

    def is_trading_day(self, d: date) -> bool:
        return d.weekday() < 5

    def latest_trading_date(self, at: datetime) -> date:
        d = _aware(at).astimezone(_UTC).date()
        return d if self.is_trading_day(d) else self.previous_session(d)

    def expected_latest_daily_date(self, at: datetime) -> date:
        return self.latest_trading_date(at)

    def seconds_until_next_open(self, at: datetime) -> int:
        d = _aware(at).astimezone(_UTC)
        if d.weekday() < 5:
            return 0
        days_ahead = 7 - d.weekday()
        next_open = datetime.combine(
            d.date() + timedelta(days=days_ahead), time(0, 0), tzinfo=_UTC
        )
        return max(0, int((next_open - d).total_seconds()))

    def next_session_open_ms(self, at: datetime) -> int | None:
        d = _aware(at).astimezone(_UTC).date() + timedelta(days=1)
        while not self.is_trading_day(d):
            d += timedelta(days=1)
        return self.session_open_ms(d)

    def previous_session(self, d: date) -> date:
        d -= timedelta(days=1)
        while not self.is_trading_day(d):
            d -= timedelta(days=1)
        return d

    def session_open_ms(self, d: date) -> int | None:
        if d.weekday() >= 5:
            return None
        return int(datetime.combine(d, time(0, 0), tzinfo=_UTC).timestamp() * 1000)

    def session_close_ms(self, d: date) -> int | None:
        if d.weekday() >= 5:
            return None
        return int(datetime.combine(d + timedelta(days=1), time(0, 0), tzinfo=_UTC).timestamp() * 1000)

    def overnight_bounds_ms(self, d: date) -> tuple[int, int] | None:
        return None

    def trade_date_of(self, ms: int) -> date:
        return _utc_trade_date(ms)

    def trade_date_start_ms(self, d: date) -> int:
        return _utc_midnight_ms(d)


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------

_HAND_ROLLED: dict[str, MarketCalendar] = {
    ALWAYS_24_7: Always24x7(),
    WEEKDAYS_24_5: Weekdays24x5(),
}


@lru_cache(maxsize=64)
def _xcals_calendar(calendar_id: str) -> XcalsCalendar:
    return XcalsCalendar(calendar_id)


def get_calendar(calendar_id: str) -> MarketCalendar:
    """Resolve a calendar id (from InstrumentRef.calendar_id) to an instance.

    Raises ValueError for any id outside ``default_calendar_ids()``.
    """
    handrolled = _HAND_ROLLED.get(calendar_id)
    if handrolled is not None:
        return handrolled
    return _xcals_calendar(calendar_id)


def default_calendar_ids() -> tuple[str, ...]:
    """Every calendar id reachable from the built-in MIC table and the futures hours."""
    ids = {info.calendar_id for info in _MICS.values()}
    return tuple(sorted(ids)) + tuple(FUTURES_HOURS) + (ALWAYS_24_7, WEEKDAYS_24_5)


def prebuild_calendars(calendar_ids: tuple[str, ...] | None = None) -> int:
    """Eagerly build calendar instances (call once at startup). Returns count.

    Only None means every default calendar; an empty tuple builds none.
    """
    built = 0
    for cal_id in default_calendar_ids() if calendar_ids is None else calendar_ids:
        try:
            get_calendar(cal_id)
            built += 1
        except Exception:
            logger.warning("calendar.prebuild.failed | calendar_id=%s", cal_id, exc_info=True)
    return built
