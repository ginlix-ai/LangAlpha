"""Shared OHLCV bar normalization.

Single source of truth for converting the canonical
``{time, open, high, low, close, volume}`` shape to display format with
exchange-local timestamps.

Also holds the legacy-path minor-unit scale helpers: providers that quote a
venue in a currency's minor unit (XLON equities quote GBX/pence) shift
price-like fields by ``minor_unit_places`` on the legacy bar/snapshot path so
the wire values are major units. The protocol path applies the same rule
independently inside each provider's ``normalize_series`` — the two never
chain, so conversion happens exactly once per path.
"""

from __future__ import annotations

import calendar
import math
import numbers
from collections.abc import Callable, Mapping
from datetime import date, datetime, time, timedelta, timezone
import re
from typing import Any, NamedTuple
from zoneinfo import ZoneInfo

from market_protocol import (
    InstrumentRef,
    Series,
    market_home,
    to_canonical,
    to_major_units,
)
from market_protocol import build_series as _build_series
from market_protocol.calendars import get_calendar
from market_protocol.enums import AssetClass, FeedScope, PriceTreatment, Tier
from market_protocol.futures import FUTURES_HOURS
from market_protocol.symbology import FUTURES_MIC, MINOR_UNIT_PLACES, UNKNOWN_MIC

# Snapshot fields whose values carry a price and therefore scale with the
# quote's minor-currency unit. change_percent (and pre/post percents) are
# ratios — scale-invariant; volume is a share count — never scaled.
_SNAPSHOT_PRICE_FIELDS = (
    "price", "change", "previous_close", "open", "high", "low",
)

# Screener row fields quoted in the listing's quote unit; marketCap is already
# in the major unit (a London cap is in pounds beside a price in pence).
_SCREEN_PRICE_FIELDS = ("price", "lastAnnualDividend")

# Realtime-quote row fields that carry a price. changePercentage is a ratio,
# volume and sharesOutstanding are counts, marketCap is already in the major
# unit, and eps is per share in the reporting currency, so none of them scale.
_QUOTE_PRICE_FIELDS = (
    "price", "change", "previousClose", "open", "dayHigh", "dayLow",
    "yearHigh", "yearLow", "priceAvg50", "priceAvg200",
)


def finite_number(value: Any) -> float | None:
    """*value* as a float when it is a finite number, else None.

    A vendor's row can hold one field null while others carry data, so a
    number read off a row is checked before anything compares it. JSON reads
    ``1e999`` as infinity, Python's parser takes ``NaN``, and an integer too
    long for a float raises.
    """
    if isinstance(value, bool) or not isinstance(value, numbers.Real):
        return None
    try:
        value = float(value)
    except OverflowError:
        return None
    return value if math.isfinite(value) else None


def positive_number(value: Any) -> float | None:
    """:func:`finite_number`, when it is above zero."""
    number = finite_number(value)
    return number if number is not None and number > 0 else None


class _Declared(NamedTuple):
    treatment: PriceTreatment
    tier: Tier  # bars
    quote_tier: Tier  # snapshots


# What each publisher's feed declares, ONE source of truth: the cache header
# builder, every boundary and the snapshot stamp resolve it through
# ``series_lineage`` / ``snapshot_tier``, so no layer re-mirrors these. A bar
# series that states its own lineage (a protocol header) knows it better than
# this table; the table labels only what a series leaves unsaid.
_DECLARED: dict[str, _Declared] = {
    "langalpha-data": _Declared(PriceTreatment.SPLIT_ADJUSTED, Tier.REALTIME, Tier.REALTIME),
    "fmp": _Declared(PriceTreatment.SPLIT_ADJUSTED, Tier.REALTIME, Tier.REALTIME),
    "yfinance": _Declared(PriceTreatment.SPLIT_ADJUSTED, Tier.DELAYED_15M, Tier.DELAYED_15M),
    # CN daily is qfq (前复权): raw `daily` scaled by adj_factor/latest_factor,
    # so the series is dividend/split continuous. Minute path is near-realtime
    # (rt_min); the bar tier is the conservative floor across both. Its
    # ``rt_k`` quote is a realtime print.
    "tushare": _Declared(PriceTreatment.DIVIDEND_ADJUSTED, Tier.DELAYED_15M, Tier.REALTIME),
}

# An unknown/absent publisher: bars keep the legacy hardcoded header fallback;
# a quote reads delayed, since a wrong "realtime" is the one label the header
# must never show.
_UNDECLARED = _Declared(PriceTreatment.SPLIT_ADJUSTED, Tier.REALTIME, Tier.DELAYED_15M)

# Publishers realtime only on the US consolidated tape and 15 minutes delayed on
# every other venue, bars and quotes alike. Futures are not held to that delay:
# FMP's run from seconds behind (crude) to ten minutes (gold), so the measured
# lag says it and no fixed delay would be true.
_REALTIME_ON_US_TAPE_ONLY = frozenset({"fmp"})

# Publishers whose intraday bars cover only the regular session: FMP's
# ``historical-chart`` without ``extended`` and yfinance's history without
# ``prepost``. LangAlpha Data's aggregates carry overnight, pre-market and
# after-hours bars.
_REGULAR_SESSION_BARS = frozenset({"fmp", "yfinance"})

# Venues are keyed by :func:`declared_venue`: XNYS for the US tape, XSHG for
# all three CN exchanges. FMP's CN bars are the exchange's unadjusted prints:
# measured on 600519.SH across the June 2024 dividend, FMP's daily closes equal
# Tushare's raw ``daily``, not its qfq series.
_US_TAPE = market_home("us")[0]
_CN_CALENDAR = market_home("cn")[0]

# An index or a pair has no corporate action to adjust for.
NO_CORPORATE_ACTIONS = frozenset({AssetClass.INDEX, AssetClass.CRYPTO, AssetClass.FX})


def adjusts_nothing(asset_class: AssetClass | None, venue: str | None) -> bool:
    """Whether an instrument has no corporate action to adjust for: an index,
    a pair, or anything on CME Globex (a future, a commodity). *venue* is a
    :func:`declared_venue`."""
    return asset_class in NO_CORPORATE_ACTIONS or venue == FUTURES_MIC


def route_ref(symbol: str, is_index: bool) -> InstrumentRef | None:
    """The instrument a chain request names, or None when the protocol cannot read it.

    Index symbols travel caret-free through the chain, so the endpoint's idea
    of the symbol rides as a hint; the protocol still overrules it on the asset
    class, so a CN ETF asked for through an equity endpoint is a fund.
    """
    try:
        return to_canonical(symbol, asset_class=AssetClass.INDEX if is_index else AssetClass.EQUITY)
    except ValueError:
        return None


def declared_venue(ref: InstrumentRef | None) -> str | None:
    """The venue key a declaration ranks *ref* on; None for no instrument.

    A listing on a venue the protocol does not know takes XNYS as its default
    home, which would read as the US tape and earn a US-only realtime grant.
    It keys as the unknown venue instead. A commodity code (``GCUSD``) is keyed
    as a New York listing but trades futures hours, so it ranks as a future.
    """
    if ref is None:
        return None
    if ref.calendar_id in FUTURES_HOURS:
        return FUTURES_MIC
    if ref.mic == UNKNOWN_MIC:
        return UNKNOWN_MIC
    return ref.calendar_id


def is_future(ref: InstrumentRef | None) -> bool:
    """Whether *ref* trades as a future, a commodity code keyed in New York included."""
    return declared_venue(ref) == FUTURES_MIC


def listing_currency(ref: InstrumentRef | None) -> str | None:
    """The ISO currency *ref* lists in; None for no instrument or a venue the
    protocol does not know, which resolves to a USD default, not its currency."""
    if ref is None or declared_venue(ref) == UNKNOWN_MIC:
        return None
    return ref.price_currency


def _declared(publisher: str | None, venue: str | None) -> _Declared:
    declared = _DECLARED.get(publisher or "", _UNDECLARED)
    if publisher in _REALTIME_ON_US_TAPE_ONLY and venue and venue not in (_US_TAPE, FUTURES_MIC):
        return declared._replace(tier=Tier.DELAYED_15M, quote_tier=Tier.DELAYED_15M)
    return declared


def bars_regular_only(publisher: str | None) -> bool:
    """Whether *publisher*'s intraday bars stop at the regular session's edges."""
    return publisher in _REGULAR_SESSION_BARS


def snapshot_tier(
    publisher: str | None, venue: str | None = None, asset_class: AssetClass | None = None
) -> Tier:
    """Freshness of *publisher*'s quote on *venue* (a :func:`declared_venue`; None = publisher-wide)."""
    if _delayed_index_feed(publisher, asset_class):
        return Tier.DELAYED_15M
    return _declared(publisher, venue).quote_tier


def _delayed_index_feed(publisher: str | None, asset_class: AssetClass | None) -> bool:
    """LangAlpha Data's index feed, bars and quotes alike, is the 15-minute delayed one
    (the live index stream is delayed-only too)."""
    return publisher == "langalpha-data" and asset_class is AssetClass.INDEX


def publisher_lineage(
    publisher: str | None,
    asset_class: AssetClass | None = None,
    venue: str | None = None,
) -> tuple[PriceTreatment, Tier]:
    """(price_treatment, tier) declared for *publisher*'s bars; conservative default.

    The per-class rule behind :func:`series_lineage`, kept for a caller that
    knows an asset class but has no instrument (the data probe declaring a
    whole routing cell). Tushare's qfq join exists only for equities
    (``adj_factor``), and an index, a pair or a futures contract is unadjusted
    from every publisher. *venue* is a :func:`declared_venue`; None keeps the
    publisher-wide declaration.
    """
    treatment, tier, _ = _declared(publisher, venue)
    if adjusts_nothing(asset_class, venue) or (
        publisher == "tushare" and asset_class is AssetClass.FUND
    ):
        treatment = PriceTreatment.RAW
    elif publisher == "fmp" and venue == _CN_CALENDAR:
        treatment = PriceTreatment.RAW
    if _delayed_index_feed(publisher, asset_class):
        # Declared realtime, a daily series would settle at 16:05 ET on a
        # pre-close value and be held until the next open.
        tier = Tier.DELAYED_15M
    return treatment, tier


class StatedLineage(NamedTuple):
    """What a series' own header says it is; None where it says nothing."""

    treatment: PriceTreatment | None = None
    tier: Tier | None = None
    feed_scope: FeedScope | None = None
    # Who published the series, where a source carries several publishers'
    # series under one chain name: the publisher's rules (its sessions, its
    # delayed feeds) and its credit go by it, not by the chain name.
    publisher: str | None = None

    def filled_from(self, rest: StatedLineage | None) -> StatedLineage:
        """This statement, with what it leaves unsaid taken from *rest*."""
        if rest is None:
            return self
        return StatedLineage(*(said or other for said, other in zip(self, rest)))


def publisher_of(source: str | None, stated: StatedLineage | None) -> str | None:
    """Who published a series *source* served: what it stated, else *source*."""
    return (stated.publisher if stated is not None else None) or source


def _member(enum: type, field: str, value: Any) -> Any:
    if value is None:
        return None
    try:
        return enum(value)
    except ValueError:
        raise ValueError(f"series header states an unknown {field}: {value!r}") from None


_PUBLISHER_NAME = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")


def stated_lineage(header: Mapping[str, Any] | None) -> StatedLineage | None:
    """The lineage *header* (a protocol series header) states; None when it
    states none. An absent or null field is unsaid; a value the protocol does
    not know raises, since filling it from a table could read a series as
    fresher or differently adjusted than it says it is."""
    if not isinstance(header, Mapping):
        return None
    publisher = header.get("publisher")
    # A name reaches labels, headers and agent-facing text, so only a plain
    # token is one.
    if publisher is not None and not (isinstance(publisher, str) and _PUBLISHER_NAME.fullmatch(publisher)):
        raise ValueError(f"series header states an unknown publisher: {publisher!r}")
    stated = StatedLineage(
        _member(PriceTreatment, "price_treatment", header.get("price_treatment")),
        _member(Tier, "tier", header.get("tier")),
        _member(FeedScope, "feed_scope", header.get("feed_scope")),
        publisher,
    )
    return stated if any(stated) else None


def series_lineage(
    publisher: str | None,
    ref: InstrumentRef | None,
    stated: StatedLineage | None = None,
) -> tuple[PriceTreatment, Tier]:
    """(price_treatment, tier) of *publisher*'s series for *ref*.

    Lineage is per series, not per publisher: what the series *stated* about
    itself wins, and the publisher's declaration fills only what it left
    unsaid. None (an unresolvable symbol) keeps the publisher-wide declaration.
    """
    publisher = publisher_of(publisher, stated)
    if ref is None:
        treatment, tier = publisher_lineage(publisher)
    else:
        treatment, tier = publisher_lineage(publisher, ref.asset_class, declared_venue(ref))
    if stated is not None:
        filled = stated.filled_from(StatedLineage(treatment, tier))
        treatment, tier = filled.treatment, filled.tier
    return treatment, tier


class SeriesBasis(NamedTuple):
    """Who served a series, what it stated, and the lineage those resolve to.

    Every lineage decision on a stored series (does a fetch continue it, does
    its revision move, does its pin) compares two of these.
    """

    source: str | None
    stated: StatedLineage | None
    treatment: PriceTreatment
    tier: Tier

    @classmethod
    def of(
        cls, source: str | None, ref: InstrumentRef | None, stated: StatedLineage | None = None,
    ) -> SeriesBasis:
        return cls(source, stated, *series_lineage(source, ref, stated))

    @property
    def publisher(self) -> str | None:
        """Who published the series: what it stated, else the chain entry
        (*source*) that served it."""
        return publisher_of(self.source, self.stated)

    @property
    def feed_scope(self) -> FeedScope:
        """The scope the series stated; a series stating none is composite."""
        return (self.stated.feed_scope if self.stated is not None else None) or FeedScope.COMPOSITE

    def prices_like(self, held: SeriesBasis) -> bool:
        """Whether bars on this basis compare price for price with bars on
        *held*: the same resolved treatment and feed scope (one venue's
        trades are not the consolidated tape's). Each is what the series
        stated, else what its publisher declares; a scope left unsaid is the
        consolidated tape's."""
        return self.treatment == held.treatment and self.feed_scope == held.feed_scope

    def compares(self, held: SeriesBasis) -> bool:
        """Whether a series on this basis and one on *held* are one series'
        bars: one publisher's, comparing price for price (:meth:`prices_like`).
        What decides whether a stored series is replaced under a new
        generation."""
        return self.publisher == held.publisher and self.prices_like(held)

    def ends_live(self, held: SeriesBasis) -> bool:
        """Whether this end-of-day basis takes over a live series on *held*."""
        return self.tier is Tier.EOD and held.tier is not Tier.EOD

    def continues(self, held: SeriesBasis) -> bool:
        """Whether a series on this basis continues one on *held*: bars that
        compare (:meth:`compares`), and no end-of-day series taking over a
        live one, whose forming bars it would keep as final."""
        return self.compares(held) and not self.ends_live(held)

    def changes_from(self, held: SeriesBasis) -> str:
        """What this basis states otherwise than *held*, for a log line."""
        return ", ".join(
            f"{name} {mine}, cached {theirs}"
            for name, mine, theirs in (
                ("publisher", self.publisher, held.publisher),
                ("treatment", self.treatment, held.treatment), ("tier", self.tier, held.tier),
                ("feed scope", self.feed_scope, held.feed_scope),
            )
            if mine != theirs
        )


# Widths of the intraday intervals, by their legacy spelling and yfinance's
# native 2m and 90m.
_INTRADAY_SECONDS = {
    "1s": 1, "1min": 60, "2m": 120, "5min": 300, "15min": 900, "30min": 1800,
    "1hour": 3600, "90m": 5400, "4hour": 14400,
}

# How far behind the venue a series of each tier runs.
_TIER_LAG_S = {Tier.DELAYED_15M: 900}

# Each venue's regular weekday close (exchange_calendars 4.13.2), and the
# after-hours close where it has one, for a runtime without exchange_calendars.
# Half days and holidays are not modelled. Globex closes in Chicago whatever
# zone a ref's labels use (a commodity's are New York's).
_REGULAR_CLOSE = {
    "XAMS": time(17, 30), "XASX": time(16), "XBOM": time(15, 30), "XETR": time(17, 30),
    "XHKG": time(16), "XKRX": time(15, 30), "XLON": time(16, 30), "XMAD": time(17, 30),
    "XMIL": time(17, 30), "XNYS": time(16), "XPAR": time(17, 30), "XSES": time(17),
    "XSHG": time(15), "XSWX": time(17, 30), "XTAI": time(13, 30), "XTKS": time(15, 30),
    "XTSE": time(16),
    FUTURES_MIC: time(16, tzinfo=ZoneInfo("America/Chicago")),
}
_EXTENDED_CLOSE = {"XNYS": time(20)}


def _period_last_day(first: date, interval: str) -> date:
    """The last calendar day a bar opening on *first* covers."""
    if interval in ("1week", "5d"):
        return first + timedelta(days=6)
    months = {"1month": 1, "3mo": 3}.get(interval)
    if months:
        year, month = divmod(first.month - 1 + months - 1, 12)
        year += first.year
        return date(year, month + 1, calendar.monthrange(year, month + 1)[1])
    return first


def _session_end_ms(cal: Any, day: date, regular_only: bool) -> int | None:
    """When session *day*'s bars stop changing: the after-hours close where the
    venue has one and the series takes it, else the close; None when *day* has
    no session."""
    extended = None if regular_only else getattr(cal, "extended_bounds_ms", None)
    hours = extended(day) if extended else None
    return hours[1] if hours else cal.session_close_ms(day)


def _fixed_session_end_ms(ref: InstrumentRef, day: date, regular_only: bool) -> int | None:
    """:func:`_session_end_ms` from the venue's fixed weekday hours; None on a
    weekend or for a venue without them."""
    if ref.calendar_id in FUTURES_HOURS and day.weekday() < 5:
        close = FUTURES_HOURS[ref.calendar_id].on(day, after_holiday=False).close
        midnight = datetime.combine(day, time(0))
        return int((midnight + timedelta(minutes=close)).replace(tzinfo=ZoneInfo(ref.tz)).timestamp() * 1000)
    close = None if regular_only else _EXTENDED_CLOSE.get(ref.calendar_id)
    close = close or _REGULAR_CLOSE.get(ref.calendar_id)
    if close is None or day.weekday() >= 5:
        return None
    return int(datetime.combine(day, close, close.tzinfo or ZoneInfo(ref.tz)).timestamp() * 1000)


def bar_in_progress(
    label: str | None,
    ref: InstrumentRef | None,
    interval: str,
    now: datetime | None = None,
    *,
    tier: Tier | None = None,
    regular_only: bool = False,
) -> bool:
    """Whether the bar labelled *label* is still forming at *now*.

    *label* is the exchange-local date or datetime :func:`normalize_bars`
    writes, and *interval* is canonical (``1min`` ... ``1month``). An intraday bar
    forms until its width or its session runs out, the session being the next
    day's where it opens the evening before (CME Globex); a longer bar until the last
    session it covers ends, after-hours included, since a US daily aggregate
    keeps taking after-hours prints until 20:00 ET. An index, or a
    *regular_only* series, settles at the regular close. A delayed *tier* reaches
    each of those moments its delay late; an end-of-day *tier* holds only
    sessions that have ended, so none of its bars forms. No vendor marks this, so it comes
    from the venue calendar; a runtime without ``exchange_calendars`` takes
    the venue's fixed weekday close instead. At an unknown venue a bar is
    forming while its period reaches the venue's today. A future's realtime
    *tier* is given the same delay, since its bars can run ten minutes late, and
    its daily bar dated Sunday is Monday's session, which opened that evening.
    """
    if not label or ref is None or tier is Tier.EOD:
        return False
    future = is_future(ref)
    if future and tier is Tier.REALTIME:
        tier = Tier.DELAYED_15M
    now = (now or datetime.now(timezone.utc)) - timedelta(seconds=_TIER_LAG_S.get(tier, 0))
    tz = ZoneInfo(ref.tz)
    today = now.astimezone(tz).date()
    seconds = _INTRADAY_SECONDS.get(interval)
    try:
        if seconds is not None:
            opened = datetime.fromisoformat(label).replace(tzinfo=tz)
            if now >= opened + timedelta(seconds=seconds):
                return False
            first, last = opened.date(), opened.date() + timedelta(days=1)
        else:
            first = date.fromisoformat(label[:10])
            if future and interval == "1day" and first.weekday() == 6:
                first += timedelta(days=1)
            last = _period_last_day(first, interval)
    except ValueError:
        return False
    if last < today:
        return False
    if ref.mic == UNKNOWN_MIC:
        return True
    start = first if seconds is not None else max(first, today)
    regular_only = regular_only or ref.asset_class is AssetClass.INDEX
    days = [start + timedelta(days=i) for i in range((last - start).days + 1)]
    try:
        cal = get_calendar(ref.calendar_id)
        ends = [_session_end_ms(cal, day, regular_only) for day in days]
    except (ImportError, ValueError):
        ends = [_fixed_session_end_ms(ref, day, regular_only) for day in days]
    now_ms = int(now.timestamp() * 1000)
    if seconds is not None:
        opened_ms = int(opened.timestamp() * 1000)
        end = next((end for end in ends if end is not None and end > opened_ms), None)
        return end is not None and end > now_ms
    return any(end is not None and end > now_ms for end in ends)


def series_in_progress(
    publisher: str | None,
    ref: InstrumentRef | None,
    label: str | None,
    interval: str,
    stated: StatedLineage | None = None,
) -> bool:
    """:func:`bar_in_progress` for *publisher*'s series of *ref*: late by its
    tier's delay, and ending at the regular close where its bars do."""
    return bar_in_progress(
        label, ref, interval,
        tier=series_lineage(publisher, ref, stated)[1],
        regular_only=bars_regular_only(publisher_of(publisher, stated)),
    )


# FMP's CN intraday bars carry a single print's size on an unpredictable subset
# of bars (6x to 48x below Yahoo's on 600519.SH), and no other source holds
# whole CN minute sessions to read instead.
_CN_INTRADAY_VOLUME_NOTE = (
    "FMP reports a fraction of the real volume on some CN intraday bars; "
    "volume totals and volume-weighted figures understate."
)


def series_labels(
    publisher: str | None,
    ref: InstrumentRef | None,
    interval: str,
    newest: str | None,
    stated: StatedLineage | None = None,
) -> dict[str, str]:
    """Envelope keys for a bar series: its price treatment (as the series
    *stated* it, else as *publisher* declares it for *ref*), ``in_progress``
    naming the newest bar while it still forms, and ``volume_note`` where the
    volume is known to be unreliable."""
    labels = {"price_treatment": series_lineage(publisher, ref, stated)[0].value}
    if series_in_progress(publisher, ref, newest, interval, stated):
        labels["in_progress"] = newest
    if (
        publisher_of(publisher, stated) == "fmp"
        and interval in _INTRADAY_SECONDS
        and ref is not None
        and ref.calendar_id == _CN_CALENDAR
    ):
        labels["volume_note"] = _CN_INTRADAY_VOLUME_NOTE
    return labels


def ref_for_key(instrument_key: str | None) -> InstrumentRef | None:
    """The ref an instrument key names, or None when it does not parse."""
    if not instrument_key:
        return None
    try:
        return to_canonical(instrument_key)
    except ValueError:
        return None


def build_series(
    rows: list[dict[str, Any]],
    *,
    ref: InstrumentRef,
    schema: str,
    publisher: str,
    ts_of: Callable[[dict[str, Any]], int],
) -> Series:
    """Canonical raw-rows to a protocol :class:`Series`, lineage from :func:`series_lineage`.

    The builder itself is the protocol's; this layer only knows which lineage
    each langalpha publisher declares.
    """
    treatment, tier = series_lineage(publisher, ref)
    return _build_series(
        rows, ref=ref, schema=schema, publisher=publisher,
        price_treatment=treatment, tier=tier, ts_of=ts_of,
    )


def minor_unit_places(symbol: str) -> int:
    """Legacy-path decimal places to *symbol*'s major unit: 2 when quoted in GBX (pence).

    Resolved once per fetch from the canonical instrument's ``display_unit``
    (XLON equities quote in pence). Falls back to 0 for anything unresolvable.
    """
    try:
        return MINOR_UNIT_PLACES.get(to_canonical(symbol).display_unit or "", 0)
    except Exception:
        return 0


def scale_price(value: Any, places: int) -> Any:
    """*value* shifted *places* decimal places to major units; None/non-numeric pass through.

    Zero places returns the value untouched (identity, no float cast),
    preserving exact legacy behavior for non-pence instruments.
    """
    if not places or value is None:
        return value
    try:
        return to_major_units(float(value), places)
    except (TypeError, ValueError):
        return value


def scale_snapshot_prices(snap: dict, places: int) -> dict:
    """In-place shift of price-like snapshot fields to major units; percents/volume untouched."""
    if places:
        for field in _SNAPSHOT_PRICE_FIELDS:
            if snap.get(field) is not None:
                snap[field] = scale_price(snap[field], places)
    return snap


def screen_row_units(rows: list[dict]) -> list[dict]:
    """Screener *rows* in major units, each naming its ``currency`` and ``quoteUnit``.

    A source sends each row in the unit its listing quotes in, and names that
    unit when the symbol cannot (``currency`` null when it knows the unit is
    unknown). Otherwise the symbol's venue names it, and a venue the protocol
    does not know names none. A pence row's price and dividend move to pounds.
    """
    out = []
    for row in rows:
        if "currency" in row:
            currency, unit = row["currency"], row.get("quoteUnit") or row["currency"]
        else:
            ref = None
            try:
                ref = to_canonical(str(row.get("symbol") or ""))
            except Exception:
                pass
            currency = listing_currency(ref)
            unit = (ref.display_unit or currency) if currency else None
        places = MINOR_UNIT_PLACES.get(unit or "", 0)
        scaled = {f: scale_price(row[f], places) for f in _SCREEN_PRICE_FIELDS if f in row} if places else {}
        out.append({**row, **scaled, "currency": currency, "quoteUnit": unit if currency else None})
    return out


def scale_quote_prices(rows: list[dict], symbol: str) -> list[dict]:
    """Quote or profile *rows* with their price fields in *symbol*'s major unit.

    FMP and Yahoo quote London listings in pence while the snapshot and bars are
    already scaled to pounds, so a quote field read raw would sit beside them
    100x off. Returns new rows; the input is left as the provider sent it.
    """
    places = minor_unit_places(symbol)
    if not places:
        return rows
    return [
        {**row, **{f: scale_price(row[f], places) for f in _QUOTE_PRICE_FIELDS if f in row}}
        for row in rows
    ]


def change_from(
    price: float, prev_close: Any, ndigits: int | None = None
) -> tuple[float | None, float | None]:
    """``(change, change_percent)`` of *price* against *prev_close*.

    Both None without a previous close. With *ndigits* the percent derives from
    the rounded change, the way a synthesized quote row has always reported it.
    """
    if not prev_close:
        return None, None
    prev = float(prev_close)
    change = price - prev
    if ndigits is None:
        return change, change / prev * 100
    change = round(change, ndigits)
    return change, round(change / prev * 100, ndigits)


def _as_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _field(bar: dict, name: str, short: str) -> Any:
    """*name*, or its one-letter form when *name* is absent; a zero is a value, not a gap."""
    value = bar.get(name)
    return bar.get(short) if value is None else value


def populated(data: Any) -> bool:
    """Whether a provider answer is worth serving; ``{"results": []}`` is a miss.

    The rule a routed source and the CN MCP branches share, so an empty answer
    falls through to the default provider the same way everywhere.
    """
    return any(data.values()) if isinstance(data, dict) else bool(data)


def symbol_timezone(symbol: str) -> ZoneInfo:
    """Exchange-local timezone for a symbol, via the canonical instrument.

    Falls back to ET for anything unresolvable — offset-identical to the old
    region map, but per-venue accurate for European suffixes.
    """
    try:
        return ZoneInfo(to_canonical(symbol).tz)
    except Exception:
        return ZoneInfo("America/New_York")


def symbol_trade_date(symbol: str, ms: int) -> date:
    """The trade date *ms* belongs to on *symbol*'s venue calendar
    (``MarketCalendar.trade_date_of``); the exchange-local date when the
    symbol resolves to none."""
    try:
        cal = get_calendar(to_canonical(symbol).calendar_id)
    except Exception:
        return datetime.fromtimestamp(ms / 1000, tz=symbol_timezone(symbol)).date()
    return cal.trade_date_of(ms)


def bar_date_labeler(symbol: str, *, intraday: bool) -> Callable[[float], str]:
    """How *symbol*'s bar stamps (Unix ms) are labelled, resolved once per series.

    An intraday bar reads as exchange-local time; a daily bar as its trade
    date, which a US bar stamped at the overnight open the evening before is
    not by its local date.
    """
    tz = symbol_timezone(symbol)
    if intraday:
        return lambda ms: datetime.fromtimestamp(ms / 1000, tz=tz).strftime("%Y-%m-%d %H:%M:%S")
    try:
        cal = get_calendar(to_canonical(symbol).calendar_id)
    except Exception:
        return lambda ms: datetime.fromtimestamp(ms / 1000, tz=tz).strftime("%Y-%m-%d")
    return lambda ms: cal.trade_date_of(int(ms)).isoformat()


def normalize_bars(
    bars: list[dict],
    symbol: str,
    *,
    intraday: bool = False,
) -> list[dict]:
    """Convert bars from internal format (Unix ms) to display format.

    Stamps are labelled by :func:`bar_date_labeler`.
    Output: ``{date, open, high, low, close, volume}``, descending by date.
    """
    label = bar_date_labeler(symbol, intraday=intraday)
    normalized = []
    for bar in bars:
        ts = bar.get("time") or bar.get("t")
        if ts is not None:
            date_str = label(ts)
        else:
            date_str = bar.get("date", "")
        normalized.append({
            "date": date_str,
            "open": _as_float(_field(bar, "open", "o")),
            "high": _as_float(_field(bar, "high", "h")),
            "low": _as_float(_field(bar, "low", "l")),
            "close": _as_float(_field(bar, "close", "c")),
            "volume": _as_float(_field(bar, "volume", "v")),
        })
    normalized.sort(key=lambda r: r["date"], reverse=True)
    return normalized
