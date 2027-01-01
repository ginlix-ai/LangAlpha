"""Shared envelope helpers for OHLCV cache services (daily + intraday).

Provides the envelope structure, parsing, delta-merge, and SWR staleness
check used by both DailyCacheService and IntradayCacheService.
"""

import time
from bisect import bisect_left
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

from src.config.core import get_infrastructure_config
from src.data_client.normalize import SeriesBasis, StatedLineage, ref_for_key, stated_lineage
from market_protocol import to_canonical
from market_protocol.enums import AssetClass, Tier
from market_protocol.intervals import schema_for_legacy
from src.data_client.instrument_clock import InstrumentClock, clock_for
from src.packs.finance.market_hours import current_trading_date, interval_seconds

# v4 (Phase 3): protocol Series container — header + records, keyed on
# instrument_key. v3 (legacy source-segmented keys) still parses, though
# nothing reads those keys any more.
#
# Bump on ANY stored-contract change, additive included: closed-market TTLs
# freeze complete envelopes until the venue's next open, so an unversioned
# change keeps serving the old shape for up to a whole weekend after deploy.
# A mismatched version reads as a miss (refetch). v5: invalidates
# pre-release v4 rows written before `market_phase` joined the cache block.
# v6: caret index families (HSI, N225, FTSE, GDAXI, FCHI, STOXX50E) moved
# to their home venue, so their daily bars are stamped at venue midnight
# instead of New York midnight; a delta refresh onto a v5 envelope would
# splice the two encodings and draw the seam day twice.
# v7: the live series records the window it holds (``window``).
# v8: LangAlpha Data series are published as ``langalpha-data``.
# v9: the header records what the series stated about itself (``stated``).
# A v8 worker rewriting a v9 series would relabel it from its publisher's
# row and drop the statement, so each build reads the other's as a miss.
# v10: the header records the publisher a series stated (``stated_publisher``),
# which decides what it compares with; a v9 worker would take live ticks onto
# another publisher's series and rewrite its header without it.
# v11: Yahoo bars carry their major currency and use the declared quote unit.
# A v10 USD-quoted London close can be 100 times too low even on a fresh hit.
# v12: a commodity quoted in US cents is served in dollars, unadjusted. A v11
# corn close is 100 times too high.
ENVELOPE_VERSION = 12
_ENVELOPE_V3 = 3

_SOFT_TTL_RATIO: float = get_infrastructure_config().redis.swr.soft_ttl_ratio
_TRUNCATED_TTL_RATIO = 0.25  # aggressive refresh for truncated data
_EMPTY_RESULT_TTL = 30  # short TTL for empty upstream results
# Floor between consecutive staleness-driven re-fetches. When the provider
# itself is behind (e.g. today's daily bar not yet published right after the
# open), or the listing stopped printing (a suspended stock), re-asking
# immediately can't yield newer data — without this floor every request would
# bypass the cache with a blocking fetch.
_STALE_REFETCH_COOLDOWN = 120
# How long a series stays on its cached treatment once its source stated one
# treatment for a delta's window and another for the whole series: until it
# lapses, a delta stating the other one is not worth another whole fetch.
_BASIS_HOLD_TTL = 120
# How long a hole a backfill marked keeps asking for whole fetches. A source
# that serves the session but lags it is a 15-minute delayed one at most,
# and twice its delay reaches past any bar it would still publish; after
# that the series is judged as if no hole were marked.
HOLE_MAX_AGE_S = 30 * 60

# Phase settledness ladder for the daily post-close settle check. A daily
# envelope written in a less-settled phase than the venue is in now holds a
# partial-day head candle frozen at fetch time; each rung climbed forces one
# refetch (cooldown-bounded) so the bar settles at the official close (post)
# and again at the consolidated close (closed). Overnight opens the next trade
# date, so it ranks with pre-market: a series settled in the closed hour
# before it is not refetched for the phase change (the trading date's roll at
# the overnight open refetches it once).
_PHASE_SETTLEDNESS = {"overnight": 0, "pre": 0, "open": 0, "post": 1, "closed": 2}

def series_identity(symbol: str, interval: str, is_index: bool = False) -> tuple[str, str]:
    """(instrument_key, schema) for a legacy symbol + interval pair.

    ``is_index=False`` hints EQUITY (not autodetect): the endpoint already
    decided the asset class, and a bare index-family collision (COMP the
    stock) must never key equity bars under the index's series. Explicit
    ``^``/``I:`` spellings still resolve as indexes.
    """
    hint = AssetClass.INDEX if is_index else AssetClass.EQUITY
    ref = to_canonical(symbol, asset_class=hint)
    return ref.instrument_key, schema_for_legacy(interval)


def canonical_series_key(
    symbol: str,
    interval: str,
    from_date: Optional[str] = None,
    to_date: Optional[str] = None,
    is_index: bool = False,
    live: bool = True,
) -> str:
    """Phase 3 cache key: ``ohlcv:{instrument_key}:{schema}``.

    Every spelling of one instrument collapses to one key, and the publisher
    lives in the envelope header (single live data key per instrument — the
    pin decides who fills it). Historical windows append ``:{from}:{to}``.
    """
    instrument_key, schema = series_identity(symbol, interval, is_index)
    base = f"ohlcv:{instrument_key}:{schema}"
    if live:
        return base
    return f"{base}:{from_date}:{to_date}"


def pin_key(symbol: str, interval: str, is_index: bool = False) -> str:
    """``pin:{instrument_key}:{schema}`` → {"publisher": name}."""
    instrument_key, schema = series_identity(symbol, interval, is_index)
    return f"pin:{instrument_key}:{schema}"


def basis_hold_key(cache_key: str) -> str:
    """The key holding the series under *cache_key* off deltas on one basis
    (:func:`~src.packs.finance.series_lineage.hold_record`)."""
    return f"basis-hold:{cache_key}"


def _build_envelope(
    bars: List[Dict[str, Any]],
    market_phase: str,
    complete: bool,
    stored_ttl: int = 0,
    truncated: bool = False,
    data_date: Optional[str] = None,
    instrument_key: Optional[str] = None,
    schema: Optional[str] = None,
    publisher: Optional[str] = None,
    revision: int = 0,
    window: Optional[Dict[str, Any]] = None,
    basis: Optional[SeriesBasis] = None,
    refetch: Optional["Hole"] = None,
) -> Dict[str, Any]:
    """Build a v4 Series envelope (storage form).

    Protocol lineage lives in ``header``; cache-operational flags stay
    top-level. Records gain ``ts_event`` (bar-open ms UTC, aliasing the
    legacy ``time`` they already carry). The header is the series' *basis*:
    its publisher and the lineage it resolves to, what it stated included.
    A series given no basis is *publisher*'s, stating nothing. A *refetch*
    series has a hole only a whole fetch fills (:class:`Hole`), which reads
    fetch whole at most once per cooldown (:func:`hole_due`), however fresh
    live ticks keep the series.
    """
    watermark = bars[-1].get("time", 0) if bars else 0
    now = time.time()
    for b in bars:
        b.setdefault("ts_event", b.get("time"))
    basis = basis or SeriesBasis.of(publisher, ref_for_key(instrument_key))
    stated = basis.stated
    header: Dict[str, Any] = {
        "instrument_key": instrument_key,
        "schema": schema,
        "publisher": basis.source,
        "price_treatment": basis.treatment.value,
        "tier": basis.tier.value,
        "feed_scope": basis.feed_scope.value,
        "ts_unit": "ms",
        "latest_trading_date": data_date or current_trading_date(),
        "revision": revision,
        "asof": now,
        "coverage": {"truncated": truncated},
        "fetched_at": now,
        "watermark": watermark,
    }
    said = [field for field, value in zip(_STATED_FIELDS, stated or ()) if value is not None]
    if said:
        header["stated"] = said
    if basis.publisher != basis.source:
        # ``publisher`` stays the chain entry the series refills from.
        header["stated_publisher"] = basis.publisher
    envelope = {
        "v": ENVELOPE_VERSION,
        "header": header,
        "records": bars,
        "market_phase": market_phase,
        "complete": complete,
        "stored_ttl": stored_ttl,
        "window": window or _NO_WINDOW,
    }
    if refetch:
        envelope["refetch"] = list(refetch)
    return envelope


# A stored header carries every lineage field, filled from the publisher's
# row where the series said nothing; ``stated`` names the ones it said, in
# StatedLineage's order. Absent for a series that stated nothing. A stated
# publisher other than the chain entry's name is kept as ``stated_publisher``.
_STATED_FIELDS = ("price_treatment", "tier", "feed_scope")


def header_statement(header: Optional[Dict[str, Any]]) -> Optional[StatedLineage]:
    """What a stored series stated about itself, told apart from what its
    publisher's row filled in; None when it stated nothing.

    Raises ValueError for a stated value this build's protocol does not know.
    :func:`_parse_envelope` reads such a series as a miss, so the header of a
    parsed envelope never raises.
    """
    said = (header or {}).get("stated") or ()
    fields = {f: header.get(f) for f in _STATED_FIELDS if f in said}
    if (header or {}).get("stated_publisher"):
        fields["publisher"] = header["stated_publisher"]
    return stated_lineage(fields)


def series_publisher(header: Optional[Dict[str, Any]]) -> Optional[str]:
    """Who published a stored series: the publisher it stated, else the chain
    entry that filled it. Its credit and its publisher's rules go by this."""
    header = header or {}
    return header.get("stated_publisher") or header.get("publisher")


def stored_basis(stored: Optional[Dict[str, Any]]) -> Optional[SeriesBasis]:
    """The basis a stored series is on: its publisher, what it stated, and
    the lineage those resolve to. None for no series or one naming no publisher."""
    header = (stored or {}).get("header") or {}
    if not header.get("publisher"):
        return None
    return SeriesBasis.of(
        header["publisher"], ref_for_key(header.get("instrument_key")), header_statement(header),
    )


def _parse_envelope(raw: Any) -> Optional[Dict[str, Any]]:
    """Normalize a stored envelope (v4 or legacy v3) to the working view.

    The working view is the flat dict the staleness stack reads
    (``bars/watermark/fetched_at/data_date/truncated/...``). v4 envelopes
    additionally expose ``header``; v3 envelopes (written before the key
    cutover) pass through as-is with no header.
    Anything else → None (cache miss).
    """
    if not isinstance(raw, dict):
        return None
    if raw.get("v") == ENVELOPE_VERSION:
        header = raw.get("header")
        if not isinstance(header, dict) or "records" not in raw:
            return None
        try:
            header_statement(header)
        except ValueError:
            # It stated a value this build does not know. Labelled by its
            # publisher's row instead, it could read fresher or differently
            # adjusted than it is, so it is refetched, as the wire refuses it.
            return None
        return {
            "v": ENVELOPE_VERSION,
            "bars": raw["records"],
            "watermark": header.get("watermark", 0),
            "fetched_at": header.get("fetched_at", 0),
            "market_phase": raw.get("market_phase"),
            "complete": raw.get("complete", False),
            "stored_ttl": raw.get("stored_ttl", 0),
            "data_date": header.get("latest_trading_date"),
            "truncated": bool((header.get("coverage") or {}).get("truncated")),
            "window": raw.get("window") or _NO_WINDOW,
            "refetch": _hole(raw.get("refetch")),
            "header": header,
        }
    if raw.get("v") == _ENVELOPE_V3 and "bars" in raw:
        return raw
    return None


# The window a live series holds. ``from`` is the earliest requested start
# (ISO date) the series is complete from; ``default`` says it also holds a
# fetch with no start, whose left edge each provider picks for itself. One
# live key serves every window of an instrument, so a reader serves from it
# only what the window covers, and a fill extends it rather than narrowing it.
_NO_WINDOW: Dict[str, Any] = {"from": None, "default": False}


def fetch_window(from_date: Optional[str]) -> Dict[str, Any]:
    """The window a fetch starting at *from_date* (None: provider default) fills."""
    if from_date is None:
        return {"from": None, "default": True}
    return {"from": from_date[:10], "default": False}


def union_window(a: Dict[str, Any], b: Dict[str, Any]) -> Dict[str, Any]:
    starts = [s for s in (a.get("from"), b.get("from")) if s]
    return {"from": min(starts) if starts else None, "default": bool(a.get("default") or b.get("default"))}


def bar_trading_date(ms: Any, clock: InstrumentClock) -> Optional[str]:
    """The trading date *clock* files a bar stamped *ms* under, as ``YYYY-MM-DD``.

    A window's dates are trading dates: a US overnight bar belongs to the next
    day's (``InstrumentClock.trading_date_of``).
    """
    if not ms or not isinstance(ms, (int, float)) or ms <= 0:
        return None
    return clock.trading_date_of(int(ms))


def window_covers(
    envelope: Dict[str, Any], from_date: Optional[str], clock: InstrumentClock,
) -> bool:
    """Whether the stored series holds everything a fetch from *from_date* returns.

    A default-window series covers any start on or after its first bar's
    trading date: the provider had nothing older to give inside that window.
    """
    window = envelope["window"]
    if from_date is None:
        return bool(window.get("default"))
    start = from_date[:10]
    if window.get("from") and start >= window["from"]:
        return True
    bars = envelope.get("bars")
    if window.get("default") and bars:
        first = bar_trading_date(_bar_time(bars[0]), clock)
        return first is not None and start >= first
    return False


class BarWindow(NamedTuple):
    data: List[Dict[str, Any]]
    watermark: int
    complete: bool
    header: Optional[Dict[str, Any]]
    end_trimmed: bool


def bars_in_window(
    bars: List[Dict[str, Any]], from_date: Optional[str], to_date: Optional[str], clock: InstrumentClock,
    *, header: Optional[Dict[str, Any]] = None, complete: bool = False,
) -> BarWindow:
    """Project a shared series onto inclusive trading dates without changing its stored header."""
    start = 0
    if from_date and bars:
        start = bisect_left(bars, clock.trading_day_start_ms(from_date), key=_bar_time)
    stop = len(bars)
    if to_date and bars:
        # The next trade date can start this evening, before local midnight.
        tomorrow = date.fromisoformat(to_date[:10]) + timedelta(days=1)
        end_ms = clock.trading_day_start_ms(tomorrow.isoformat())
        stop = bisect_left(bars, end_ms, key=_bar_time)
        # A live envelope can outlast this window. Only promote the window
        # once its end has passed on the feed's delayed clock.
        if not complete and start < stop:
            now = datetime.now(timezone.utc)
            complete = (
                to_date[:10] < clock.current_trading_date(now)
                and int(now.timestamp() * 1000) >= end_ms + _tier_delay_ms(header)
            )
    data = bars[start:stop] if start or stop < len(bars) else bars
    tail = data if to_date else bars
    watermark = _bar_time(tail[-1]) if tail else 0
    if to_date:
        complete = bool(data) and complete
        if header is not None:
            header = {**header, "watermark": watermark, "latest_trading_date": bar_trading_date(watermark, clock)}
    return BarWindow(data, watermark, complete, header, stop < len(bars))


def extend_series(
    stored: Optional[Dict[str, Any]],
    bars: List[Dict[str, Any]],
    basis: SeriesBasis,
    from_date: Optional[str],
    *,
    clock: InstrumentClock,
    cut: bool = False,
) -> tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """``(bars, window)`` for a fetch on *basis* from *from_date* landing on *stored*.

    A stored series from the same publisher, of the same treatment, that
    overlaps the fetch and agrees with it on final history keeps the bars the
    fetch does not reach:
    older ones in front, so a short window never narrows a longer series, and
    newer ones behind, so a lagging answer never drops what a stream added.
    Older bars need a final bar the fetch shares to check the seam against.
    The window widens to the stored one when the result reaches back as far;
    another publisher's series hands over nothing, its window included.
    *cut* marks a truncated series refilled on the default window: the older
    bars kept in front are the cut answer, so the window claims only the
    whole days they hold.
    """
    window = fetch_window(from_date)
    old = stored["bars"] if stored else []
    if not old:
        if stored and not bars:
            window = union_window(window, stored["window"])
        return bars, window
    if not bars or not _same_series(stored, bars, basis):
        return bars, window
    first, last = _bar_time(bars[0]), _bar_time(bars[-1])
    watermark = stored.get("watermark")
    held = {_bar_time(b) for b in old}
    seam_checked = bool(watermark) and any(
        _bar_time(b) < watermark and _bar_time(b) in held for b in bars
    )
    older = [b for b in old if _bar_time(b) < first] if seam_checked else []
    merged = older + bars + [b for b in old if _bar_time(b) > last]
    if _bar_time(merged[0]) <= _bar_time(old[0]):
        window = union_window(window, stored["window"])
        if cut and older:
            day = date.fromisoformat(bar_trading_date(_bar_time(older[0]), clock))
            window = {**window, "from": (day + timedelta(days=1)).isoformat()}
    return merged, window


class Hole(NamedTuple):
    """Bars a backfill dropped from a series (``refetch``): those after the
    bar at *after* up to the one at *until* (ms), which only a whole fetch
    fills. *marked* is when it was first marked, *tried* when a read last
    fetched the series whole for it (seconds, 0 for never)."""

    after: int
    until: int
    marked: float
    tried: float = 0


def _hole(value: Any) -> Optional[Hole]:
    """The hole a stored envelope records; None for none or a malformed one."""
    if isinstance(value, Hole):
        return value
    if (
        isinstance(value, list) and len(value) == 4
        and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in value)
    ):
        return Hole(int(value[0]), int(value[1]), value[2], value[3])
    return None


def live_hole(envelope: Optional[Dict[str, Any]], now: Optional[float] = None) -> Optional[Hole]:
    """The hole *envelope* marks, None for none or one past ``HOLE_MAX_AGE_S``."""
    hole = _hole((envelope or {}).get("refetch"))
    if hole is None or (now if now is not None else time.time()) - hole.marked >= HOLE_MAX_AGE_S:
        return None
    return hole


def hole_cooldown(interval: Optional[str]) -> float:
    """Seconds between the whole fetches a hole forces: the pace a stale
    watermark refetches at, the interval's staleness window (two bars) or
    the stale-refetch floor, whichever is longer."""
    bar = interval_seconds(interval) if interval else 0
    return max(_STALE_REFETCH_COOLDOWN, 2 * bar)


def hole_due(envelope: Dict[str, Any], interval: Optional[str], now: Optional[float] = None) -> bool:
    """Whether a read fetches *envelope* whole for the hole it marks: one
    still marked, whose last whole fetch is a cooldown old."""
    now = now if now is not None else time.time()
    hole = live_hole(envelope, now)
    return hole is not None and now - hole.tried >= hole_cooldown(interval)


def mark_hole(
    stored: Optional[Dict[str, Any]], after: int, until: int, left: Optional[Hole] = None,
) -> Hole:
    """The hole a backfill leaves dropping the bars after *after* up to
    *until*, spanning too the hole *left* that *stored* marked and the
    backfill's bars did not fill (:func:`hole_left`). One *stored* still
    marks keeps its age, so marking again never extends it."""
    held = live_hole(stored)
    if left is not None:
        after, until = min(after, left.after), max(until, left.until)
    return Hole(after, until, held.marked if held else time.time())


def _closed_throughout(clock: InstrumentClock, start_ms: int, end_ms: int) -> bool:
    """Whether *clock* reads every moment from *start_ms* to *end_ms* closed."""
    t = start_ms
    for _ in range(64):
        at = datetime.fromtimestamp(t / 1000, tz=timezone.utc)
        if not clock.is_closed(at):
            return False
        edge = clock.next_phase_change_ms(at)
        if edge is None or edge > end_ms:
            return True
        t = max(edge, t + 1)
    return False


def hole_left(
    stored: Optional[Dict[str, Any]], fetched: List[Dict[str, Any]], series: List[Dict[str, Any]],
    *, tried: bool = False, sessions: Optional[Tuple[InstrumentClock, str]] = None,
) -> Optional[Hole]:
    """The hole *stored* marks that *series*, built from the *fetched* bars
    over it, still has. It ends when the series holds fetched bars spanning
    it, from at or before the bar it follows to its last missing bar; when
    the fetch was whole from a source whose sessions (*sessions*: its clock
    and the series' interval) leave the hole closed, so that source has
    nothing there; or at ``HOLE_MAX_AGE_S``. Any other write keeps it, a
    series ending before it too: the ticks that follow land past it. A whole
    fetch a read made for it (*tried*) restarts its cooldown."""
    hole = live_hole(stored)
    if hole is None:
        return None
    after, until = hole.after, hole.until
    held = {id(b) for b in series}
    if (
        fetched and _bar_time(fetched[0]) <= after and _bar_time(fetched[-1]) >= until
        and all(id(b) in held for b in fetched if after < _bar_time(b) <= until)
    ):
        return None
    if sessions is not None:
        clock, interval = sessions
        if _closed_throughout(clock, after + interval_seconds(interval) * 1000, until):
            return None
    return hole._replace(tried=time.time()) if tried else hole


def _same_series(stored: Dict[str, Any], bars: List[Dict[str, Any]], basis: SeriesBasis) -> bool:
    """Whether *bars* on *basis* continue *stored*: its chain entry, publisher
    and treatment, overlapping, same final history.

    One publisher can serve a series at another treatment from one fetch to
    the next, and recent bars agree across treatments until a corporate
    action, so the seam check alone would splice them.
    """
    old = stored["bars"]
    held = stored_basis(stored)
    return (
        bool(basis.source)
        and held is not None
        and basis.source == held.source
        and basis.continues(held)
        and _bar_time(bars[0]) <= _bar_time(old[-1])
        and _bar_time(bars[-1]) >= _bar_time(old[0])
        and not splice_is_discontinuous(old, bars, stored.get("watermark"))
    )


def refill_from(envelope: Optional[Dict[str, Any]], clock: InstrumentClock) -> Optional[str]:
    """Start date for refetching a stored live series whole.

    The window's own start, reached back to the first stored bar when the
    series also holds a default window (which may begin earlier), so the
    refetch never asks for less than the series holds. None for a series
    that holds only the default window.
    """
    if not envelope:
        return None
    window = envelope["window"]
    start = window.get("from")
    bars = envelope["bars"]
    if start and window.get("default") and bars:
        head = bar_trading_date(_bar_time(bars[0]), clock)
        return min(start, head) if head else start
    return start


def _merge_bars(
    existing: List[Dict[str, Any]],
    delta: List[Dict[str, Any]],
    watermark,
) -> List[Dict[str, Any]]:
    """Merge delta bars into existing, keeping the immutable prefix intact.

    Everything before the watermark is immutable history.
    Delta replaces everything from the watermark onward.
    Delta may start earlier than the watermark (when from_date is a date
    string rather than a precise timestamp), so we filter it first.

    Gap fill: when the delta contains bars that predate the existing prefix
    (e.g. the initial load returned only recent bars), those earlier bars
    are prepended so the gap is filled on the next refresh.

    A delta it takes nothing from returns *existing* itself, so a caller can
    tell a merge that changed nothing by identity.
    """
    if not existing:
        return delta
    if not delta:
        return existing

    # Find split point via bisect on the bar anchor (ts_event, legacy "time")
    times = [_bar_time(b) for b in existing]
    split_idx = bisect_left(times, watermark)

    # Filter delta to only bars at or after the watermark so we don't
    # re-introduce bars that are already in the immutable prefix.
    fresh = [b for b in delta if _bar_time(b) >= watermark]

    # Gap fill: delta bars that predate existing (partial initial load).
    first_existing_time = times[0] if times else 0
    gap_fill = [b for b in delta if 0 < _bar_time(b) < first_existing_time]

    if not fresh and not gap_fill:
        return existing

    return gap_fill + existing[:split_idx] + fresh


def _bar_time(bar: Dict[str, Any]) -> int:
    """Bar anchor ms: ``ts_event`` (protocol) with legacy ``time`` fallback."""
    return bar.get("ts_event") or bar.get("time") or 0


# Relative tolerance for the splice-discontinuity check. A provider
# correction or split re-adjustment moves final bars by percents (a 2:1
# split halves them); float noise across providers is ~1e-5.
_DISCONTINUITY_REL_TOL = 0.005


def splice_is_discontinuous(
    existing: List[Dict[str, Any]],
    delta: List[Dict[str, Any]],
    watermark,
) -> bool:
    """True when the delta disagrees with cached FINAL history — never splice.

    Compares overlapping bars strictly BEFORE the watermark (the bar at the
    watermark is the forming bar; its values legitimately change). A relative
    move beyond tolerance on any shared final bar means an adjustment or
    provider correction happened upstream — the cached prefix is no longer
    the same series, so the caller must discard and full-refetch (bumping
    the header ``revision``) instead of splicing mixed treatments.
    """
    if not existing or not delta or not watermark:
        return False
    by_time = {_bar_time(b): b for b in existing}
    for d in delta:
        t = _bar_time(d)
        if not t or t >= watermark:
            continue
        e = by_time.get(t)
        if e is None:
            continue
        for f in ("close", "open"):
            ev, dv = e.get(f), d.get(f)
            if ev is None or dv is None or not ev:
                continue
            if abs(dv - ev) / abs(ev) > _DISCONTINUITY_REL_TOL:
                return True
    return False


def _is_stale_date(
    envelope: Dict[str, Any], now: Optional[datetime] = None, clock=None,
) -> bool:
    """Return True if the envelope's ``data_date`` is behind the current trading date.

    The trading date comes from the instrument's clock (calendar-correct for
    non-US symbols; XNYS by default) and is valid in every market
    phase, including weekends and holidays, so no phase gate is needed. Only an
    older date is stale: during a rolling deploy overnight a worker that
    already dates the night as tomorrow shares the cache with one that does
    not, and reading a newer date as stale would have each discard the
    other's envelope on every read.
    """
    data_date = envelope.get("data_date")
    if not data_date:
        return True  # missing data_date — treat as stale
    return data_date < (clock or clock_for(None)).current_trading_date(now)


def is_watermark_stale(
    envelope: Dict[str, Any],
    interval: str,
    now: Optional[datetime] = None,
    symbol: Optional[str] = None,
    is_index: bool = False,
    clock=None,
) -> bool:
    """Return True if the envelope's watermark is meaningfully behind the
    most recent bar that *should* exist right now for this interval.

    Catches mid-session stagnation — when ``data_date`` still matches the
    current trading date but the watermark hasn't advanced because a prior
    delta-refresh failed or returned an empty / truncated response. Also
    catches a closed stretch where the cache's last bar is from several
    trading days ago even though the date-level check alone might miss it
    (e.g. a ``data_date`` that got refreshed without the bars advancing).

    Daily (``1day``) is checked at the DATE level, plus a post-close settle
    check (an envelope written mid-session must refetch once the venue phase
    settles, or its head bar stays a frozen partial-day candle): the newest
    bar's trading date (in the instrument's exchange tz) vs the clock's
    ``expected_latest_daily_date()`` (the newest bar that should exist now —
    the previous trading day during pre-market, since today's daily bar
    doesn't appear until the session opens). This is the only backstop daily
    has against a ``data_date`` that was silently re-stamped with today's date
    by a prior refresh that fetched nothing new (``_is_stale_date`` alone can't
    catch that). Calendar-correct per instrument (Phase 3): non-US symbols
    are judged against their own exchange calendar. Fail-closed defaults
    remain — no symbol, unknown index families, and unrecognized suffixes
    (other than US class shares) skip the backstop entirely rather than risk
    reading permanently stale against the wrong calendar.

    Tolerance: ``2 * interval_period``. Absorbs provider delay plus small
    clock skew without hiding real stagnation.
    """
    if interval == "1day":
        # Date-level: stale when the newest bar's trading date is behind the
        # newest daily bar that should exist now. Uses the same watermark→date
        # conversion the daily delta-refresh trusts for its from_date, by
        # trade date: a US daily bar may be stamped 21:00 the evening before
        # its session or 00:00 of it, and both file under the session.
        if symbol is None and clock is None:
            # Unclassifiable — fail closed.
            return False
        clock = clock or clock_for(symbol, is_index)
        if not getattr(clock, "daily_backstop", True):
            return False
        if not envelope.get("bars"):
            return False  # empty window — soft-TTL governs re-fetch timing
        if time.time() - envelope.get("fetched_at", 0) < _STALE_REFETCH_COOLDOWN:
            # Just fetched — the provider simply hasn't published a newer bar
            # yet; flagging stale again would re-fetch on every request.
            # Deliberately ahead of the corrupt-watermark check: a persistently
            # corrupt feed re-fetches once per cooldown, not per request.
            return False
        last_bar_date = bar_trading_date(envelope.get("watermark"), clock)
        if last_bar_date is None:
            return True  # bars present but unusable watermark — corrupt
        if last_bar_date < clock.expected_latest_daily_date(now):
            return True
        # Post-close settle: an envelope written mid-session holds a partial
        # head candle (OHLCV frozen at fetch time). Once the venue reaches a
        # more settled phase the head bar must be refetched or it serves the
        # partial values all evening.
        stored_phase = envelope.get("market_phase")
        if stored_phase is not None:
            now_phase = clock.market_phase(now)
            if _PHASE_SETTLEDNESS.get(now_phase, 0) > _PHASE_SETTLEDNESS.get(stored_phase, 0):
                return True
            # Same rung, not yet final: a fetch in the minutes after the close
            # (a venue with no post phase, or a regular-only index clock, goes
            # straight from open to closed) is stored closed but incomplete
            # while the feed's delay runs out, and no rung change follows to
            # revisit it. Once that delay has passed, refetch it final.
            if (
                stored_phase == "closed"
                and not envelope.get("complete")
                and is_settled_complete(
                    now_phase, envelope["bars"], clock, _envelope_tier(envelope), now,
                )
            ):
                return True
        return False
    # Empty envelopes (no bars in requested window) are not meaningfully stale
    # on a watermark basis — there's nothing to be behind. They're deliberately
    # cached with a short _EMPTY_RESULT_TTL to dampen fetch storms for symbols
    # with no data; the soft TTL path handles re-fetch timing.
    if not envelope.get("bars"):
        return False
    clock = clock or clock_for(symbol, is_index)
    if envelope.get("complete") and clock.is_closed(now):
        # The session's final form: no newer bar can exist before the open.
        return False
    if time.time() - envelope.get("fetched_at", 0) < _STALE_REFETCH_COOLDOWN:
        # As on daily, and ahead of the corrupt-watermark check for the same
        # reason: a listing that stopped printing answers a re-ask unchanged.
        return False
    watermark_ms = envelope.get("watermark") or 0
    if watermark_ms <= 0:
        # Bars exist but watermark is 0 — envelope is corrupt, treat as stale.
        return True
    expected_ms = clock.expected_latest_bar_ms(interval, now)
    if expected_ms <= 0:
        return False
    tolerance_ms = interval_seconds(interval) * 2 * 1000 + _tier_delay_ms(envelope.get("header"))
    return watermark_ms < expected_ms - tolerance_ms


# Publication delay allowance per declared feed tier. A delayed feed's newest
# bar legitimately trails the clock by its delay; judging it against a
# realtime expectation flags every mid-session check stale and degenerates the
# cache into a full upstream refetch per request (frozen-0700.HK incident).
_TIER_DELAY_MS: Dict[str, int] = {Tier.DELAYED_15M.value: 15 * 60 * 1000}


def _tier_delay_ms(header: Optional[Dict[str, Any]]) -> int:
    """Publication delay in milliseconds for the declared feed tier."""
    return _TIER_DELAY_MS.get((header or {}).get("tier"), 0)


def _envelope_tier(envelope: Dict[str, Any]) -> Tier:
    """The envelope's declared feed tier; a headerless (v3) one reads as realtime,
    matching the strict tolerance :func:`_tier_delay_ms` gives it."""
    try:
        return Tier((envelope.get("header") or {}).get("tier"))
    except ValueError:
        return Tier.REALTIME


# How long after a venue's regular close its session may still print, before
# the feed's declared delay: a closing auction past the close the calendar
# knows (HKEX's runs to 16:10) plus its publication. Public so a quote of the
# same session settles on the same window.
CLOSE_SETTLE_GRACE = timedelta(minutes=15)
_CLOSE_SETTLE_GRACE_MS = int(CLOSE_SETTLE_GRACE.total_seconds() * 1000)


def is_settled_complete(
    phase: str,
    bars: List[Dict[str, Any]],
    clock,
    tier: Tier,
    now: Optional[datetime] = None,
) -> bool:
    """Whether a series fetched now may be stored as the session's final form.

    A complete envelope is never refreshed until the next open, so declaring it
    on the first post-close fetch freezes whatever a delayed feed had out at
    that moment: a 15-minute feed read at 15:00 stops at 14:44 and never gains
    the rest of the session. The flag waits until the feed's declared delay
    has run past the close. *tier* is the series' declared feed tier. An
    end-of-day feed publishes the session at no set time after the close, so
    its series is final only once its newest bar is that session's.
    """
    if phase != "closed" or not bars:
        return False
    if tier is Tier.EOD:
        newest = bar_trading_date(_bar_time(bars[-1]), clock)
        return newest is not None and newest >= clock.expected_latest_daily_date(now)
    close_ms = clock.expected_latest_bar_ms("1day", now)
    if close_ms <= 0:
        return True
    now_ms = int((now or datetime.now(timezone.utc)).timestamp() * 1000)
    return now_ms >= close_ms + _TIER_DELAY_MS.get(tier.value, 0) + _CLOSE_SETTLE_GRACE_MS


def _needs_refresh(
    envelope: Dict[str, Any],
    ttl: int,
    interval: Optional[str] = None,
    now: Optional[datetime] = None,
    is_live: bool = True,
    symbol: Optional[str] = None,
    is_index: bool = False,
    clock=None,
) -> bool:
    """Determine whether an SWR background refresh should fire.

    Priority order (live-only checks gated by ``is_live``):
    1. (live) Stale date (``data_date`` < current trading date) → always refresh.
    2. (live) Stale watermark (interval-aware) → always refresh — catches the
       case where the date is current but bars haven't advanced for N periods.
    3. (live) Complete + market reopened → refresh (day-boundary transition);
       complete + closed → no refresh, unless truncated.
    4. Truncated data → aggressive 25% soft TTL (fires for both live and
       historical so incomplete ranges get retried).
    5. Normal → 50% soft TTL.

    ``is_live=False`` skips the three live-only branches (date/watermark/market-
    phase), since historical envelopes are immutable snapshots. The truncated-
    and soft-TTL branches still fire so truncated historical ranges keep
    getting retried on subsequent hits.

    ``interval`` is optional for backward compatibility, but callers should
    pass it whenever available so the watermark check fires. Daily callers
    must also pass ``symbol`` — without it the daily watermark check is
    skipped (see :func:`is_watermark_stale`).
    """
    if is_live:
        clock = clock or clock_for(symbol, is_index)

        # 1. Stale date — strongest signal
        if _is_stale_date(envelope, now, clock=clock):
            return True

        # 2. Stale watermark — mid-session stagnation
        if interval and is_watermark_stale(
            envelope, interval, now, symbol=symbol, is_index=is_index, clock=clock,
        ):
            return True

        # 3. Complete + market reopened. A complete series still truncated
        # falls through: frozen until the next open, it would keep a missing
        # session through the whole closed stretch.
        if envelope.get("complete"):
            if not clock.is_closed(now):
                return True
            if not envelope.get("truncated"):
                return False

    elapsed = time.time() - envelope.get("fetched_at", 0)

    # 4. Truncated data — aggressive refresh (both live and historical)
    if envelope.get("truncated"):
        return elapsed > ttl * _TRUNCATED_TTL_RATIO

    # 5. Normal soft TTL
    return elapsed > ttl * _SOFT_TTL_RATIO
